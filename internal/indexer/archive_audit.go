package indexer

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/a-thomas-22/blob-indexer-api/internal/beacon"
	"github.com/a-thomas-22/blob-indexer-api/internal/config"
	"github.com/a-thomas-22/blob-indexer-api/internal/db"
	"github.com/a-thomas-22/blob-indexer-api/internal/db/models"
	"github.com/a-thomas-22/blob-indexer-api/internal/logger"
)

const (
	// defaultArchiveAuditWindowBlocks is how many blocks one step covers, and
	// so how much a restart repeats.
	defaultArchiveAuditWindowBlocks int64 = 500
	// defaultArchiveAuditWorkers bounds concurrent archive lookups.
	defaultArchiveAuditWorkers = 4
	// defaultArchiveAuditIdle is the wait once the audit has caught up, and
	// after a failure.
	defaultArchiveAuditIdle = 5 * time.Minute
	// defaultArchiveAuditMaxMissing is how many missing blobs are recorded
	// before the audit stops moving forward. Gaps that large are one broken
	// archive rather than individual blobs, and the list is stored whole.
	defaultArchiveAuditMaxMissing = 1000
	// archiveAuditTipMargin keeps the audit clear of blocks a reorg can still
	// replace, whichever archive head it is pointed at.
	archiveAuditTipMargin int64 = 64
	archiveAuditTimeout         = 30 * time.Second
	// archiveAuditSentinel is a well-formed versioned hash no blob has. Asking
	// for it after the real hashes makes the archive name the first one it
	// lacks without reading any blob: being told only the sentinel is missing
	// proves the rest are there, for an index lookup instead of 128 KiB each.
	archiveAuditSentinel = "0x01ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
)

// errNotArchivedYet reports a slot past the end of the archive.
var errNotArchivedYet = errors.New("slot is not archived yet")

var (
	archiveMissingHash = regexp.MustCompile(`^slot \d+ does not carry (0x[0-9a-f]{64})$`)
	// The second form is how a live view words it.
	archiveNotYet = regexp.MustCompile(`is not archived yet$|has no coherent generation covering slot`)
)

// archiveAuditSettings tunes runArchiveAudit. An empty url turns it off.
type archiveAuditSettings struct {
	url          string
	pause        time.Duration
	idle         time.Duration
	windowBlocks int64
	workers      int
	maxMissing   int
	client       *http.Client
}

func newArchiveAuditSettings(cfg config.IndexerConfig, network string) archiveAuditSettings {
	settings := archiveAuditSettings{
		pause:        max(cfg.ArchiveAuditPause, 0),
		idle:         defaultArchiveAuditIdle,
		windowBlocks: defaultArchiveAuditWindowBlocks,
		workers:      defaultArchiveAuditWorkers,
		maxMissing:   defaultArchiveAuditMaxMissing,
		client:       &http.Client{Timeout: archiveAuditTimeout},
	}
	// An archive holds one network's blobs.
	if strings.EqualFold(cfg.ArchiveAuditNetwork, network) {
		settings.url = strings.TrimRight(cfg.ArchiveAuditURL, "/")
	}
	return settings
}

// runArchiveAudit compares every indexed blob with the blob archive, oldest
// first, then keeps up with new blocks until the indexer stops. Progress is
// saved per step, so a restart resumes where the last one ended. Blobs that
// had no hash when it passed them are looked up again once the versioned hash
// backfill has filled them in.
//
// It proves that the archive's index lists each blob. It does not download
// them: the archive validates its stored bytes itself.
func (i *Indexer) runArchiveAudit() {
	if i.archiveAudit.url == "" {
		return
	}
	logger.Info("Auditing the blob archive",
		zap.String("network", i.network.Name),
		zap.Duration("pause", i.archiveAudit.pause))

	for {
		caughtUp, err := i.archiveAuditStep()
		if i.ctx.Err() != nil {
			return
		}
		wait := i.archiveAudit.pause
		if err != nil {
			logger.Warn("Blob archive audit step failed; retrying later",
				zap.String("network", i.network.Name),
				zap.Error(err))
		}
		if err != nil || caughtUp {
			wait = i.archiveAudit.idle
		}
		select {
		case <-i.ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// archiveAuditStep audits one window of blocks. It reports whether there is
// nothing more to do for now. A failure part way through keeps the blocks
// completed before it.
func (i *Indexer) archiveAuditStep() (caughtUp bool, err error) {
	bounds, err := i.db.IndexedBlockBounds(i.ctx, i.network.ChainID)
	if err != nil {
		return false, err
	}
	if !bounds.HasBlocks {
		return true, nil
	}
	state, err := i.archiveAuditState(bounds.Min)
	if err != nil {
		return false, err
	}

	if len(state.Missing) < i.archiveAudit.maxMissing {
		start, end, err := i.archiveRevisitWindow(&state, bounds.Min)
		if err != nil {
			return false, err
		}
		if start <= end {
			return false, i.revisitArchiveBlocks(&state, start, end)
		}
	}

	last := bounds.Max - archiveAuditTipMargin
	if state.NextBlock > last || len(state.Missing) >= i.archiveAudit.maxMissing {
		if err := i.recheckMissingBlobs(&state); err != nil {
			return false, err
		}
		return true, i.saveArchiveAuditState(&state)
	}

	end := min(state.NextBlock+i.archiveAudit.windowBlocks-1, last)
	audited, next, lookupErr, err := i.auditArchiveWindow(state.NextBlock, end)
	if err != nil {
		return false, err
	}
	for _, block := range audited {
		state.CheckedBlobs += block.hashed
		if block.unhashed > 0 {
			state.UnverifiableBlobs += block.unhashed
			state.UnverifiableThrough = block.number
		}
		i.recordMissingBlobs(&state, block)
	}
	state.NextBlock = next

	notYet := errors.Is(lookupErr, errNotArchivedYet)
	if lookupErr != nil && !notYet {
		if len(audited) == 0 {
			return false, lookupErr
		}
		return false, errors.Join(lookupErr, i.saveArchiveAuditState(&state))
	}
	if notYet {
		// This is where a caught-up audit normally ends, because the archive
		// trails the indexer.
		if err := i.recheckMissingBlobs(&state); err != nil {
			return false, errors.Join(err, i.saveArchiveAuditState(&state))
		}
	}
	return notYet, i.saveArchiveAuditState(&state)
}

// archiveRevisitWindow returns the next window of blocks to look up again now
// that their blobs' hashes have been filled in, or an empty one when there is
// none.
func (i *Indexer) archiveRevisitWindow(state *models.ArchiveAuditState, firstBlock int64) (start, end int64, err error) {
	if state.UnverifiableBlobs > 0 && state.UnverifiableThrough == 0 {
		// Progress saved before UnverifiableThrough existed. Rows without a
		// hash are the ones an old release indexed oldest first, so they are
		// the network's earliest blobs and the count alone locates them.
		state.UnverifiableThrough, err = i.db.BlockOfEarliestBlobs(i.ctx, i.network.ChainID, state.UnverifiableBlobs)
		if err != nil {
			return 0, 0, err
		}
	}
	start = max(state.RevisitedThrough+1, firstBlock)
	if start > state.UnverifiableThrough {
		return 0, -1, nil
	}
	end = min(start+i.archiveAudit.windowBlocks-1, state.UnverifiableThrough)
	filled, err := i.versionedHashBackfillCheckpoint()
	if err != nil {
		return 0, 0, err
	}
	if filled < end {
		return 0, -1, nil
	}
	return start, end, nil
}

// revisitArchiveBlocks looks up blocks the audit already passed and moves
// their blobs from unverifiable to checked. It takes the place of a regular
// step, so the two never spend the archive's read budget at the same time.
//
// The blocks can also hold blobs checked the first time round, and which ones
// is not recorded. The counts are still exact once the whole range is done,
// because every blob in it has then been looked up.
func (i *Indexer) revisitArchiveBlocks(state *models.ArchiveAuditState, start, end int64) error {
	audited, next, lookupErr, err := i.auditArchiveWindow(start, end)
	if err != nil {
		return err
	}
	if lookupErr != nil && len(audited) == 0 {
		return lookupErr
	}
	for _, block := range audited {
		verified := min(block.hashed, state.UnverifiableBlobs)
		state.CheckedBlobs += verified
		state.UnverifiableBlobs -= verified
		i.recordMissingBlobs(state, block)
	}
	state.RevisitedThrough = next - 1
	return errors.Join(lookupErr, i.saveArchiveAuditState(state))
}

// auditArchiveWindow looks up the blobs in a block range. It returns the
// leading blocks that completed, the block to continue from, and in lookupErr
// what stopped it short of the end.
func (i *Indexer) auditArchiveWindow(start, end int64) (audited []*archiveAuditBlock, next int64, lookupErr, err error) {
	blobs, err := i.db.ArchiveAuditBlobs(i.ctx, i.network.ChainID, start, end)
	if err != nil {
		return nil, 0, nil, err
	}
	blocks, err := i.groupArchiveAuditBlobs(blobs)
	if err != nil {
		return nil, 0, nil, err
	}
	done, lookupErr := i.auditArchiveBlocks(blocks)
	next = end + 1
	if done < len(blocks) {
		next = blocks[done].number
	}
	return blocks[:done], next, lookupErr, nil
}

// recordMissingBlobs adds the blobs a block lacks in the archive to state.
func (i *Indexer) recordMissingBlobs(state *models.ArchiveAuditState, block *archiveAuditBlock) {
	for _, hash := range block.missing {
		blob := models.ArchiveMissingBlob{BlockNumber: block.number, Slot: block.slot, VersionedHash: hash}
		if slices.Contains(state.Missing, blob) {
			continue
		}
		logger.Warn("Blob missing from the archive",
			zap.String("network", i.network.Name),
			zap.Int64("block", block.number),
			zap.Uint64("slot", block.slot),
			zap.String("versioned_hash", hash))
		state.Missing = append(state.Missing, blob)
	}
}

// archiveAuditState loads saved progress, or starts at the first block.
func (i *Indexer) archiveAuditState(firstBlock int64) (models.ArchiveAuditState, error) {
	state := models.ArchiveAuditState{NextBlock: firstBlock}
	value, err := i.db.GetNetworkMetadata(i.ctx, i.network.ChainID, models.MetadataArchiveAudit)
	if errors.Is(err, sql.ErrNoRows) {
		return state, nil
	}
	if err != nil {
		return state, err
	}
	if err := json.Unmarshal([]byte(value), &state); err != nil {
		return state, fmt.Errorf("failed to read archive audit progress: %w", err)
	}
	return state, nil
}

func (i *Indexer) saveArchiveAuditState(state *models.ArchiveAuditState) error {
	state.UpdatedAt = time.Now().UTC()
	value, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("failed to encode archive audit progress: %w", err)
	}
	return i.db.SetNetworkMetadata(i.ctx, i.network.ChainID, models.MetadataArchiveAudit, string(value))
}

// recheckMissingBlobs drops recorded blobs the archive has since gained.
func (i *Indexer) recheckMissingBlobs(state *models.ArchiveAuditState) error {
	remaining := make([]models.ArchiveMissingBlob, 0, len(state.Missing))
	for _, blob := range state.Missing {
		missing, err := i.missingFromArchive(blob.Slot, []string{blob.VersionedHash})
		if err != nil {
			return err
		}
		if len(missing) > 0 {
			remaining = append(remaining, blob)
		}
	}
	state.Missing = remaining
	return nil
}

// archiveAuditBlock is one block's blobs and, once audited, what was missing.
type archiveAuditBlock struct {
	number   int64
	slot     uint64
	hashes   []string
	hashed   int64
	unhashed int64
	missing  []string
}

// groupArchiveAuditBlobs collects rows ordered by block into one entry each.
func (i *Indexer) groupArchiveAuditBlobs(blobs []db.ArchiveAuditBlob) ([]*archiveAuditBlock, error) {
	var blocks []*archiveAuditBlock
	for _, blob := range blobs {
		if len(blocks) == 0 || blocks[len(blocks)-1].number != blob.BlockNumber {
			slot, err := i.archiveAuditSlot(blob)
			if err != nil {
				return nil, err
			}
			blocks = append(blocks, &archiveAuditBlock{number: blob.BlockNumber, slot: slot})
		}
		block := blocks[len(blocks)-1]
		if blob.VersionedHash == nil || *blob.VersionedHash == "" {
			block.unhashed++
			continue
		}
		block.hashed++
		block.hashes = append(block.hashes, strings.ToLower(*blob.VersionedHash))
	}
	return blocks, nil
}

func (i *Indexer) archiveAuditSlot(blob db.ArchiveAuditBlob) (uint64, error) {
	if blob.Slot != nil && *blob.Slot >= 0 {
		return uint64(*blob.Slot), nil
	}
	clock, ok := beacon.ResolveClock(i.network.ChainID, i.network.BeaconGenesisTime, i.network.SecondsPerSlot)
	if ok && blob.BlockTime >= 0 {
		if slot, ok := clock.SlotAt(uint64(blob.BlockTime)); ok {
			return slot, nil
		}
	}
	return 0, fmt.Errorf("cannot derive the beacon slot of block %d", blob.BlockNumber)
}

// auditArchiveBlocks looks blocks up concurrently. It returns how many leading
// blocks completed, and the error that stopped the next one.
func (i *Indexer) auditArchiveBlocks(blocks []*archiveAuditBlock) (int, error) {
	errs := make([]error, len(blocks))
	var next atomic.Int64
	var failed atomic.Bool
	var wg sync.WaitGroup
	for range min(i.archiveAudit.workers, len(blocks)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Blocks are claimed in order and a claimed block always finishes,
			// so everything before the first failure has completed.
			for !failed.Load() {
				index := int(next.Add(1)) - 1
				if index >= len(blocks) {
					return
				}
				block := blocks[index]
				if len(block.hashes) == 0 {
					continue
				}
				block.missing, errs[index] = i.missingFromArchive(block.slot, block.hashes)
				if errs[index] != nil {
					failed.Store(true)
				}
			}
		}()
	}
	wg.Wait()

	for index, err := range errs {
		if err != nil {
			return index, err
		}
	}
	return len(blocks), nil
}

// missingFromArchive returns the hashes the archive does not list in a slot.
// Only an answer naming a requested hash counts as missing: anything the
// audit does not recognize is an error, never a verdict on a blob.
func (i *Indexer) missingFromArchive(slot uint64, hashes []string) ([]string, error) {
	var missing []string
	for {
		absent, err := i.firstAbsentHash(slot, hashes)
		if err != nil {
			return nil, err
		}
		if absent == archiveAuditSentinel {
			return missing, nil
		}
		remaining := make([]string, 0, len(hashes))
		for _, hash := range hashes {
			if hash != absent {
				remaining = append(remaining, hash)
			}
		}
		if len(remaining) == len(hashes) {
			return nil, fmt.Errorf("archive named a hash that was not requested for slot %d: %s", slot, absent)
		}
		missing = append(missing, absent)
		hashes = remaining
	}
}

// firstAbsentHash asks for hashes plus the sentinel and returns the one the
// archive says it lacks.
func (i *Indexer) firstAbsentHash(slot uint64, hashes []string) (string, error) {
	query := url.Values{"versioned_hashes": append(append([]string{}, hashes...), archiveAuditSentinel)}
	target := fmt.Sprintf("%s/eth/v1/beacon/blobs/%d?%s", i.archiveAudit.url, slot, query.Encode())

	ctx, cancel := context.WithTimeout(i.ctx, archiveAuditTimeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, http.NoBody)
	if err != nil {
		return "", fmt.Errorf("failed to build archive request: %w", err)
	}
	response, err := i.archiveAudit.client.Do(request)
	if err != nil {
		return "", fmt.Errorf("failed to reach the archive: %w", err)
	}
	defer func() { _ = response.Body.Close() }()

	var body struct {
		Message string `json:"message"`
	}
	switch response.StatusCode {
	case http.StatusNotFound:
		if err := json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&body); err != nil {
			return "", fmt.Errorf("failed to read the archive's answer for slot %d: %w", slot, err)
		}
		if match := archiveMissingHash.FindStringSubmatch(body.Message); match != nil {
			return match[1], nil
		}
		return "", fmt.Errorf("unexpected archive answer for slot %d: %q", slot, body.Message)
	case http.StatusServiceUnavailable:
		// The archive also answers 503 when it is short of memory. Only the
		// message tells that apart from having reached the end.
		if err := json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&body); err == nil &&
			archiveNotYet.MatchString(body.Message) {
			return "", errNotArchivedYet
		}
		return "", fmt.Errorf("archive is unavailable for slot %d: %q", slot, body.Message)
	default:
		return "", fmt.Errorf("archive answered %d for slot %d", response.StatusCode, slot)
	}
}
