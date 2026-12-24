package indexer

import (
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/core/types"
	"go.uber.org/zap"

	"github.com/a-thomas-22/blob-indexer-api/internal/config"
	"github.com/a-thomas-22/blob-indexer-api/internal/db"
	"github.com/a-thomas-22/blob-indexer-api/internal/db/models"
	"github.com/a-thomas-22/blob-indexer-api/internal/logger"
)

const (
	// defaultVersionedHashBackfillWindowBlocks is how many blocks one step
	// covers, and so how much a restart repeats.
	defaultVersionedHashBackfillWindowBlocks int64 = 2000
	// defaultVersionedHashBackfillUpdateBatch is how many blocks one UPDATE
	// carries.
	defaultVersionedHashBackfillUpdateBatch = 100
	// defaultVersionedHashBackfillFetchWorkers bounds concurrent block
	// fetches; the RPC client's own rate limit applies on top.
	defaultVersionedHashBackfillFetchWorkers = 4
	versionedHashBackfillAttempts            = 3
	defaultVersionedHashBackfillRetryBackoff = 2 * time.Second
	// versionedHashBackfillProgressEvery is how many windows pass between
	// progress log lines.
	versionedHashBackfillProgressEvery = 50
)

// versionedHashBackfillSettings tunes runVersionedHashBackfill.
type versionedHashBackfillSettings struct {
	enabled      bool
	pause        time.Duration
	windowBlocks int64
	updateBatch  int
	fetchWorkers int
	retryBackoff time.Duration
}

func newVersionedHashBackfillSettings(cfg config.IndexerConfig) versionedHashBackfillSettings {
	return versionedHashBackfillSettings{
		enabled:      cfg.VersionedHashBackfillEnabled,
		pause:        max(cfg.VersionedHashBackfillPause, 0),
		windowBlocks: defaultVersionedHashBackfillWindowBlocks,
		updateBatch:  defaultVersionedHashBackfillUpdateBatch,
		fetchWorkers: defaultVersionedHashBackfillFetchWorkers,
		retryBackoff: defaultVersionedHashBackfillRetryBackoff,
	}
}

// runVersionedHashBackfill fills versioned_hash onto blob rows indexed before
// migration 000007 stored it. It walks indexed history oldest first,
// refetches the blocks that hold such a row, and updates the rows in place,
// so nothing disappears from the API meanwhile.
//
// The checkpoint covers only an unbroken run of windows verified to have no
// row left without a hash; the archive audit relies on that. A block that
// cannot be filled holds the checkpoint for the next start to retry, while
// this walk carries on past it.
func (i *Indexer) runVersionedHashBackfill() {
	bounds, err := i.db.IndexedBlockBounds(i.ctx, i.network.ChainID)
	var checkpoint int64
	if err == nil {
		checkpoint, err = i.versionedHashBackfillCheckpoint()
	}
	if err != nil {
		if i.ctx.Err() == nil {
			logger.Error("Failed to start the versioned hash backfill",
				zap.String("network", i.network.Name),
				zap.Error(err))
		}
		return
	}
	from := max(bounds.Min, checkpoint+1)
	if !bounds.HasBlocks || from > bounds.Max {
		return
	}
	logger.Info("Backfilling versioned hashes",
		zap.String("network", i.network.Name),
		zap.Int64("from_block", from),
		zap.Int64("to_block", bounds.Max),
		zap.Duration("pause", i.versionedHashBackfill.pause))

	began := time.Now()
	var windows, incomplete, updated int64
	for start := from; start <= bounds.Max; start += i.versionedHashBackfill.windowBlocks {
		if start > from && !i.pauseVersionedHashBackfill() {
			return
		}
		end := min(start+i.versionedHashBackfill.windowBlocks-1, bounds.Max)
		left, written, err := i.backfillVersionedHashWindow(start, end)
		updated += written
		if err != nil {
			if i.ctx.Err() == nil {
				logger.Error("Versioned hash backfill aborted until the next start",
					zap.String("network", i.network.Name),
					zap.Int64("window_start", start),
					zap.Error(err))
			}
			return
		}
		if len(left) > 0 {
			incomplete++
			logger.Warn("Versioned hash backfill left blocks unfilled",
				zap.String("network", i.network.Name),
				zap.Int64s("blocks", left))
		}
		if incomplete == 0 {
			i.setVersionedHashBackfillCheckpoint(end)
		}
		windows++
		if windows%versionedHashBackfillProgressEvery == 0 {
			logger.Info("Versioned hash backfill progress",
				zap.String("network", i.network.Name),
				zap.Int64("through_block", end),
				zap.Int64("to_block", bounds.Max),
				zap.Int64("rows_updated", updated),
				zap.Int64("incomplete_windows", incomplete),
				zap.Duration("elapsed", time.Since(began)))
		}
	}
	logger.Info("Versioned hash backfill finished",
		zap.String("network", i.network.Name),
		zap.Int64("through_block", bounds.Max),
		zap.Int64("rows_updated", updated),
		zap.Int64("incomplete_windows", incomplete),
		zap.Duration("took", time.Since(began)))
}

// backfillVersionedHashWindow fills one window and returns the blocks it
// could not. Only database failures are errors.
func (i *Indexer) backfillVersionedHashWindow(start, end int64) (left []int64, updated int64, err error) {
	blocks, err := i.blocksMissingVersionedHashes(start, end)
	if err != nil || len(blocks) == 0 {
		return nil, 0, err
	}
	for first := 0; first < len(blocks); first += i.versionedHashBackfill.updateBatch {
		if first > 0 && !i.pauseVersionedHashBackfill() {
			return nil, updated, i.ctx.Err()
		}
		batch := blocks[first:min(first+i.versionedHashBackfill.updateBatch, len(blocks))]
		hashes := i.fetchVersionedHashes(batch)
		err := i.retryVersionedHashBackfill("writing hashes", batch[0], func() error {
			unlockWrites := i.lockDBWrites()
			defer unlockWrites()
			written, err := i.db.UpdateBlobVersionedHashes(i.ctx, i.network.ChainID, hashes)
			updated += written
			return err
		})
		if err != nil {
			return nil, updated, err
		}
	}
	left, err = i.blocksMissingVersionedHashes(start, end)
	return left, updated, err
}

func (i *Indexer) blocksMissingVersionedHashes(start, end int64) (blocks []int64, err error) {
	err = i.retryVersionedHashBackfill("listing blocks", start, func() error {
		blocks, err = i.db.BlocksMissingVersionedHashes(i.ctx, i.network.ChainID, start, end)
		return err
	})
	return blocks, err
}

// fetchVersionedHashes fetches blocks concurrently and returns their blobs'
// hashes. A block that fails every attempt contributes nothing, which the
// window's recheck detects.
func (i *Indexer) fetchVersionedHashes(blocks []int64) []db.BlobVersionedHashUpdate {
	fetched := make([][]db.BlobVersionedHashUpdate, len(blocks))
	tasks := make(chan int, len(blocks))
	for index := range blocks {
		tasks <- index
	}
	close(tasks)

	var wg sync.WaitGroup
	for range min(i.versionedHashBackfill.fetchWorkers, len(blocks)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for index := range tasks {
				var block *types.Block
				err := i.retryVersionedHashBackfill("fetching block", blocks[index], func() (err error) {
					block, err = i.ethClient.GetBlockByNumber(i.ctx, uint64(blocks[index]))
					return err
				})
				if err == nil {
					fetched[index] = i.blockVersionedHashes(block)
				}
			}
		}()
	}
	wg.Wait()

	var updates []db.BlobVersionedHashUpdate
	for _, hashes := range fetched {
		updates = append(updates, hashes...)
	}
	return updates
}

// blockVersionedHashes numbers a block's blobs the way processBlock does,
// including that a transaction without a recoverable sender takes no numbers.
func (i *Indexer) blockVersionedHashes(block *types.Block) []db.BlobVersionedHashUpdate {
	var updates []db.BlobVersionedHashUpdate
	for _, tx := range block.Transactions() {
		if !i.ethClient.IsBlobTransaction(tx) {
			continue
		}
		if _, err := i.getSender(tx); err != nil {
			continue
		}
		for _, hash := range tx.BlobHashes() {
			updates = append(updates, db.BlobVersionedHashUpdate{
				BlockNumber:   block.Number().Int64(),
				BlobIndex:     len(updates),
				TxHash:        tx.Hash().Hex(),
				VersionedHash: hash.Hex(),
			})
		}
	}
	return updates
}

// retryVersionedHashBackfill runs do until it succeeds, attempts run out, or
// the indexer stops, and returns the last error.
func (i *Indexer) retryVersionedHashBackfill(step string, block int64, do func() error) error {
	for attempt := 1; ; attempt++ {
		err := do()
		if err == nil {
			return nil
		}
		if i.ctx.Err() != nil {
			return i.ctx.Err()
		}
		logger.Warn("Versioned hash backfill step failed",
			zap.String("network", i.network.Name),
			zap.String("step", step),
			zap.Int64("block", block),
			zap.Int("attempt", attempt),
			zap.Error(err))
		if attempt == versionedHashBackfillAttempts {
			return err
		}
		select {
		case <-i.ctx.Done():
			return i.ctx.Err()
		case <-time.After(time.Duration(attempt) * i.versionedHashBackfill.retryBackoff):
		}
	}
}

// pauseVersionedHashBackfill waits the configured pause, returning false when
// the indexer stopped meanwhile.
func (i *Indexer) pauseVersionedHashBackfill() bool {
	select {
	case <-i.ctx.Done():
	case <-time.After(i.versionedHashBackfill.pause):
	}
	return i.ctx.Err() == nil
}

// versionedHashBackfillCheckpoint reads the block through which every blob row
// has a versioned hash, or zero when no window has completed.
func (i *Indexer) versionedHashBackfillCheckpoint() (int64, error) {
	value, err := i.db.GetNetworkMetadata(i.ctx, i.network.ChainID, models.MetadataVersionedHashBackfillBlock)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	block, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("failed to parse the versioned hash backfill checkpoint: %w", err)
	}
	return block, nil
}

// setVersionedHashBackfillCheckpoint saves progress. A failed write only
// costs a repeated window on the next start.
func (i *Indexer) setVersionedHashBackfillCheckpoint(block int64) {
	i.mu.Lock()
	err := i.db.SetNetworkMetadata(i.ctx, i.network.ChainID,
		models.MetadataVersionedHashBackfillBlock, strconv.FormatInt(block, 10))
	i.mu.Unlock()
	if err != nil && i.ctx.Err() == nil {
		logger.Warn("Failed to checkpoint the versioned hash backfill",
			zap.String("network", i.network.Name),
			zap.Int64("block", block),
			zap.Error(err))
	}
}
