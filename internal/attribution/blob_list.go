package attribution

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"go.uber.org/zap"

	"github.com/a-thomas-22/blob-indexer-api/internal/db/models"
	"github.com/a-thomas-22/blob-indexer-api/internal/logger"
)

const (
	blobListSource         = "blob-list"
	defaultBlobListBaseURL = "https://github.com/tirante-dev/blob-list/releases/latest/download"
	defaultRequestTimeout  = 10 * time.Second
	maxBlobListBodyBytes   = 10 << 20

	// blobListUserDescriptionPrefix marks the blob_users rows this sync owns.
	// Claim.description() always emits "source=<source>; ..." first, so every
	// row the sync writes for a blob-list claim carries this prefix and rows
	// added by hand (Service.AddKnownUser) do not — which is what lets the
	// reconcile below delete only its own rows.
	blobListUserDescriptionPrefix = "source=" + blobListSource + ";"

	claimStatusActive        = "active"
	claimStatusDisputed      = "disputed"
	claimConfidenceConfirmed = "confirmed"
	claimConfidenceProbable  = "probable"
	claimConfidencePossible  = "possible"
)

// errBlobListNotFound signals that the blob-list has no artifact for this
// chain (HTTP 404). This is expected for networks the blob-list does not cover
// (e.g. testnets), so it is treated as "no attribution data" rather than a
// failure that should spam error logs or wipe existing state.
var errBlobListNotFound = errors.New("blob-list artifact not found")

// BlobListConfig controls dynamic loading of tirante-dev/blob-list artifacts.
type BlobListConfig struct {
	Enabled         bool
	BaseURL         string
	RefreshInterval time.Duration
	RequestTimeout  time.Duration
}

func (cfg BlobListConfig) withDefaults() BlobListConfig {
	if cfg.BaseURL == "" {
		cfg.BaseURL = defaultBlobListBaseURL
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = defaultRequestTimeout
	}
	return cfg
}

// Claim represents a blob-list attribution claim.
type Claim struct {
	ChainID        int    `db:"chain_id"`
	Source         string `db:"source"`
	Address        string `db:"address"`
	EntityID       string `db:"entity_id"`
	Name           string `db:"name"`
	Category       string `db:"category"`
	Role           string `db:"role"`
	Confidence     string `db:"confidence"`
	Status         string `db:"status"`
	ValidFromBlock int64  `db:"valid_from_block"`
	ValidToBlock   *int64 `db:"valid_to_block"`
}

type blobListArtifact struct {
	SchemaVersion   int                        `json:"schema_version"`
	SubmissionChain string                     `json:"submission_chain"`
	Addresses       map[string][]blobListClaim `json:"addresses"`
}

type blobListClaim struct {
	EntityID       string `json:"entity_id"`
	Name           string `json:"name"`
	Category       string `json:"category"`
	Role           string `json:"role"`
	Confidence     string `json:"confidence"`
	Status         string `json:"status"`
	ValidFromBlock int64  `json:"valid_from_block"`
	ValidToBlock   *int64 `json:"valid_to_block"`
}

type blobListSyncStats struct {
	Claims            int
	CurrentUsers      int
	CurrentBlock      int64
	ChangedAddresses  int
	BlobUsersDeleted  int64
	BlobUsersUpserted int64
}

// RefreshBlobList fetches the latest blob-list artifact, updates the runtime
// mappings, and relabels the stored blobs whose attribution changed. After a
// large artifact change the relabel can take hours; it runs in small
// transactions and resumes on the next refresh if interrupted.
func (s *Service) RefreshBlobList(ctx context.Context) error {
	if !s.blobList.Enabled {
		return nil
	}
	refreshErr := s.refreshBlobListClaims(ctx)
	// The queue belongs to the claims already published, so a failed fetch is
	// no reason to leave it for another interval.
	return errors.Join(refreshErr, s.relabelPending(ctx))
}

// loadStoredClaims publishes the claims from the last successful sync. Startup
// needs them when the artifact cannot be fetched: blobs indexed without claims
// are stored unlabeled, and the next sync sees no change to correct them by.
func (s *Service) loadStoredClaims(ctx context.Context) error {
	if s.db == nil {
		return nil
	}
	claims, err := queryBlobListClaims(ctx, s.db, s.networkID)
	if err != nil {
		return err
	}
	head, err := queryAttributionHead(ctx, s.db, s.networkID)
	if err != nil {
		return err
	}
	s.publishClaims(claims, head)
	return nil
}

// publishClaims swaps in new claims under the write lock, so that every block
// labeled from the old ones has committed before the relabel looks for it.
func (s *Service) publishClaims(claims []Claim, currentBlock int64) {
	defer s.lockWrites()()
	s.setClaims(claims, currentBlock)
}

// refreshBlobListClaims fetches the artifact, stores its claims, and publishes
// them to the runtime mappings.
func (s *Service) refreshBlobListClaims(ctx context.Context) error {
	cfg := s.blobList.withDefaults()
	if !cfg.Enabled {
		return nil
	}

	claims, err := s.fetchBlobListClaims(ctx, cfg)
	if err != nil {
		if errors.Is(err, errBlobListNotFound) {
			// No artifact for this chain. Expected for networks the blob-list
			// does not cover (e.g. testnets like Hoodi), but a 404 on a chain
			// that should be covered also points at a misconfigured base URL —
			// hence Warn (not Error) with the URL so it stays actionable. Skip
			// without touching the DB so existing attribution state is preserved.
			logger.Warn("No blob-list attribution artifact for chain; skipping refresh (verify base URL if this chain should be covered)",
				zap.Int("chain_id", s.networkID),
				zap.String("url", s.blobListURL(cfg)))
			return nil
		}
		return err
	}

	stats := blobListSyncStats{Claims: len(claims)}
	if s.db != nil {
		err = retryOnDeadlock(ctx, func() (err error) {
			stats, err = s.syncBlobListClaims(ctx, claims)
			return err
		})
		if err != nil {
			return err
		}
	}

	s.publishClaims(claims, stats.CurrentBlock)

	logger.Info("Blob-list attributions refreshed",
		zap.Int("chain_id", s.networkID),
		zap.Int("claims", stats.Claims),
		zap.Int("current_users", stats.CurrentUsers),
		zap.Int("changed_addresses", stats.ChangedAddresses),
		zap.Int64("blob_users_deleted", stats.BlobUsersDeleted),
		zap.Int64("blob_users_upserted", stats.BlobUsersUpserted))

	return nil
}

// startBlobListRefresh runs the background work until ctx ends. Wait returns
// once it has stopped.
func (s *Service) startBlobListRefresh(ctx context.Context) {
	s.refreshMu.Lock()
	if s.refreshing {
		s.refreshMu.Unlock()
		return
	}
	s.refreshing = true
	s.refreshMu.Unlock()

	s.background.Add(1)
	go func() {
		defer s.background.Done()
		defer func() {
			s.refreshMu.Lock()
			s.refreshing = false
			s.refreshMu.Unlock()
		}()
		s.runBlobListRefresh(ctx)
	}()
}

// runBlobListRefresh works off the relabel queue and fetches the artifact every
// interval. A failed relabel is tried again sooner than that: until it succeeds,
// the address's blobs and aggregates disagree.
func (s *Service) runBlobListRefresh(ctx context.Context) {
	interval := s.blobList.RefreshInterval
	nextFetch := time.Now().Add(interval)
	for {
		var err error
		if interval > 0 && !time.Now().Before(nextFetch) {
			err = s.RefreshBlobList(ctx)
			nextFetch = time.Now().Add(interval)
		} else {
			err = s.relabelPending(ctx)
		}
		if ctx.Err() != nil {
			return
		}

		wait := time.Until(nextFetch)
		if err != nil {
			logger.Error("Failed to refresh blob-list attributions",
				zap.Int("chain_id", s.networkID),
				zap.Error(err))
			if interval <= 0 || wait > s.relabelRetry {
				wait = s.relabelRetry
			}
		} else if interval <= 0 {
			return
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func (s *Service) fetchBlobListClaims(ctx context.Context, cfg BlobListConfig) ([]Claim, error) {
	ctx, cancel := context.WithTimeout(ctx, cfg.RequestTimeout)
	defer cancel()

	url := s.blobListURL(cfg)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return nil, fmt.Errorf("failed to create blob-list request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "blob-indexer-api")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch blob-list artifact: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, errBlobListNotFound
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("blob-list artifact returned status %s", resp.Status)
	}

	var artifact blobListArtifact
	decoder := json.NewDecoder(io.LimitReader(resp.Body, maxBlobListBodyBytes))
	if err := decoder.Decode(&artifact); err != nil {
		return nil, fmt.Errorf("failed to decode blob-list artifact: %w", err)
	}

	expectedChain := fmt.Sprintf("eip155-%d", s.networkID)
	if artifact.SchemaVersion != 1 {
		return nil, fmt.Errorf("unsupported blob-list schema version %d", artifact.SchemaVersion)
	}
	if artifact.SubmissionChain != expectedChain {
		return nil, fmt.Errorf("blob-list submission chain %q does not match %q", artifact.SubmissionChain, expectedChain)
	}

	claims := make([]Claim, 0, len(artifact.Addresses))
	for address, entries := range artifact.Addresses {
		normalized := normalizeAddress(address)
		for _, entry := range entries {
			if strings.TrimSpace(entry.Name) == "" || entry.EntityID == "" {
				continue
			}
			claims = append(claims, Claim{
				ChainID:        s.networkID,
				Source:         blobListSource,
				Address:        normalized,
				EntityID:       entry.EntityID,
				Name:           entry.Name,
				Category:       entry.Category,
				Role:           entry.Role,
				Confidence:     entry.Confidence,
				Status:         entry.Status,
				ValidFromBlock: entry.ValidFromBlock,
				ValidToBlock:   entry.ValidToBlock,
			})
		}
	}

	sortClaims(claims)
	return claims, nil
}

func (s *Service) blobListURL(cfg BlobListConfig) string {
	baseURL := strings.TrimRight(cfg.BaseURL, "/")
	return fmt.Sprintf("%s/eip155-%d.json", baseURL, s.networkID)
}

func (s *Service) setClaims(claims []Claim, currentBlock ...int64) {
	claimsByAddr := make(map[string][]Claim)
	for _, claim := range claims {
		claim.Address = normalizeAddress(claim.Address)
		claimsByAddr[claim.Address] = append(claimsByAddr[claim.Address], claim)
	}
	for address := range claimsByAddr {
		sortClaims(claimsByAddr[address])
	}

	atBlock := int64(-1)
	if len(currentBlock) > 0 {
		atBlock = currentBlock[0]
	}
	currentUsers := bestClaimsAtBlock(claims, atBlock)

	s.claimsMu.Lock()
	s.claimsByAddr = claimsByAddr
	s.claimsLoaded = true
	s.claimsMu.Unlock()

	s.knownUsersMu.Lock()
	s.knownUsers = make(map[string]string, len(currentUsers))
	for address, claim := range currentUsers {
		s.knownUsers[address] = claim.Name
	}
	s.knownUsersMu.Unlock()
}

func (s *Service) bestClaimForBlockLocked(address string, blockNumber int64) (Claim, bool) {
	claims := s.claimsByAddr[address]
	for _, claim := range claims {
		if claim.matchesBlock(blockNumber) {
			return claim, true
		}
	}
	return Claim{}, false
}

func (claim Claim) matchesBlock(blockNumber int64) bool {
	if strings.EqualFold(claim.Status, claimStatusDisputed) {
		return false
	}
	if blockNumber < 0 {
		return strings.EqualFold(claim.Status, claimStatusActive) && claim.ValidToBlock == nil && claim.ValidFromBlock <= 0
	}
	if blockNumber < claim.ValidFromBlock {
		return false
	}
	if claim.ValidToBlock != nil && blockNumber > *claim.ValidToBlock {
		return false
	}
	return true
}

func sortClaims(claims []Claim) {
	sort.SliceStable(claims, func(i, j int) bool {
		return claimSortLess(claims[i], claims[j])
	})
}

func claimSortLess(a, b Claim) bool {
	if aScore, bScore := claimScore(a), claimScore(b); aScore != bScore {
		return aScore > bScore
	}
	if a.ValidFromBlock != b.ValidFromBlock {
		return a.ValidFromBlock > b.ValidFromBlock
	}
	if (a.ValidToBlock == nil) != (b.ValidToBlock == nil) {
		return a.ValidToBlock == nil
	}
	if a.Name != b.Name {
		return a.Name < b.Name
	}
	return a.ValidToBlock != nil && b.ValidToBlock != nil && *a.ValidToBlock > *b.ValidToBlock
}

func claimScore(claim Claim) int {
	score := 0
	switch strings.ToLower(claim.Status) {
	case claimStatusActive:
		score += 100
	case claimStatusDisputed:
		score -= 100
	}
	switch strings.ToLower(claim.Confidence) {
	case claimConfidenceConfirmed:
		score += 30
	case claimConfidenceProbable:
		score += 20
	case claimConfidencePossible:
		score += 10
	}
	return score
}

func bestClaimsAtBlock(claims []Claim, blockNumber int64) map[string]Claim {
	best := make(map[string]Claim)
	for _, claim := range claims {
		if !claim.matchesBlock(blockNumber) {
			continue
		}
		existing, ok := best[claim.Address]
		if !ok || claimSortLess(claim, existing) {
			best[claim.Address] = claim
		}
	}
	return best
}

// changedLabelAddresses lists the addresses whose blobs could be labeled
// differently under current than under previous. Edits that cannot change a
// label, such as a new category or role, do not count.
func changedLabelAddresses(previous, current []Claim) []string {
	previousByAddress := claimsByAddress(previous)
	currentByAddress := claimsByAddress(current)
	addresses := make(map[string]struct{}, len(previousByAddress)+len(currentByAddress))
	for address := range previousByAddress {
		addresses[address] = struct{}{}
	}
	for address := range currentByAddress {
		addresses[address] = struct{}{}
	}

	changed := make([]string, 0, len(addresses))
	for address := range addresses {
		if !slices.Equal(labelWindows(previousByAddress[address]), labelWindows(currentByAddress[address])) {
			changed = append(changed, address)
		}
	}
	sort.Strings(changed)
	return changed
}

func claimsByAddress(claims []Claim) map[string][]Claim {
	byAddress := make(map[string][]Claim)
	for _, claim := range claims {
		claim.Address = normalizeAddress(claim.Address)
		byAddress[claim.Address] = append(byAddress[claim.Address], claim)
	}
	for address := range byAddress {
		sortClaims(byAddress[address])
	}
	return byAddress
}

func queryBlobListClaims(ctx context.Context, q sqlx.QueryerContext, networkID int) ([]Claim, error) {
	var claims []Claim
	if err := sqlx.SelectContext(ctx, q, &claims, `
		SELECT chain_id, source, address, entity_id, name, category, role, confidence, status, valid_from_block, valid_to_block
		FROM blob_attribution_claims
		WHERE chain_id = $1 AND source = $2
	`, networkID, blobListSource); err != nil {
		return nil, fmt.Errorf("failed to load stored blob-list claims: %w", err)
	}
	return claims, nil
}

func queryAttributionHead(ctx context.Context, q sqlx.QueryerContext, networkID int) (int64, error) {
	var head int64
	if err := sqlx.GetContext(ctx, q, &head, `
		SELECT COALESCE(MAX(block_number), -1)
		FROM blobs
		WHERE chain_id = $1 AND block_number >= 0
	`, networkID); err != nil {
		return 0, fmt.Errorf("failed to load latest attribution block: %w", err)
	}
	return head, nil
}

// syncBlobListClaims stores the artifact's claims and the blob_users names
// derived from them, and queues the addresses whose blobs need new labels. It
// writes no blobs itself: they can number millions, and this transaction locks
// blob_users rows that every live block updates.
func (s *Service) syncBlobListClaims(ctx context.Context, claims []Claim) (blobListSyncStats, error) {
	stats := blobListSyncStats{Claims: len(claims)}

	tx, err := s.db.BeginTxx(ctx, &sql.TxOptions{})
	if err != nil {
		return stats, fmt.Errorf("failed to begin blob-list sync transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	previous, err := queryBlobListClaims(ctx, tx, s.networkID)
	if err != nil {
		return stats, err
	}
	stats.CurrentBlock, err = queryAttributionHead(ctx, tx, s.networkID)
	if err != nil {
		return stats, err
	}

	if _, err := tx.ExecContext(ctx, `
		DELETE FROM blob_attribution_claims
		WHERE chain_id = $1 AND source = $2
	`, s.networkID, blobListSource); err != nil {
		return stats, fmt.Errorf("failed to delete previous blob-list claims: %w", err)
	}

	for _, claim := range claims {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO blob_attribution_claims (
				chain_id, source, address, entity_id, name, category, role,
				confidence, status, valid_from_block, valid_to_block, updated_at
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NOW())
		`, claim.ChainID, claim.Source, claim.Address, claim.EntityID, claim.Name, claim.Category,
			claim.Role, claim.Confidence, claim.Status, claim.ValidFromBlock, claim.ValidToBlock); err != nil {
			return stats, fmt.Errorf("failed to insert blob-list claim for %s: %w", claim.Address, err)
		}
	}

	currentUsers := bestClaimsAtBlock(claims, stats.CurrentBlock)
	changedAddresses := changedLabelAddresses(previous, claims)
	stats.CurrentUsers = len(currentUsers)
	stats.ChangedAddresses = len(changedAddresses)

	currentAddresses := make([]string, 0, len(currentUsers))
	for address := range currentUsers {
		currentAddresses = append(currentAddresses, address)
	}
	sort.Strings(currentAddresses)

	// blob_users is the current-only projection of the registry — the full
	// historical address set lives in blob_attribution_claims — so a row
	// belongs here only while its claim is current at the tip. Reconcile
	// against currentUsers directly rather than diffing the previous
	// projection: both projections are evaluated at the *new* tip, so an
	// address whose claim expired since the last refresh is absent from both
	// and its row was never deleted. It then outlived the claim entirely once
	// the artifact dropped or disputed it, leaving /search and the /users name
	// fallback reporting a name the registry no longer stands behind.
	//
	// The description marker scopes the delete to rows this sync wrote, so
	// manually added users (Service.AddKnownUser) survive.
	//
	// A chain with no indexed blobs has no usable tip: CurrentBlock is -1, and
	// matchesBlock(-1) only accepts open-ended claims starting at or before
	// genesis, so currentUsers is empty for a realistic artifact. Reconciling
	// against that would wipe the whole projection before the first blob is
	// indexed or during a reindex that truncates blobs. Skip until there is a
	// real tip to evaluate against — stale rows are recoverable, a wiped
	// projection mid-reindex is a visible outage.
	if stats.CurrentBlock >= 0 {
		staleRes, err := tx.ExecContext(ctx, `
			DELETE FROM blob_users
			WHERE chain_id = $1
				AND starts_with(description, $2)
				AND NOT (address = ANY($3::text[]))
		`, s.networkID, blobListUserDescriptionPrefix, pq.Array(currentAddresses))
		if err != nil {
			return stats, fmt.Errorf("failed to delete stale blob users: %w", err)
		}
		stats.BlobUsersDeleted = rowsAffected(staleRes)
	}

	for _, address := range currentAddresses {
		claim := currentUsers[address]
		description := claim.description()
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO blob_users (chain_id, address, name, description, category, first_seen, last_seen)
			VALUES ($1, $2, $3, $4, $5, NOW(), NOW())
			ON CONFLICT (chain_id, address) DO UPDATE SET
				name = EXCLUDED.name,
				description = EXCLUDED.description,
				category = EXCLUDED.category
		`, s.networkID, claim.Address, claim.Name, description, claim.Category); err != nil {
			return stats, fmt.Errorf("failed to upsert blob user %s: %w", claim.Address, err)
		}
		stats.BlobUsersUpserted++
	}

	// Queued in the same transaction that stores the claims. From here on a
	// diff against the stored claims no longer finds these addresses, so the
	// queue is the only record that their blobs are out of date.
	if len(changedAddresses) > 0 {
		pending, err := loadPendingRelabels(ctx, tx, s.networkID)
		if err != nil {
			return stats, err
		}
		pending = append(pending, changedAddresses...)
		slices.Sort(pending)
		queue, err := json.Marshal(slices.Compact(pending))
		if err != nil {
			return stats, fmt.Errorf("failed to encode pending relabels: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO indexer_metadata (chain_id, key, value)
			VALUES ($1, $2, $3)
			ON CONFLICT (chain_id, key) DO UPDATE SET value = EXCLUDED.value
		`, s.networkID, models.MetadataBlobListRelabelPending, string(queue)); err != nil {
			return stats, fmt.Errorf("failed to queue relabels: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return stats, fmt.Errorf("failed to commit blob-list sync: %w", err)
	}

	return stats, nil
}

// description renders the blob_users description for a claim. The
// "source=<source>;" prefix is emitted unconditionally and first: the stale-row
// reconcile in syncBlobListClaims identifies the rows it owns by matching
// blobListUserDescriptionPrefix, so the prefix must not depend on which
// optional fields the claim carries.
func (claim Claim) description() string {
	parts := []string{
		fmt.Sprintf("entity_id=%s", claim.EntityID),
	}
	if claim.Role != "" {
		parts = append(parts, fmt.Sprintf("role=%s", claim.Role))
	}
	if claim.Confidence != "" {
		parts = append(parts, fmt.Sprintf("confidence=%s", claim.Confidence))
	}
	if claim.Status != "" {
		parts = append(parts, fmt.Sprintf("status=%s", claim.Status))
	}
	return fmt.Sprintf("source=%s; %s", claim.Source, strings.Join(parts, "; "))
}

func rowsAffected(res sql.Result) int64 {
	if res == nil {
		return 0
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return 0
	}
	return rows
}
