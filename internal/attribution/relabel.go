package attribution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"go.uber.org/zap"

	"github.com/a-thomas-22/blob-indexer-api/internal/db/models"
	"github.com/a-thomas-22/blob-indexer-api/internal/logger"
)

const (
	// defaultRelabelBatchRows is how many blob rows one transaction relabels.
	// Each row rewrites every blobs index while the page holds the lock live
	// block inserts wait for, so it stays small.
	defaultRelabelBatchRows = 250
	// defaultRelabelPause is the gap between pages that wrote something.
	defaultRelabelPause = 250 * time.Millisecond

	deadlockAttempts = 3
	deadlockBackoff  = 100 * time.Millisecond

	pgSerializationFailure = "40001"
	pgDeadlockDetected     = "40P01"
)

// relabelStats counts the rows a relabel pass changed.
type relabelStats struct {
	Addresses int
	Blobs     int64
	Pending   int64
}

// labelWindow is the block range over which a claim names its address.
type labelWindow struct {
	name      string
	fromBlock int64
	toBlock   int64
}

// labelWindows reduces an address's claims to the windows that decide its blob
// labels, best claim first. The first window containing a block wins, which is
// the choice bestClaimForBlockLocked makes for live blocks.
func labelWindows(claims []Claim) []labelWindow {
	sorted := append([]Claim(nil), claims...)
	sortClaims(sorted)
	windows := make([]labelWindow, 0, len(sorted))
	for _, claim := range sorted {
		if strings.EqualFold(claim.Status, claimStatusDisputed) {
			continue
		}
		window := labelWindow{name: claim.Name, fromBlock: claim.ValidFromBlock, toBlock: math.MaxInt64}
		if claim.ValidToBlock != nil {
			window.toBlock = *claim.ValidToBlock
		}
		windows = append(windows, window)
	}
	return windows
}

// UseWriteLock makes relabeling hold the indexer's write lock for each page.
// Relabeling fires the same rollup triggers as block inserts, and taking the
// same lock is what keeps the two from deadlocking on rollup rows.
func (s *Service) UseWriteLock(lock func() (unlock func())) {
	s.writeLock = lock
}

func (s *Service) lockWrites() (unlock func()) {
	if s.writeLock == nil {
		return func() {}
	}
	return s.writeLock()
}

// relabelPending brings stored blob labels in line with the current claims for
// every address queued by syncBlobListClaims. It must only run after
// publishClaims: every later insert then already uses the new labels, so rows
// committed behind the walk need no second visit.
//
// An address leaves the queue only once all its rows are done, so a restart
// repeats at most the unfinished addresses. A failing address does not hold
// back the others.
func (s *Service) relabelPending(ctx context.Context) error {
	s.claimsMu.RLock()
	claimsLoaded := s.claimsLoaded
	s.claimsMu.RUnlock()
	// Relabeling without claims would strip the names off every queued address.
	if s.db == nil || !claimsLoaded {
		return nil
	}
	addresses, err := loadPendingRelabels(ctx, s.db, s.networkID)
	if err != nil {
		return err
	}
	if len(addresses) == 0 {
		return nil
	}

	logger.Info("Relabeling blobs for changed attributions",
		zap.Int("chain_id", s.networkID),
		zap.Int("addresses", len(addresses)))

	began := time.Now()
	var total relabelStats
	var failures []error
	for _, address := range addresses {
		stats, err := s.relabelAddress(ctx, address)
		total.Blobs += stats.Blobs
		total.Pending += stats.Pending
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failures = append(failures, fmt.Errorf("failed to relabel %s: %w", address, err))
			continue
		}
		total.Addresses++
		logger.Info("Relabeled address",
			zap.Int("chain_id", s.networkID),
			zap.String("address", address),
			zap.Int64("blobs", stats.Blobs),
			zap.Int("addresses_done", total.Addresses),
			zap.Int("addresses_total", len(addresses)))
	}

	logger.Info("Relabel pass finished",
		zap.Int("chain_id", s.networkID),
		zap.Int("addresses_done", total.Addresses),
		zap.Int("addresses_failed", len(failures)),
		zap.Int64("blobs_relabeled", total.Blobs),
		zap.Int64("pending_relabeled", total.Pending),
		zap.Duration("took", time.Since(began)))
	return errors.Join(failures...)
}

func (s *Service) relabelAddress(ctx context.Context, address string) (relabelStats, error) {
	var stats relabelStats

	s.claimsMu.RLock()
	windows := labelWindows(s.claimsByAddr[address])
	s.claimsMu.RUnlock()

	// blobs stores addresses checksummed and claims store them lowercased. The
	// ordered index the walk needs is on the stored spelling, and
	// blob_user_stats holds one row per spelling.
	var senders []string
	if err := s.db.SelectContext(ctx, &senders, `
		SELECT from_address
		FROM blob_user_stats
		WHERE chain_id = $1 AND LOWER(from_address) = $2
		ORDER BY from_address
	`, s.networkID, address); err != nil {
		return stats, fmt.Errorf("failed to list sender spellings: %w", err)
	}

	for _, sender := range senders {
		relabeled, err := s.relabelSender(ctx, sender, windows)
		stats.Blobs += relabeled
		if err != nil {
			return stats, err
		}
	}

	err := retryOnDeadlock(ctx, func() error {
		pending, err := s.finishRelabel(ctx, address)
		stats.Pending = pending
		return err
	})
	return stats, err
}

// relabelSender walks one sender's blobs oldest first, a page per transaction.
func (s *Service) relabelSender(ctx context.Context, sender string, windows []labelWindow) (int64, error) {
	var relabeled int64
	var after time.Time
	for {
		var page relabeledPage
		err := retryOnDeadlock(ctx, func() (err error) {
			page, err = s.relabelPage(ctx, sender, windows, after)
			return err
		})
		if err != nil {
			return relabeled, err
		}
		relabeled += page.updated
		if page.last {
			return relabeled, nil
		}
		after = page.through
		if page.updated == 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return relabeled, ctx.Err()
		case <-time.After(s.relabelPause):
		}
	}
}

// relabeledPage describes one committed page of a sender's walk.
type relabeledPage struct {
	through time.Time
	updated int64
	last    bool
}

func (s *Service) relabelPage(ctx context.Context, sender string, windows []labelWindow, after time.Time) (relabeledPage, error) {
	defer s.lockWrites()()

	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return relabeledPage{}, fmt.Errorf("failed to begin relabel transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Turns off the triggers that would recompute both aggregates from scratch
	// on every page (migration 000023). The statements below stand in for them.
	if _, err := tx.ExecContext(ctx, `SET LOCAL blob_indexer.relabeling = 'on'`); err != nil {
		return relabeledPage{}, fmt.Errorf("failed to take over label maintenance: %w", err)
	}

	// The page ends on a timestamp, not a row count, so a block's blobs are
	// never split. next is the first row beyond it.
	var bounds struct {
		Through sql.NullTime `db:"through"`
		Next    sql.NullTime `db:"next"`
	}
	if err := tx.GetContext(ctx, &bounds, `
		WITH page AS (
			SELECT MAX(timestamp) AS through
			FROM (
				SELECT timestamp
				FROM blobs
				WHERE chain_id = $1 AND from_address = $2 AND timestamp > $3::timestamp
				ORDER BY timestamp
				LIMIT $4
			) rows
		)
		SELECT
			page.through,
			(
				SELECT b.timestamp
				FROM blobs b
				WHERE b.chain_id = $1 AND b.from_address = $2 AND b.timestamp > page.through
				ORDER BY b.timestamp
				LIMIT 1
			) AS next
		FROM page
	`, s.networkID, sender, after, s.relabelBatchRows); err != nil {
		return relabeledPage{}, fmt.Errorf("failed to find the next relabel page: %w", err)
	}

	page := relabeledPage{through: bounds.Through.Time.UTC(), last: !bounds.Next.Valid}
	if bounds.Through.Valid {
		page.updated, err = s.relabelBlobs(ctx, tx, sender, windows, after, page.through)
		if err != nil {
			return relabeledPage{}, err
		}
		if err := s.relabelRollups(ctx, tx, sender, after, page.through, bounds.Next); err != nil {
			return relabeledPage{}, err
		}
	}
	if page.last {
		if err := s.relabelUserStats(ctx, tx, sender, len(windows) > 0); err != nil {
			return relabeledPage{}, err
		}
	}

	if err := tx.Commit(); err != nil {
		return relabeledPage{}, fmt.Errorf("failed to commit relabel page: %w", err)
	}
	return page, nil
}

// relabelBlobs relabels a sender's rows in (after, through].
func (s *Service) relabelBlobs(ctx context.Context, tx *sqlx.Tx, sender string, windows []labelWindow, after, through time.Time) (int64, error) {
	names := make([]string, 0, len(windows))
	fromBlocks := make([]int64, 0, len(windows))
	toBlocks := make([]int64, 0, len(windows))
	for _, window := range windows {
		names = append(names, window.name)
		fromBlocks = append(fromBlocks, window.fromBlock)
		toBlocks = append(toBlocks, window.toBlock)
	}

	res, err := tx.ExecContext(ctx, `
		WITH page AS (
			SELECT
				b.id,
				COALESCE(b.user_attribution, '') AS old_label,
				COALESCE((
					SELECT w.name
					FROM unnest($5::text[], $6::bigint[], $7::bigint[])
						WITH ORDINALITY AS w(name, from_block, to_block, rank)
					WHERE b.block_number BETWEEN w.from_block AND w.to_block
					ORDER BY w.rank
					LIMIT 1
				), '') AS new_label
			FROM blobs b
			WHERE b.chain_id = $1
				AND b.from_address = $2
				AND b.timestamp > $3::timestamp
				AND b.timestamp <= $4::timestamp
				AND b.block_number >= 0
		)
		UPDATE blobs b
		SET user_attribution = page.new_label
		FROM page
		WHERE b.id = page.id AND page.old_label <> page.new_label
	`, s.networkID, sender, after, through,
		pq.Array(names), pq.Array(fromBlocks), pq.Array(toBlocks))
	if err != nil {
		return 0, fmt.Errorf("failed to relabel blobs: %w", err)
	}
	return rowsAffected(res), nil
}

// relabelRollups refreshes the chart buckets whose last row is in the page. A
// bucket that continues into the next page waits for it, so each is read once
// however many pages it spans. It runs even when no blob changed: an earlier
// interrupted walk can have relabeled a bucket's rows without reaching its end.
//
// It goes through the per-bucket function rather than one joined UPDATE, which
// Postgres plans as a scan of every rollup the sender has.
func (s *Service) relabelRollups(ctx context.Context, tx *sqlx.Tx, sender string, after, through time.Time, next sql.NullTime) error {
	if _, err := tx.ExecContext(ctx, `
		SELECT blob_chart_rollups_refresh($1, bucket.bucket_seconds, bucket.bucket_start, $2)
		FROM (
			SELECT DISTINCT g.bucket_seconds, chart_rollup_bucket_start(p.timestamp, g.bucket_seconds) AS bucket_start
			FROM blobs p
			CROSS JOIN LATERAL chart_rollup_bucket_seconds_for(p.timestamp) g
			WHERE p.chain_id = $1
				AND p.from_address = $2
				AND p.timestamp > $3::timestamp
				AND p.timestamp <= $4::timestamp
		) bucket
		WHERE $5::timestamp IS NULL
			OR bucket.bucket_start < chart_rollup_bucket_start($5::timestamp, bucket.bucket_seconds)
	`, s.networkID, sender, after, through, next); err != nil {
		return fmt.Errorf("failed to refresh chart rollups: %w", err)
	}
	return nil
}

// relabelUserStats gives the sender its newest label. It reads the blobs again
// rather than trusting the walk, because a reindex can fill in rows behind it.
func (s *Service) relabelUserStats(ctx context.Context, tx *sqlx.Tx, sender string, canHaveLabel bool) error {
	if _, err := tx.ExecContext(ctx, `
		UPDATE blob_user_stats u
		SET user_attribution = newest.label, updated_at = NOW()
		FROM (
			SELECT COALESCE((
				SELECT BTRIM(b.user_attribution)
				FROM blobs b
				WHERE $3::boolean
					AND b.chain_id = $1
					AND b.from_address = $2
					AND NULLIF(BTRIM(b.user_attribution), '') IS NOT NULL
				ORDER BY b.timestamp DESC
				LIMIT 1
			), '') AS label
		) newest
		WHERE u.chain_id = $1 AND u.from_address = $2 AND u.user_attribution <> newest.label
	`, s.networkID, sender, canHaveLabel); err != nil {
		return fmt.Errorf("failed to set the sender's current label: %w", err)
	}
	return nil
}

// finishRelabel relabels an address's pending blobs with its current name and
// takes the address off the queue.
func (s *Service) finishRelabel(ctx context.Context, address string) (int64, error) {
	defer s.lockWrites()()

	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to begin relabel completion: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// A claim can start or end while the walk runs, so the name is looked up at
	// the head as it is now. With nothing indexed there is no head to ask about.
	var head int64
	if err := tx.GetContext(ctx, &head, `
		SELECT COALESCE(MAX(block_number), -1) FROM indexed_blocks WHERE chain_id = $1
	`, s.networkID); err != nil {
		return 0, fmt.Errorf("failed to load the indexed head: %w", err)
	}
	var pending int64
	if head >= 0 {
		res, err := tx.ExecContext(ctx, `
			UPDATE mempool_blobs
			SET user_attribution = $1
			WHERE chain_id = $2
				AND LOWER(from_address) = $3
				AND COALESCE(user_attribution, '') <> $1
		`, s.GetUserAttributionForBlock(address, head), s.networkID, address)
		if err != nil {
			return 0, fmt.Errorf("failed to relabel pending blobs: %w", err)
		}
		pending = rowsAffected(res)
	}

	if _, err := tx.ExecContext(ctx, `
		UPDATE indexer_metadata
		SET value = (value::jsonb - $3::text)::text
		WHERE chain_id = $1 AND key = $2
	`, s.networkID, models.MetadataBlobListRelabelPending, address); err != nil {
		return 0, fmt.Errorf("failed to dequeue the address: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("failed to commit relabel completion: %w", err)
	}
	return pending, nil
}

// loadPendingRelabels reads the addresses whose stored labels may not match
// their claims yet.
func loadPendingRelabels(ctx context.Context, q sqlx.QueryerContext, networkID int) ([]string, error) {
	var addresses []string
	if err := sqlx.SelectContext(ctx, q, &addresses, `
		SELECT jsonb_array_elements_text(value::jsonb) AS address
		FROM indexer_metadata
		WHERE chain_id = $1 AND key = $2
		ORDER BY address
	`, networkID, models.MetadataBlobListRelabelPending); err != nil {
		return nil, fmt.Errorf("failed to load pending relabels: %w", err)
	}
	return addresses, nil
}

// retryOnDeadlock reruns a transaction Postgres aborted to break a lock cycle.
func retryOnDeadlock(ctx context.Context, do func() error) error {
	for attempt := 1; ; attempt++ {
		err := do()
		var pqErr *pq.Error
		if err == nil || attempt == deadlockAttempts || !errors.As(err, &pqErr) ||
			(pqErr.Code != pgDeadlockDetected && pqErr.Code != pgSerializationFailure) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * deadlockBackoff):
		}
	}
}
