package attribution

import (
	"context"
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
	// Each row rewrites every blobs index and refreshes its rollup buckets, and
	// the page holds the lock live block inserts wait for, so it stays small.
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
// every address queued by syncBlobListClaims. It must only run after setClaims
// has published those claims: live inserts then already use the new labels, so
// rows committed behind the walk need no second visit.
//
// An address leaves the queue only once all its rows are done, so a restart
// repeats at most the unfinished addresses. A failing address does not hold
// back the others.
func (s *Service) relabelPending(ctx context.Context) error {
	if s.db == nil {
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
	cursor := relabelCursor{}
	for {
		var next relabelCursor
		var updated int64
		err := retryOnDeadlock(ctx, func() (err error) {
			next, updated, err = s.relabelPage(ctx, sender, windows, cursor)
			return err
		})
		if err != nil {
			return relabeled, err
		}
		relabeled += updated
		if next.done {
			return relabeled, nil
		}
		cursor = next
		if updated == 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return relabeled, ctx.Err()
		case <-time.After(s.relabelPause):
		}
	}
}

// relabelCursor is how far a sender's walk has got.
type relabelCursor struct {
	after time.Time
	// label is the newest non-empty label seen so far, which becomes the
	// sender's label in blob_user_stats.
	label string
	done  bool
}

func (s *Service) relabelPage(ctx context.Context, sender string, windows []labelWindow, cursor relabelCursor) (next relabelCursor, updated int64, err error) {
	defer s.lockWrites()()

	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return cursor, 0, fmt.Errorf("failed to begin relabel transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Clearing a label otherwise makes the blob_user_stats trigger rescan the
	// sender's whole history on every page (migration 000022). The last page
	// sets the label itself.
	if _, err := tx.ExecContext(ctx, `SET LOCAL blob_indexer.defer_user_stats_refresh = 'on'`); err != nil {
		return cursor, 0, fmt.Errorf("failed to defer the user stats refresh: %w", err)
	}

	var page struct {
		Rows    int       `db:"row_count"`
		Through time.Time `db:"through"`
	}
	if err := tx.GetContext(ctx, &page, `
		SELECT COUNT(*) AS row_count, COALESCE(MAX(timestamp), $3::timestamp) AS through
		FROM (
			SELECT timestamp
			FROM blobs
			WHERE chain_id = $1 AND from_address = $2 AND timestamp > $3::timestamp
			ORDER BY timestamp
			LIMIT $4
		) page
	`, s.networkID, sender, cursor.after, s.relabelBatchRows); err != nil {
		return cursor, 0, fmt.Errorf("failed to find the next relabel page: %w", err)
	}

	next = relabelCursor{after: page.Through.UTC(), label: cursor.label, done: page.Rows < s.relabelBatchRows}
	if page.Rows > 0 {
		label, count, err := s.relabelRange(ctx, tx, sender, windows, cursor.after, next.after)
		if err != nil {
			return cursor, 0, err
		}
		updated = count
		if label != "" {
			next.label = label
		}
	}

	if next.done {
		if _, err := tx.ExecContext(ctx, `
			UPDATE blob_user_stats
			SET user_attribution = BTRIM($3::text), updated_at = NOW()
			WHERE chain_id = $1 AND from_address = $2
				AND user_attribution IS DISTINCT FROM BTRIM($3::text)
		`, s.networkID, sender, next.label); err != nil {
			return cursor, 0, fmt.Errorf("failed to set the sender's current label: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return cursor, 0, fmt.Errorf("failed to commit relabel page: %w", err)
	}
	return next, updated, nil
}

// relabelRange relabels a sender's rows in (after, through]. The bound is a
// timestamp rather than a row count so a block's blobs are never split.
func (s *Service) relabelRange(ctx context.Context, tx *sqlx.Tx, sender string, windows []labelWindow, after, through time.Time) (label string, updated int64, err error) {
	names := make([]string, 0, len(windows))
	fromBlocks := make([]int64, 0, len(windows))
	toBlocks := make([]int64, 0, len(windows))
	for _, window := range windows {
		names = append(names, window.name)
		fromBlocks = append(fromBlocks, window.fromBlock)
		toBlocks = append(toBlocks, window.toBlock)
	}

	var result struct {
		Label   string `db:"label"`
		Updated int64  `db:"updated"`
	}
	if err := tx.GetContext(ctx, &result, `
		WITH page AS (
			SELECT
				b.id,
				b.timestamp,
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
		), relabeled AS (
			UPDATE blobs b
			SET user_attribution = page.new_label
			FROM page
			WHERE b.id = page.id AND page.old_label <> page.new_label
			RETURNING b.id
		)
		SELECT
			COALESCE((
				SELECT new_label FROM page WHERE new_label <> '' ORDER BY timestamp DESC LIMIT 1
			), '') AS label,
			(SELECT COUNT(*) FROM relabeled) AS updated
	`, s.networkID, sender, after, through,
		pq.Array(names), pq.Array(fromBlocks), pq.Array(toBlocks)); err != nil {
		return "", 0, fmt.Errorf("failed to relabel blobs: %w", err)
	}
	return result.Label, result.Updated, nil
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

	res, err := tx.ExecContext(ctx, `
		UPDATE mempool_blobs
		SET user_attribution = $1
		WHERE chain_id = $2
			AND LOWER(from_address) = $3
			AND COALESCE(user_attribution, '') <> $1
	`, s.GetUserAttribution(address), s.networkID, address)
	if err != nil {
		return 0, fmt.Errorf("failed to relabel pending blobs: %w", err)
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
	return rowsAffected(res), nil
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
