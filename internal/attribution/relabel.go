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
	// relabelPageSpan caps how much time one page covers. Every hour, 6 hours
	// and day in it is refreshed under the lock, which for a sender with a blob
	// a day would otherwise be hundreds of them.
	relabelPageSpan = "7 days"
	// defaultRelabelPause is the gap between pages that wrote something.
	defaultRelabelPause = 250 * time.Millisecond
	// defaultRelabelRetry is how soon a failed relabel is tried again.
	defaultRelabelRetry = time.Minute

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
	// Pending blobs first: there are few, they are what the site shows live,
	// and a block that skips one keeps a copy of its label.
	if err := retryOnDeadlock(ctx, func() (err error) {
		total.Pending, err = s.relabelMempool(ctx, addresses)
		return err
	}); err != nil {
		return err
	}
	for _, address := range addresses {
		blobs, err := s.relabelAddress(ctx, address)
		total.Blobs += blobs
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
			zap.Int64("blobs", blobs),
			zap.Int("addresses_done", total.Addresses),
			zap.Int("addresses_total", len(addresses)))
	}

	logger.Info("Relabel pass finished",
		zap.Int("chain_id", s.networkID),
		zap.Int("addresses_done", total.Addresses),
		zap.Int("addresses_failed", len(addresses)-total.Addresses),
		zap.Int64("blobs_relabeled", total.Blobs),
		zap.Int64("pending_relabeled", total.Pending),
		zap.Duration("took", time.Since(began)))
	return errors.Join(failures...)
}

func (s *Service) relabelAddress(ctx context.Context, address string) (int64, error) {
	var relabeled int64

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
		return 0, fmt.Errorf("failed to list sender spellings: %w", err)
	}

	for _, sender := range senders {
		blobs, err := s.relabelSender(ctx, sender, windows)
		relabeled += blobs
		if err != nil {
			return relabeled, err
		}
	}
	return relabeled, retryOnDeadlock(ctx, func() error {
		return s.dequeueRelabel(ctx, address)
	})
}

// relabelSender walks one sender's blobs oldest first, a page per transaction.
func (s *Service) relabelSender(ctx context.Context, sender string, windows []labelWindow) (int64, error) {
	var relabeled int64
	var after time.Time
	for {
		began := time.Now()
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
		// A page with nothing to change is cheap but not free. Resting as long
		// as it took keeps a long already-labeled history from holding the lock
		// back to back.
		pause := s.relabelPause
		if page.updated == 0 {
			pause = min(pause, time.Since(began))
		}
		select {
		case <-ctx.Done():
			return relabeled, ctx.Err()
		case <-time.After(pause):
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
					AND timestamp <= $5::interval + (
						SELECT timestamp
						FROM blobs
						WHERE chain_id = $1 AND from_address = $2 AND timestamp > $3::timestamp
						ORDER BY timestamp
						LIMIT 1
					)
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
	`, s.networkID, sender, after, s.relabelBatchRows, relabelPageSpan); err != nil {
		return relabeledPage{}, fmt.Errorf("failed to find the next relabel page: %w", err)
	}

	page := relabeledPage{through: bounds.Through.Time.UTC(), last: !bounds.Next.Valid}
	if bounds.Through.Valid {
		page.updated, err = s.relabelBlobs(ctx, tx, sender, windows, after, page.through)
		if err != nil {
			return relabeledPage{}, err
		}
		if err := s.relabelRollups(ctx, tx, sender, after, page, bounds.Next); err != nil {
			return relabeledPage{}, err
		}
	}
	if page.last {
		if err := s.relabelUserStats(ctx, tx, sender, windows); err != nil {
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
// however many pages it spans.
//
// A page that changed nothing still checks its buckets, because an earlier
// interrupted walk can have relabeled a bucket's rows without reaching its end,
// but only rewrites those whose label is wrong.
//
// It goes through the per-bucket function rather than one joined UPDATE, which
// Postgres plans as a scan of every rollup the sender has.
func (s *Service) relabelRollups(ctx context.Context, tx *sqlx.Tx, sender string, after time.Time, page relabeledPage, next sql.NullTime) error {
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
		WHERE (
				$5::timestamp IS NULL
				OR bucket.bucket_start < chart_rollup_bucket_start($5::timestamp, bucket.bucket_seconds)
			)
			AND (
				$6::boolean
				OR (
					SELECT r.user_attribution
					FROM blob_chart_rollups r
					WHERE r.chain_id = $1
						AND r.bucket_seconds = bucket.bucket_seconds
						AND r.bucket_start = bucket.bucket_start
						AND r.from_address = $2
				) IS DISTINCT FROM (
					SELECT COALESCE(MAX(BTRIM(b.user_attribution)), '')
					FROM blobs b
					WHERE b.chain_id = $1
						AND b.from_address = $2
						AND b.timestamp >= bucket.bucket_start
						AND b.timestamp < bucket.bucket_start + bucket.bucket_seconds * INTERVAL '1 second'
				)
			)
	`, s.networkID, sender, after, page.through, next, page.updated > 0); err != nil {
		return fmt.Errorf("failed to refresh chart rollups: %w", err)
	}
	return nil
}

// relabelUserStats gives the sender its newest label. It reads the blobs again
// rather than trusting the walk, because a reindex can fill in rows behind it.
// It looks inside each claim's blocks separately, where the newest blob always
// has a label: the blobs after or between claims have none and can be millions.
func (s *Service) relabelUserStats(ctx context.Context, tx *sqlx.Tx, sender string, windows []labelWindow) error {
	fromBlocks := make([]int64, len(windows))
	toBlocks := make([]int64, len(windows))
	for i, window := range windows {
		fromBlocks[i], toBlocks[i] = max(window.fromBlock, 0), window.toBlock
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE blob_user_stats u
		SET user_attribution = newest.label, updated_at = NOW()
		FROM (
			SELECT COALESCE((
				SELECT claimed.label
				FROM unnest($3::bigint[], $4::bigint[]) AS w(from_block, to_block)
				CROSS JOIN LATERAL (
					SELECT BTRIM(b.user_attribution) AS label, b.timestamp
					FROM blobs b
					WHERE b.chain_id = $1
						AND b.from_address = $2
						AND b.timestamp >= (
							SELECT timestamp FROM blobs
							WHERE chain_id = $1 AND block_number >= w.from_block
							ORDER BY block_number
							LIMIT 1
						)
						AND b.timestamp <= (
							SELECT timestamp FROM blobs
							WHERE chain_id = $1 AND block_number >= 0 AND block_number <= w.to_block
							ORDER BY block_number DESC
							LIMIT 1
						)
						AND NULLIF(BTRIM(b.user_attribution), '') IS NOT NULL
					ORDER BY b.timestamp DESC
					LIMIT 1
				) claimed
				ORDER BY claimed.timestamp DESC
				LIMIT 1
			), '') AS label
		) newest
		WHERE u.chain_id = $1 AND u.from_address = $2 AND u.user_attribution <> newest.label
	`, s.networkID, sender, pq.Array(fromBlocks), pq.Array(toBlocks)); err != nil {
		return fmt.Errorf("failed to set the sender's current label: %w", err)
	}
	return nil
}

// relabelMempool gives the addresses' pending blobs the names they have at the
// head of the chain, which is where insertPendingBlobs looks them up.
func (s *Service) relabelMempool(ctx context.Context, addresses []string) (int64, error) {
	defer s.lockWrites()()

	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to begin pending relabel: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// The node's head as last seen, or the indexed one if that is ahead. With
	// neither, nothing is known about the chain and the names stay.
	var head int64
	if err := tx.GetContext(ctx, &head, `
		SELECT GREATEST(
			(SELECT value::bigint FROM indexer_metadata WHERE chain_id = $1 AND key = $2),
			(SELECT MAX(block_number) FROM indexed_blocks WHERE chain_id = $1),
			-1
		)
	`, s.networkID, models.MetadataCurrentChainHead); err != nil {
		return 0, fmt.Errorf("failed to load the chain head: %w", err)
	}
	if head < 0 {
		return 0, nil
	}

	names := make([]string, len(addresses))
	for i, address := range addresses {
		names[i] = s.GetUserAttributionForBlock(address, head)
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE mempool_blobs m
		SET user_attribution = queued.name
		FROM unnest($2::text[], $3::text[]) AS queued(address, name)
		WHERE m.chain_id = $1
			AND LOWER(m.from_address) = queued.address
			AND COALESCE(m.user_attribution, '') <> queued.name
	`, s.networkID, pq.Array(addresses), pq.Array(names))
	if err != nil {
		return 0, fmt.Errorf("failed to relabel pending blobs: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("failed to commit pending relabel: %w", err)
	}
	return rowsAffected(res), nil
}

// dequeueRelabel takes an address whose blobs are all relabeled off the queue.
func (s *Service) dequeueRelabel(ctx context.Context, address string) error {
	if _, err := s.db.ExecContext(ctx, `
		UPDATE indexer_metadata
		SET value = (value::jsonb - $3::text)::text
		WHERE chain_id = $1 AND key = $2
	`, s.networkID, models.MetadataBlobListRelabelPending, address); err != nil {
		return fmt.Errorf("failed to dequeue the address: %w", err)
	}
	return nil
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
