//go:build integration

package attribution

// Relabeling against a real Postgres (TEST_DB_URL): the triggers it fires and
// the way an interrupted walk resumes are invisible to the sqlmock tests.

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"

	"github.com/a-thomas-22/blob-indexer-api/internal/db"
	"github.com/a-thomas-22/blob-indexer-api/internal/testdb"
)

// relabelSenderAddress is checksummed, as the indexer stores senders.
const relabelSenderAddress = "0x6887246668a3b87F54DeB3b94Ba47a6f63F32985"

func relabelTestDB(t *testing.T) *sqlx.DB {
	t.Helper()
	url := testdb.URL(t, "attribution")
	conn, err := sqlx.Connect("postgres", url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	mustExec(t, conn, "DROP SCHEMA IF EXISTS public CASCADE")
	mustExec(t, conn, "CREATE SCHEMA public")
	if err := db.RunMigrations(url); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	mustExec(t, conn, `INSERT INTO networks (chain_id, name, start_block) VALUES (1, 'mainnet', '0') ON CONFLICT DO NOTHING`)
	return conn
}

func mustExec(t *testing.T, conn *sqlx.DB, query string, args ...any) {
	t.Helper()
	if _, err := conn.Exec(query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// seedSenderBlocks inserts blobsPerBlock blobs in each block, one block an
// hour, so pages cross block and rollup bucket boundaries.
func seedSenderBlocks(t *testing.T, conn *sqlx.DB, sender, label string, first, last, blobsPerBlock int) {
	t.Helper()
	mustExec(t, conn, `
		INSERT INTO blobs (
			chain_id, block_number, blob_index, tx_hash, from_address, user_attribution,
			blob_size_bytes, base_fee_per_blob_gas, tip_per_blob_gas, total_cost_wei, blob_gas_used, timestamp
		)
		SELECT 1, n, i, '0x' || n, $1, $2, 131072, 10, 2, 100, 131072, TIMESTAMP '2026-01-01' + n * INTERVAL '1 hour'
		FROM generate_series($3::int, $4::int) n, generate_series(0, $5::int - 1) i
	`, sender, label, first, last, blobsPerBlock)
}

func seedPendingBlob(t *testing.T, conn *sqlx.DB) {
	t.Helper()
	mustExec(t, conn, `
		INSERT INTO mempool_blobs (chain_id, tx_hash, blob_index, from_address, user_attribution,
			blob_size_bytes, base_fee_per_blob_gas, tip_per_blob_gas, total_cost_wei, timestamp)
		VALUES (1, '0xpending', 0, $1, '', 131072, 10, 2, 100, NOW())
	`, relabelSenderAddress)
}

func relabelTestService(conn *sqlx.DB, batchRows int) *Service {
	svc := NewService(&db.DB{DB: conn}, 1)
	svc.relabelBatchRows, svc.relabelPause = batchRows, 0
	return svc
}

func applyClaims(ctx context.Context, svc *Service, claims []Claim) error {
	stats, err := svc.syncBlobListClaims(ctx, claims)
	if err != nil {
		return err
	}
	svc.publishClaims(claims, stats.CurrentBlock)
	return svc.relabelPending(ctx)
}

func relabelClaim(name string, from int64, to *int64) Claim {
	return Claim{
		ChainID: 1, Source: blobListSource, Address: strings.ToLower(relabelSenderAddress),
		EntityID: strings.ToLower(name), Name: name, Category: "rollup",
		Status: claimStatusActive, Confidence: claimConfidenceConfirmed,
		ValidFromBlock: from, ValidToBlock: to,
	}
}

// assertLabels checks every blob against the label live indexing would give
// it, and that both aggregates equal a recompute from the blobs.
func assertLabels(t *testing.T, conn *sqlx.DB, svc *Service, wantSenderLabel string) {
	t.Helper()
	var rows []struct {
		Block int64  `db:"block_number"`
		From  string `db:"from_address"`
		Label string `db:"label"`
	}
	if err := conn.Select(&rows, `SELECT block_number, from_address, COALESCE(user_attribution, '') AS label FROM blobs`); err != nil {
		t.Fatalf("read blobs: %v", err)
	}
	for _, row := range rows {
		if want := svc.GetUserAttributionForBlock(row.From, row.Block); row.Label != want {
			t.Fatalf("block %d: label %q, want %q", row.Block, row.Label, want)
		}
	}

	var stats struct {
		Label string `db:"user_attribution"`
		Count int    `db:"blob_count"`
		Cost  int    `db:"total_cost_wei"`
	}
	if err := conn.Get(&stats, `
		SELECT user_attribution, blob_count, total_cost_wei::int FROM blob_user_stats WHERE from_address = $1
	`, relabelSenderAddress); err != nil {
		t.Fatalf("read stats: %v", err)
	}
	if stats.Label != wantSenderLabel || stats.Count != len(rows) || stats.Cost != 100*len(rows) {
		t.Fatalf("sender stats = %+v, want label %q over %d blobs", stats, wantSenderLabel, len(rows))
	}

	const rollups = `
		SELECT string_agg(concat_ws('|', bucket_seconds, bucket_start, from_address, user_attribution,
			blob_count, blob_bytes, blob_gas_used, total_cost_wei, sum_size_base_fee), E'\n'
			ORDER BY bucket_seconds, bucket_start, from_address)
		FROM blob_chart_rollups`
	var maintained, recomputed string
	if err := conn.Get(&maintained, rollups); err != nil {
		t.Fatalf("read rollups: %v", err)
	}
	mustExec(t, conn, `
		SELECT blob_chart_rollups_refresh(chain_id, bucket_seconds, bucket_start, from_address) FROM blob_chart_rollups
	`)
	if err := conn.Get(&recomputed, rollups); err != nil {
		t.Fatalf("read recomputed rollups: %v", err)
	}
	if maintained != recomputed {
		t.Fatalf("rollups drifted from the blobs:\n%s\nwant:\n%s", maintained, recomputed)
	}
}

func pendingRelabels(t *testing.T, conn *sqlx.DB) []string {
	t.Helper()
	pending, err := loadPendingRelabels(context.Background(), conn, 1)
	if err != nil {
		t.Fatalf("load pending: %v", err)
	}
	return pending
}

func TestRelabel_LabelsEveryBlobAndAggregate(t *testing.T) {
	conn := relabelTestDB(t)
	ctx := context.Background()
	seedSenderBlocks(t, conn, relabelSenderAddress, "", 1, 60, 5)
	seedPendingBlob(t, conn)
	mustExec(t, conn, "INSERT INTO indexed_blocks (chain_id, block_number, block_hash, parent_hash) VALUES (1, 60, '0xh', '0xp')")
	// Seven rows a page against five a block: pages end mid-block.
	svc := relabelTestService(conn, 7)

	end := int64(30)
	if err := applyClaims(ctx, svc, []Claim{relabelClaim("Old Rollup", 10, &end), relabelClaim("New Rollup", 31, nil)}); err != nil {
		t.Fatalf("label: %v", err)
	}
	assertLabels(t, conn, svc, "New Rollup")
	var pendingLabel string
	if err := conn.Get(&pendingLabel, "SELECT user_attribution FROM mempool_blobs"); err != nil || pendingLabel != "New Rollup" {
		t.Fatalf("pending blob label = %q (err %v), want New Rollup", pendingLabel, err)
	}

	// Renaming only the historical window rewrites older rows last seen under
	// the current name; the sender keeps its current name.
	if err := applyClaims(ctx, svc, []Claim{relabelClaim("Older Rollup", 10, &end), relabelClaim("New Rollup", 31, nil)}); err != nil {
		t.Fatalf("rename history: %v", err)
	}
	assertLabels(t, conn, svc, "New Rollup")

	if err := applyClaims(ctx, svc, nil); err != nil {
		t.Fatalf("drop: %v", err)
	}
	assertLabels(t, conn, svc, "")
	if pending := pendingRelabels(t, conn); len(pending) != 0 {
		t.Fatalf("expected an empty queue, got %v", pending)
	}
}

// TestRelabel_ResumesAfterInterruption stops a relabel partway and restores
// the original artifact, so nothing but the queue records the work left.
func TestRelabel_ResumesAfterInterruption(t *testing.T) {
	conn := relabelTestDB(t)
	seedSenderBlocks(t, conn, relabelSenderAddress, "", 1, 40, 2)

	interrupted := relabelTestService(conn, 10)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	locks := 0 // publish the claims, pending blobs, then one a page
	interrupted.UseWriteLock(func() func() {
		locks++
		if locks == 5 {
			cancel()
		}
		return func() {}
	})
	if err := applyClaims(ctx, interrupted, []Claim{relabelClaim("Rollup", 0, nil)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted relabel error = %v, want context.Canceled", err)
	}
	var labeled int
	if err := conn.Get(&labeled, "SELECT COUNT(*) FROM blobs WHERE user_attribution = 'Rollup'"); err != nil {
		t.Fatalf("count: %v", err)
	}
	if labeled != 20 {
		t.Fatalf("expected the two committed pages to survive, got %d labeled rows", labeled)
	}

	// Same claims: the diff is empty and only the queue knows.
	restarted := relabelTestService(conn, 10)
	if err := applyClaims(context.Background(), restarted, []Claim{relabelClaim("Rollup", 0, nil)}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	assertLabels(t, conn, restarted, "Rollup")
	if pending := pendingRelabels(t, conn); len(pending) != 0 {
		t.Fatalf("expected an empty queue, got %v", pending)
	}
}

// TestRelabel_RunsBesideLiveInserts is the production failure: block inserts
// and last_seen updates must keep committing while a relabel is under way.
func TestRelabel_RunsBesideLiveInserts(t *testing.T) {
	conn := relabelTestDB(t)
	ctx := context.Background()
	seedSenderBlocks(t, conn, relabelSenderAddress, "", 1, 200, 5)
	svc := relabelTestService(conn, 10)
	var writes sync.Mutex
	lock := func() func() { writes.Lock(); return writes.Unlock }
	svc.UseWriteLock(lock)

	done := make(chan error, 1)
	go func() { done <- applyClaims(ctx, svc, []Claim{relabelClaim("Rollup", 0, nil)}) }()
	during := 0
	for block := 201; ; block++ {
		unlock := lock()
		seedSenderBlocks(t, conn, relabelSenderAddress, svc.GetUserAttributionForBlock(relabelSenderAddress, int64(block)), block, block, 3)
		unlock()
		if err := svc.BatchUpdateUserLastSeen(ctx, []string{relabelSenderAddress}); err != nil {
			t.Fatalf("last_seen update: %v", err)
		}
		var relabeled int
		if err := conn.Get(&relabeled, "SELECT COUNT(*) FROM blobs WHERE block_number <= 200 AND user_attribution <> ''"); err != nil {
			t.Fatalf("count: %v", err)
		}
		if relabeled > 0 && relabeled < 1000 {
			during++
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("relabel: %v", err)
			}
			if during == 0 {
				t.Fatal("no block committed during the relabel")
			}
			assertLabels(t, conn, svc, "Rollup")
			return
		default:
		}
	}
}

// TestRelabel_KeepsCurrentNameWhileHistoryChanges stops a rename of an old
// window partway: the sender must not take the old window's name meanwhile.
func TestRelabel_KeepsCurrentNameWhileHistoryChanges(t *testing.T) {
	conn := relabelTestDB(t)
	seedSenderBlocks(t, conn, relabelSenderAddress, "", 1, 60, 2)
	end := int64(30)
	svc := relabelTestService(conn, 10)
	if err := applyClaims(context.Background(), svc, []Claim{relabelClaim("Old", 0, &end), relabelClaim("New", 31, nil)}); err != nil {
		t.Fatalf("label: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	locks := 0
	svc.UseWriteLock(func() func() {
		locks++
		if locks == 4 {
			cancel()
		}
		return func() {}
	})
	renamed := []Claim{relabelClaim("Older", 0, &end), relabelClaim("New", 31, nil)}
	if err := applyClaims(ctx, svc, renamed); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted rename error = %v, want context.Canceled", err)
	}
	var label string
	if err := conn.Get(&label, "SELECT user_attribution FROM blob_user_stats"); err != nil || label != "New" {
		t.Fatalf("sender label mid-walk = %q (err %v), want New", label, err)
	}

	resumed := relabelTestService(conn, 10)
	if err := applyClaims(context.Background(), resumed, renamed); err != nil {
		t.Fatalf("resume: %v", err)
	}
	assertLabels(t, conn, resumed, "New")
}

// TestRelabel_FinishesRollupsAnEarlierWalkLeft interrupts one relabel inside a
// day and then changes the claims so that no blob is wrong any more, only the
// day's rollup label.
func TestRelabel_FinishesRollupsAnEarlierWalkLeft(t *testing.T) {
	conn := relabelTestDB(t)
	seedSenderBlocks(t, conn, relabelSenderAddress, "", 1, 20, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc := relabelTestService(conn, 5)
	locks := 0
	svc.UseWriteLock(func() func() {
		locks++
		if locks == 4 {
			cancel()
		}
		return func() {}
	})
	if err := applyClaims(ctx, svc, []Claim{relabelClaim("Rollup", 0, nil)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted relabel error = %v, want context.Canceled", err)
	}
	labelCounts := func(table string) (labeled int) {
		t.Helper()
		if err := conn.Get(&labeled, "SELECT COUNT(*) FROM "+table+" WHERE user_attribution = 'Rollup'"); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		return labeled
	}
	const dayRollups = "(SELECT * FROM blob_chart_rollups WHERE bucket_seconds = 86400) days"
	if blobs, days := labelCounts("blobs"), labelCounts(dayRollups); blobs != 5 || days != 0 {
		t.Fatalf("after the interruption: %d blobs and %d days labeled, want 5 and 0", blobs, days)
	}

	var before, after int64
	const blobWrites = "SELECT COALESCE(SUM(xmin::text::bigint), 0) FROM blobs"
	if err := conn.Get(&before, blobWrites); err != nil {
		t.Fatalf("read row versions: %v", err)
	}
	end := int64(5)
	resumed := relabelTestService(conn, 5)
	if err := applyClaims(context.Background(), resumed, []Claim{relabelClaim("Rollup", 0, &end)}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if err := conn.Get(&after, blobWrites); err != nil {
		t.Fatalf("read row versions: %v", err)
	}
	if before != after {
		t.Fatal("the resumed walk rewrote blobs; it was meant to find only rollups wrong")
	}
	assertLabels(t, conn, resumed, "Rollup")
}

// TestRelabel_CoversFineRollups uses blobs from the last hours, which also
// have one-minute buckets.
func TestRelabel_CoversFineRollups(t *testing.T) {
	conn := relabelTestDB(t)
	seedSenderBlocks(t, conn, relabelSenderAddress, "", 1, 30, 3)
	mustExec(t, conn, "UPDATE blobs SET timestamp = (NOW() AT TIME ZONE 'UTC') - (31 - block_number) * INTERVAL '20 seconds'")
	svc := relabelTestService(conn, 7)
	end := int64(12)
	for _, step := range []struct {
		claims []Claim
		label  string
	}{
		{[]Claim{relabelClaim("Old", 0, &end), relabelClaim("New", 13, nil)}, "New"},
		{[]Claim{relabelClaim("Old", 0, &end)}, "Old"},
		{nil, ""},
	} {
		if err := applyClaims(context.Background(), svc, step.claims); err != nil {
			t.Fatalf("relabel to %q: %v", step.label, err)
		}
		assertLabels(t, conn, svc, step.label)
	}
	var fine int
	if err := conn.Get(&fine, "SELECT COUNT(*) FROM blob_chart_rollups WHERE bucket_seconds = 60"); err != nil || fine == 0 {
		t.Fatalf("expected one-minute buckets, got %d (err %v)", fine, err)
	}
}

// TestRelabel_SeesRowsFilledInBehindTheWalk adds labeled history between two
// pages, as a reindex does; the sender's label must not come from the walk.
func TestRelabel_SeesRowsFilledInBehindTheWalk(t *testing.T) {
	conn := relabelTestDB(t)
	seedSenderBlocks(t, conn, relabelSenderAddress, "stale", 21, 60, 1)
	svc := relabelTestService(conn, 10)
	locks := 0
	svc.UseWriteLock(func() func() {
		locks++
		if locks == 5 {
			seedSenderBlocks(t, conn, relabelSenderAddress, "Rollup", 1, 20, 1)
		}
		return func() {}
	})
	end := int64(20)
	if err := applyClaims(context.Background(), svc, []Claim{relabelClaim("Rollup", 0, &end)}); err != nil {
		t.Fatalf("relabel: %v", err)
	}
	assertLabels(t, conn, svc, "Rollup")
}

// TestPublishClaims_WaitsForBlocksLabeledFromOldClaims commits a sender's
// first block, labeled from the old claims, while new claims are published.
// The relabel finds senders in blob_user_stats, so it must not look before
// that block has committed.
func TestPublishClaims_WaitsForBlocksLabeledFromOldClaims(t *testing.T) {
	conn := relabelTestDB(t)
	svc := relabelTestService(conn, 10)
	var writes sync.Mutex
	lock := func() func() { writes.Lock(); return writes.Unlock }
	svc.UseWriteLock(lock)
	claims := []Claim{relabelClaim("Rollup", 0, nil)}
	stats, err := svc.syncBlobListClaims(context.Background(), claims)
	if err != nil {
		t.Fatalf("sync: %v", err)
	}

	unlock := lock()
	oldLabel := svc.GetUserAttributionForBlock(relabelSenderAddress, 1)
	done := make(chan error, 1)
	go func() {
		svc.publishClaims(claims, stats.CurrentBlock)
		done <- svc.relabelPending(context.Background())
	}()
	time.Sleep(100 * time.Millisecond)
	seedSenderBlocks(t, conn, relabelSenderAddress, oldLabel, 1, 1, 1)
	unlock()
	if err := <-done; err != nil {
		t.Fatalf("relabel: %v", err)
	}
	assertLabels(t, conn, svc, "Rollup")
}

// TestRelabel_LabelsPendingBlobsFirst stops the relabel before its first page.
func TestRelabel_LabelsPendingBlobsFirst(t *testing.T) {
	conn := relabelTestDB(t)
	seedSenderBlocks(t, conn, relabelSenderAddress, "", 1, 20, 1)
	seedPendingBlob(t, conn)
	// The node is past the claim's start, the indexer is not there yet.
	mustExec(t, conn, "INSERT INTO indexed_blocks (chain_id, block_number, block_hash, parent_hash) VALUES (1, 20, '0xh', '0xp')")
	mustExec(t, conn, "INSERT INTO indexer_metadata (chain_id, key, value) VALUES (1, 'current_chain_head', '40')")
	svc := relabelTestService(conn, 5)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	locks := 0
	svc.UseWriteLock(func() func() {
		locks++
		if locks == 3 {
			cancel()
		}
		return func() {}
	})
	if err := applyClaims(ctx, svc, []Claim{relabelClaim("Rollup", 30, nil)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted relabel error = %v, want context.Canceled", err)
	}
	assertPendingLabel := func(want string) {
		t.Helper()
		var label string
		if err := conn.Get(&label, "SELECT user_attribution FROM mempool_blobs"); err != nil || label != want {
			t.Fatalf("pending blob label = %q (err %v), want %q", label, err, want)
		}
	}
	assertPendingLabel("Rollup")

	// A head saved before a long stop is behind the blocks indexed since.
	mustExec(t, conn, "UPDATE indexer_metadata SET value = '10' WHERE key = 'current_chain_head'")
	mustExec(t, conn, "INSERT INTO indexed_blocks (chain_id, block_number, block_hash, parent_hash) VALUES (1, 50, '0xh50', '0xp50')")
	resumed := relabelTestService(conn, 5)
	if err := applyClaims(context.Background(), resumed, []Claim{relabelClaim("Renamed", 45, nil)}); err != nil {
		t.Fatalf("relabel: %v", err)
	}
	assertPendingLabel("Renamed")
}

// TestRelabel_LeavesCorrectRollupsAlone walks a sender that is already right.
func TestRelabel_LeavesCorrectRollupsAlone(t *testing.T) {
	conn := relabelTestDB(t)
	seedSenderBlocks(t, conn, relabelSenderAddress, "", 1, 60, 2)
	svc := relabelTestService(conn, 10)
	if err := applyClaims(context.Background(), svc, []Claim{relabelClaim("Rollup", 0, nil)}); err != nil {
		t.Fatalf("relabel: %v", err)
	}
	const versions = "SELECT STRING_AGG(xmin::text, ',' ORDER BY bucket_seconds, bucket_start) FROM blob_chart_rollups"
	var before, after string
	if err := conn.Get(&before, versions); err != nil {
		t.Fatalf("read row versions: %v", err)
	}
	if _, err := svc.relabelSender(context.Background(), relabelSenderAddress, labelWindows([]Claim{relabelClaim("Rollup", 0, nil)})); err != nil {
		t.Fatalf("second walk: %v", err)
	}
	if err := conn.Get(&after, versions); err != nil {
		t.Fatalf("read row versions: %v", err)
	}
	if before != after {
		t.Fatal("a walk with nothing to change rewrote chart rollups")
	}
}

// TestRelabel_ExpiredAndFutureClaims covers senders whose newest blobs, or all
// of them, lie outside their claims.
func TestRelabel_ExpiredAndFutureClaims(t *testing.T) {
	conn := relabelTestDB(t)
	seedSenderBlocks(t, conn, relabelSenderAddress, "", 1, 60, 2)
	svc := relabelTestService(conn, 10)
	first, second := int64(10), int64(30)
	// Ranks below the older claim, so the newest claim is not the first window.
	weaker := relabelClaim("Later", 20, &second)
	weaker.Confidence = ""
	for _, step := range []struct {
		name   string
		claims []Claim
		label  string
	}{
		{"expired", []Claim{relabelClaim("Old", 5, &first)}, "Old"},
		{"two expired", []Claim{relabelClaim("Old", 5, &first), relabelClaim("Later", 20, &second)}, "Later"},
		{"weaker claim is newest", []Claim{relabelClaim("Old", 5, &first), weaker}, "Later"},
		{"gap before a claim that has not started", []Claim{relabelClaim("Old", 5, &first), relabelClaim("Future", 500, nil)}, "Old"},
		{"not started", []Claim{relabelClaim("Future", 500, nil)}, ""},
		{"ended before the first blob", []Claim{relabelClaim("Past", 0, new(int64))}, ""},
	} {
		if err := applyClaims(context.Background(), svc, step.claims); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		assertLabels(t, conn, svc, step.label)
	}
}

// TestRelabel_LimitsHowMuchTimeAPageCovers walks a sender with a blob a day.
func TestRelabel_LimitsHowMuchTimeAPageCovers(t *testing.T) {
	conn := relabelTestDB(t)
	seedSenderBlocks(t, conn, relabelSenderAddress, "", 1, 60, 1)
	mustExec(t, conn, "UPDATE blobs SET timestamp = TIMESTAMP '2025-01-01' + block_number * INTERVAL '1 day'")
	svc := relabelTestService(conn, 250)
	pages := -2 // publishing the claims and the pending blobs
	svc.UseWriteLock(func() func() { pages++; return func() {} })
	if err := applyClaims(context.Background(), svc, []Claim{relabelClaim("Rollup", 0, nil)}); err != nil {
		t.Fatalf("relabel: %v", err)
	}
	if pages != 8 {
		t.Fatalf("walked 60 days in %d pages, want 8 of up to 8 days", pages)
	}
	assertLabels(t, conn, svc, "Rollup")
}

// TestRelabelingSwitch pins migration 000023: the aggregates are left alone
// only inside a transaction that asks for it.
func TestRelabelingSwitch(t *testing.T) {
	conn := relabelTestDB(t)
	conn.SetMaxOpenConns(1)
	seedSenderBlocks(t, conn, relabelSenderAddress, "Rollup", 1, 3, 1)
	labels := func() (labels string) {
		t.Helper()
		if err := conn.Get(&labels, `
			SELECT string_agg(DISTINCT user_attribution, ',') FROM (
				SELECT user_attribution FROM blob_user_stats
				UNION ALL SELECT user_attribution FROM blob_chart_rollups
			) aggregates
		`); err != nil {
			t.Fatalf("read labels: %v", err)
		}
		return labels
	}

	tx := conn.MustBegin()
	tx.MustExec("SET LOCAL blob_indexer.relabeling = 'on'")
	tx.MustExec("UPDATE blobs SET user_attribution = ''")
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if got := labels(); got != "Rollup" {
		t.Fatalf("aggregate labels changed to %q under the switch", got)
	}

	mustExec(t, conn, "UPDATE blobs SET user_attribution = 'Rollup'")
	mustExec(t, conn, "UPDATE blobs SET user_attribution = ''")
	if got := labels(); got != "" {
		t.Fatalf("aggregates not maintained after the switch: %q", got)
	}
}
