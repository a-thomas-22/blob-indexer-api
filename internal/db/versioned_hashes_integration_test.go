//go:build integration

package db

import (
	"context"
	"slices"
	"testing"
	"time"
)

func TestVersionedHashBackfillQueriesAgainstRealPostgres(t *testing.T) {
	sqlxDB := newRecordsTestDB(t)
	database := &DB{DB: sqlxDB}
	ctx := context.Background()
	if _, err := sqlxDB.Exec(`
		INSERT INTO blobs (
			chain_id, block_number, blob_index, tx_hash, from_address, user_attribution,
			blob_size_bytes, base_fee_per_blob_gas, tip_per_blob_gas, total_cost_wei, timestamp, versioned_hash
		) VALUES
			(1, 100, 0, '0xa', '0xop', 'Optimism', 131072, 10, 2, 1000, $1, NULL),
			(1, 100, 1, '0xa', '0xop', 'Optimism', 131072, 10, 2, 1000, $1, NULL),
			(1, 101, 0, '0xb', '0xop', 'Optimism', 131072, 10, 2, 1000, $1, '0xkept'),
			(1, 102, 0, '0xc', '0xop', 'Optimism', 131072, 10, 2, 1000, $1, NULL)
	`, time.Date(2026, 7, 5, 3, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}

	missing := func(want ...int64) {
		t.Helper()
		got, err := database.BlocksMissingVersionedHashes(ctx, recordsTestChainID, 100, 102)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("missing %v, err %v, want %v", got, err, want)
		}
	}
	missing(100, 102)
	for count, want := range map[int64]int64{1: 100, 2: 100, 3: 101, 9: 102} {
		if got, err := database.BlockOfEarliestBlobs(ctx, recordsTestChainID, count); err != nil || got != want {
			t.Fatalf("earliest %d blobs end at %d, err %v, want %d", count, got, err, want)
		}
	}
	if got, err := database.BlockOfEarliestBlobs(ctx, 424242, 1); err != nil || got != 0 {
		t.Fatalf("empty network: %d, %v", got, err)
	}

	// Rebuilding a rollup row would undo this, so it shows whether the
	// triggers did any work.
	if _, err := sqlxDB.Exec("UPDATE blob_chart_rollups SET total_cost_wei = 77 WHERE chain_id = 1"); err != nil {
		t.Fatal(err)
	}
	tampered := func() (tampered, total int) {
		t.Helper()
		if err := sqlxDB.QueryRow(`SELECT COUNT(*) FILTER (WHERE total_cost_wei = 77), COUNT(*)
			FROM blob_chart_rollups WHERE chain_id = 1`).Scan(&tampered, &total); err != nil {
			t.Fatal(err)
		}
		return tampered, total
	}

	updated, err := database.UpdateBlobVersionedHashes(ctx, recordsTestChainID, []BlobVersionedHashUpdate{
		{BlockNumber: 100, BlobIndex: 0, TxHash: "0xa", VersionedHash: "0x01"},
		{BlockNumber: 100, BlobIndex: 1, TxHash: "0xa", VersionedHash: "0x02"},
		{BlockNumber: 101, BlobIndex: 0, TxHash: "0xb", VersionedHash: "0xstale"},
		{BlockNumber: 102, BlobIndex: 0, TxHash: "0xother", VersionedHash: "0xwrong"},
	})
	if err != nil || updated != 2 {
		t.Fatalf("updated %d, err %v, want 2", updated, err)
	}
	if n, err := database.UpdateBlobVersionedHashes(ctx, recordsTestChainID, nil); n != 0 || err != nil {
		t.Fatalf("empty update: %d, %v", n, err)
	}
	var hashes []string
	if err := sqlxDB.Select(&hashes, `SELECT COALESCE(versioned_hash, '') FROM blobs
		WHERE chain_id = 1 ORDER BY block_number, blob_index`); err != nil {
		t.Fatal(err)
	}
	if want := []string{"0x01", "0x02", "0xkept", ""}; !slices.Equal(hashes, want) {
		t.Fatalf("hashes %v, want %v", hashes, want)
	}
	missing(102)

	if kept, total := tampered(); total == 0 || kept != total {
		t.Fatalf("a hash-only update rebuilt %d of %d rollups", total-kept, total)
	}
	if _, err := sqlxDB.Exec("UPDATE blobs SET total_cost_wei = 5 WHERE chain_id = 1 AND block_number = 100"); err != nil {
		t.Fatal(err)
	}
	if kept, _ := tampered(); kept != 0 {
		t.Fatalf("a cost update left %d rollups stale", kept)
	}
}
