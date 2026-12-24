package db

import (
	"context"
	"fmt"
)

// ArchiveAuditBlob is what the archive audit needs to look one blob up.
type ArchiveAuditBlob struct {
	BlockNumber int64 `db:"block_number"`
	// BlockTime is the block timestamp in unix seconds, from which the slot
	// is derived for rows indexed before the slot was stored.
	BlockTime     int64   `db:"block_time"`
	Slot          *int64  `db:"slot"`
	VersionedHash *string `db:"versioned_hash"`
}

// ArchiveAuditBlobs lists the indexed blobs in a block range in block order.
func (db *DB) ArchiveAuditBlobs(ctx context.Context, networkID int, fromBlock, toBlock int64) ([]ArchiveAuditBlob, error) {
	var blobs []ArchiveAuditBlob
	err := db.SelectContext(ctx, &blobs, `
		SELECT block_number, EXTRACT(EPOCH FROM timestamp)::bigint AS block_time, slot, versioned_hash
		FROM blobs
		WHERE chain_id = $1 AND block_number BETWEEN $2 AND $3
		ORDER BY block_number, blob_index
	`, networkID, fromBlock, toBlock)
	if err != nil {
		return nil, fmt.Errorf("failed to list blobs in blocks %d to %d: %w", fromBlock, toBlock, err)
	}
	return blobs, nil
}

// BlockOfEarliestBlobs returns the block that holds the last of a network's
// count earliest blobs, or zero when it has none.
func (db *DB) BlockOfEarliestBlobs(ctx context.Context, networkID int, count int64) (int64, error) {
	var block int64
	err := db.GetContext(ctx, &block, `
		SELECT COALESCE(MAX(block_number), 0)
		FROM (
			SELECT block_number
			FROM blobs
			WHERE chain_id = $1
			ORDER BY block_number, blob_index
			LIMIT $2
		) earliest
	`, networkID, count)
	if err != nil {
		return 0, fmt.Errorf("failed to locate the earliest %d blobs: %w", count, err)
	}
	return block, nil
}
