package db

import (
	"context"
	"fmt"

	"github.com/lib/pq"
)

// BlobVersionedHashUpdate carries one blob's versioned hash for
// UpdateBlobVersionedHashes.
type BlobVersionedHashUpdate struct {
	BlockNumber int64
	// BlobIndex is the blob's position in the block, not in its transaction.
	BlobIndex     int
	TxHash        string
	VersionedHash string
}

// BlocksMissingVersionedHashes lists, in ascending order, the blocks in the
// closed range [fromBlock, toBlock] that hold a blob row without a versioned
// hash.
func (db *DB) BlocksMissingVersionedHashes(ctx context.Context, networkID int, fromBlock, toBlock int64) ([]int64, error) {
	var blocks []int64
	err := db.SelectContext(ctx, &blocks, `
		SELECT DISTINCT block_number
		FROM blobs
		WHERE chain_id = $1 AND block_number BETWEEN $2 AND $3 AND versioned_hash IS NULL
		ORDER BY block_number
	`, networkID, fromBlock, toBlock)
	if err != nil {
		return nil, fmt.Errorf("failed to list blocks missing versioned hashes for network %d [%d, %d]: %w",
			networkID, fromBlock, toBlock, err)
	}
	return blocks, nil
}

// UpdateBlobVersionedHashes fills versioned hashes onto existing blob rows and
// returns how many it wrote. A transaction can carry several blobs, so a row
// is matched by its position in the block as well as its transaction. Rows
// that already have a hash are left alone: whatever indexed them is at least
// as recent as the caller's block fetch.
func (db *DB) UpdateBlobVersionedHashes(ctx context.Context, networkID int, updates []BlobVersionedHashUpdate) (int64, error) {
	if len(updates) == 0 {
		return 0, nil
	}
	blocks := make([]int64, 0, len(updates))
	indexes := make([]int64, 0, len(updates))
	txHashes := make([]string, 0, len(updates))
	hashes := make([]string, 0, len(updates))
	for _, update := range updates {
		blocks = append(blocks, update.BlockNumber)
		indexes = append(indexes, int64(update.BlobIndex))
		txHashes = append(txHashes, update.TxHash)
		hashes = append(hashes, update.VersionedHash)
	}

	result, err := db.ExecContext(ctx, `
		UPDATE blobs b
		SET versioned_hash = u.versioned_hash
		FROM unnest($2::bigint[], $3::int[], $4::text[], $5::text[])
			AS u(block_number, blob_index, tx_hash, versioned_hash)
		WHERE b.chain_id = $1
			AND b.block_number = u.block_number
			AND b.blob_index = u.blob_index
			AND b.tx_hash = u.tx_hash
			AND b.versioned_hash IS NULL
	`, networkID, pq.Array(blocks), pq.Array(indexes), pq.Array(txHashes), pq.Array(hashes))
	if err != nil {
		return 0, fmt.Errorf("failed to update versioned hashes for network %d (%d blobs): %w", networkID, len(updates), err)
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to read versioned hash update count for network %d: %w", networkID, err)
	}
	return updated, nil
}
