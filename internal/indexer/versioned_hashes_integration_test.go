//go:build integration

package indexer

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"

	"github.com/a-thomas-22/blob-indexer-api/internal/db/models"
)

// The backfill and then the audit over a database left by an old release: two
// blocks without hashes that the audit has already passed.
func TestIntegrationVersionedHashBackfillThenAudit(t *testing.T) {
	idx, database := newIntegrationIndexer(t)
	ctx := context.Background()
	hashes := []common.Hash{common.HexToHash(auditHash(1)), common.HexToHash(auditHash(2))}
	tx := newMultiBlobTx(t, int64(integrationChainID), 1, hashes...)
	ethClient, rpcSvc := newMockEthClient(t, 300)
	rpcSvc.blockTxs = []*types.Transaction{tx}
	idx.ethClient = ethClient

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	idx.network.BeaconGenesisTime = uint64(start.Unix())
	for _, block := range []int64{100, 101, 300} {
		blobs := []models.Blob{
			integrationBlob(block, 0, tx.Hash().Hex(), "0xsender", true),
			integrationBlob(block, 1, tx.Hash().Hex(), "0xsender", true),
		}
		at := start.Add(time.Duration(block) * 12 * time.Second)
		for n := range blobs {
			blobs[n].Timestamp = at
			blobs[n].VersionedHash = nil
			if block == 300 {
				hash := hashes[n].Hex()
				blobs[n].VersionedHash = &hash
			}
		}
		indexed := models.IndexedBlock{ChainID: integrationChainID, BlockNumber: block, BlockHash: auditHash(int(block)), ParentHash: "0xp"}
		if err := idx.insertBlockData(blobs, indexed, integrationBlockMetrics(block, at), nil, 0); err != nil {
			t.Fatal(err)
		}
	}
	before, _ := json.Marshal(models.ArchiveAuditState{NextBlock: 236, CheckedBlobs: 10, UnverifiableBlobs: 4})
	if err := database.SetNetworkMetadata(ctx, integrationChainID, models.MetadataArchiveAudit, string(before)); err != nil {
		t.Fatal(err)
	}

	idx.versionedHashBackfill = versionedHashBackfillSettings{enabled: true, windowBlocks: 50, updateBatch: 1, fetchWorkers: 2}
	idx.runVersionedHashBackfill()

	var stored []string
	if err := database.SelectContext(ctx, &stored, `SELECT COALESCE(versioned_hash, '') FROM blobs
		WHERE chain_id = $1 AND block_number < 300 ORDER BY block_number, blob_index`, integrationChainID); err != nil {
		t.Fatal(err)
	}
	if want := []string{auditHash(1), auditHash(2), auditHash(1), auditHash(2)}; !slices.Equal(stored, want) {
		t.Fatalf("stored %v, want %v", stored, want)
	}
	if through, err := idx.versionedHashBackfillCheckpoint(); err != nil || through != 300 {
		t.Fatalf("checkpoint %d, err %v", through, err)
	}

	audited, _, archive := newArchiveAuditTestIndexer(t, 1)
	idx.archiveAudit = audited.archiveAudit
	archive.syncedTo = 1000
	if _, err := idx.archiveAuditStep(); err != nil {
		t.Fatal(err)
	}
	state, err := idx.archiveAuditState(0)
	if err != nil {
		t.Fatal(err)
	}
	if state.NextBlock != 236 || state.CheckedBlobs != 14 || state.UnverifiableBlobs != 0 ||
		state.RevisitedThrough != 101 || len(state.Missing) != 2 || state.Missing[1].Slot != 101 {
		t.Fatalf("state %+v", state)
	}
}
