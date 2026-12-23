//go:build integration

package indexer

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/a-thomas-22/blob-indexer-api/internal/db/models"
)

// The audit's blob listing and saved progress against a real Postgres.
func TestIntegrationArchiveAudit(t *testing.T) {
	idx, database := newIntegrationIndexer(t)
	ctx := context.Background()
	audited, _, archive := newArchiveAuditTestIndexer(t, 1)
	idx.archiveAudit = audited.archiveAudit
	idx.archiveAudit.windowBlocks = 1000
	archive.syncedTo = 1 << 30

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for n := 1; n <= 2; n++ {
		block := int64(99 + n)
		seedBuilderlessBlock(t, idx, block, start.Add(time.Duration(n)*12*time.Second), auditHash(n), auditHash(n))
		if _, err := database.ExecContext(ctx,
			"UPDATE blobs SET versioned_hash = $1, slot = NULL WHERE chain_id = $2 AND block_number = $3",
			auditHash(n), integrationChainID, block); err != nil {
			t.Fatal(err)
		}
	}
	idx.network.BeaconGenesisTime = uint64(start.Unix())
	seedBuilderlessBlock(t, idx, 300, start.Add(time.Hour), auditHash(3), auditHash(3))

	if _, err := idx.archiveAuditStep(); err != nil {
		t.Fatal(err)
	}
	value, err := database.GetNetworkMetadata(ctx, integrationChainID, models.MetadataArchiveAudit)
	if err != nil {
		t.Fatal(err)
	}
	var state models.ArchiveAuditState
	if err := json.Unmarshal([]byte(value), &state); err != nil {
		t.Fatal(err)
	}
	if state.CheckedBlobs != 2 || state.NextBlock != 237 || len(state.Missing) != 1 ||
		state.Missing[0].VersionedHash != auditHash(2) || state.Missing[0].Slot != 2 {
		t.Fatalf("state %+v", state)
	}
}
