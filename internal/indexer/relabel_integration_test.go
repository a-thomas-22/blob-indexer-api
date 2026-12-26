//go:build integration

package indexer

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/a-thomas-22/blob-indexer-api/internal/attribution"
	"github.com/a-thomas-22/blob-indexer-api/internal/db/models"
)

// A block fetched before a claim change and committed after it must carry the
// new name: the relabel may already have passed that block.
func TestIntegrationInsertUsesClaimsPublishedAfterFetch(t *testing.T) {
	idx, database := newIntegrationIndexer(t)
	const sender = "0x1111111111111111111111111111111111111111"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"schema_version":1,"submission_chain":"eip155-%d","addresses":{"%s":[
			{"entity_id":"new","name":"New Name","status":"active","confidence":"confirmed","valid_from_block":0}]}}`,
			integrationChainID, sender)
	}))
	t.Cleanup(server.Close)

	fetched := integrationBlob(700, 0, "0xfetched", sender, true)
	fetched.UserAttribution = "Old Name"

	idx.attribution = attribution.NewService(nil, integrationChainID)
	idx.attribution.ConfigureBlobList(attribution.BlobListConfig{Enabled: true, BaseURL: server.URL, RequestTimeout: 5 * time.Second})
	if err := idx.attribution.RefreshBlobList(context.Background()); err != nil {
		t.Fatalf("RefreshBlobList() error = %v", err)
	}
	if err := idx.insertBlockData([]models.Blob{fetched},
		models.IndexedBlock{ChainID: integrationChainID, BlockNumber: 700, BlockHash: "0xh700", ParentHash: "0xp699"},
		nil, nil, 0); err != nil {
		t.Fatalf("insertBlockData() error = %v", err)
	}

	var label string
	if err := database.Get(&label, "SELECT user_attribution FROM blobs WHERE chain_id = $1 AND block_number = 700", integrationChainID); err != nil {
		t.Fatalf("read label: %v", err)
	}
	if label != "New Name" {
		t.Fatalf("label = %q, want New Name", label)
	}

	pending := integrationBlob(models.PendingBlockNumber, 0, "0xpendingfetch", sender, false)
	pending.UserAttribution = "Old Name"
	if err := idx.insertPendingBlobs([]models.Blob{pending}, 701); err != nil {
		t.Fatalf("insertPendingBlobs() error = %v", err)
	}
	if err := database.Get(&label, "SELECT user_attribution FROM mempool_blobs WHERE chain_id = $1 AND tx_hash = '0xpendingfetch'", integrationChainID); err != nil {
		t.Fatalf("read pending label: %v", err)
	}
	if label != "New Name" {
		t.Fatalf("pending label = %q, want New Name", label)
	}
}
