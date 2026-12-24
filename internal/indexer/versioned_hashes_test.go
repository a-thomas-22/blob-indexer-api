package indexer

import (
	"errors"
	"math/big"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/holiman/uint256"
	"github.com/lib/pq"

	"github.com/a-thomas-22/blob-indexer-api/internal/config"
	"github.com/a-thomas-22/blob-indexer-api/internal/db"
	"github.com/a-thomas-22/blob-indexer-api/internal/db/models"
)

// newVersionedHashTestIndexer walks two-block windows, one block per update,
// without waiting.
func newVersionedHashTestIndexer(t *testing.T) (*Indexer, sqlmock.Sqlmock, *testEthRPC) {
	t.Helper()
	idx := newTestIndexer()
	idxDB, mock := newMockIndexerDB(t)
	idx.db = idxDB
	ethClient, rpcSvc := newMockEthClient(t, 4)
	idx.ethClient = ethClient
	idx.versionedHashBackfill = versionedHashBackfillSettings{
		enabled: true, windowBlocks: 2, updateBatch: 1, fetchWorkers: 2,
	}
	return idx, mock, rpcSvc
}

func newMultiBlobTx(t *testing.T, chainID int64, nonce uint64, hashes ...common.Hash) *types.Transaction {
	t.Helper()
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	return types.MustSignNewTx(key, types.LatestSignerForChainID(big.NewInt(chainID)), &types.BlobTx{
		ChainID: uint256.NewInt(uint64(chainID)), Nonce: nonce, Gas: 21_000,
		GasTipCap: uint256.NewInt(1), GasFeeCap: uint256.NewInt(2), BlobFeeCap: uint256.NewInt(3),
		BlobHashes: hashes,
	})
}

func expectHashlessBlocks(mock sqlmock.Sqlmock, from, to int64, blocks ...int64) {
	rows := sqlmock.NewRows([]string{"block_number"})
	for _, block := range blocks {
		rows.AddRow(block)
	}
	mock.ExpectQuery("SELECT DISTINCT block_number.*versioned_hash IS NULL").
		WithArgs(testIndexerChainID, from, to).WillReturnRows(rows)
}

func expectHashCheckpointRead(mock sqlmock.Sqlmock, value string) {
	rows := sqlmock.NewRows([]string{"value"})
	if value != "" {
		rows.AddRow(value)
	}
	mock.ExpectQuery("SELECT value FROM indexer_metadata").
		WithArgs(testIndexerChainID, models.MetadataVersionedHashBackfillBlock).WillReturnRows(rows)
}

func expectHashCheckpointWrite(mock sqlmock.Sqlmock, block string) *sqlmock.ExpectedExec {
	return mock.ExpectExec("INSERT INTO indexer_metadata").
		WithArgs(testIndexerChainID, models.MetadataVersionedHashBackfillBlock, block).
		WillReturnResult(sqlmock.NewResult(0, 1))
}

func runVersionedHashBackfillAndVerify(t *testing.T, idx *Indexer, mock sqlmock.Sqlmock) {
	t.Helper()
	idx.runVersionedHashBackfill()
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestVersionedHashBackfillFillsAndCheckpoints(t *testing.T) {
	idx, mock, rpcSvc := newVersionedHashTestIndexer(t)
	tx := newMultiBlobTx(t, int64(testIndexerChainID), 1, common.Hash{1, 1}, common.Hash{1, 2})
	rpcSvc.blockTxs = []*types.Transaction{tx}

	expectBounds(mock, 1, 4)
	expectHashCheckpointRead(mock, "")
	expectHashlessBlocks(mock, 1, 2, 2)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE blobs b")).WithArgs(testIndexerChainID,
		pq.Array([]int64{2, 2}), pq.Array([]int64{0, 1}),
		pq.Array([]string{tx.Hash().Hex(), tx.Hash().Hex()}),
		pq.Array([]string{common.Hash{1, 1}.Hex(), common.Hash{1, 2}.Hex()})).
		WillReturnResult(sqlmock.NewResult(0, 2))
	expectHashlessBlocks(mock, 1, 2)
	// A failed checkpoint write does not stop the walk.
	expectHashCheckpointWrite(mock, "2").WillReturnError(errors.New("down"))
	expectHashlessBlocks(mock, 3, 4)
	expectHashCheckpointWrite(mock, "4")
	runVersionedHashBackfillAndVerify(t, idx, mock)

	if rpcSvc.fetched[2] != 1 || len(rpcSvc.fetched) != 1 {
		t.Fatalf("fetched %v, want only block 2", rpcSvc.fetched)
	}
}

func TestVersionedHashBackfillHoldsCheckpointAtAnUnfilledBlock(t *testing.T) {
	idx, mock, rpcSvc := newVersionedHashTestIndexer(t)
	rpcSvc.blockTxs = []*types.Transaction{newSignedBlobTx(t, int64(testIndexerChainID), 7)}
	rpcSvc.failBlocks = map[uint64]int{1: 1, 2: versionedHashBackfillAttempts}

	expectBounds(mock, 1, 4)
	expectHashCheckpointRead(mock, "")
	expectHashlessBlocks(mock, 1, 2, 1, 2)
	mock.ExpectExec(regexp.QuoteMeta("UPDATE blobs b")).WillReturnResult(sqlmock.NewResult(0, 1))
	expectHashlessBlocks(mock, 1, 2, 2)
	// The walk goes on, but block 2 keeps the checkpoint where it was.
	expectHashlessBlocks(mock, 3, 4)
	runVersionedHashBackfillAndVerify(t, idx, mock)

	if rpcSvc.fetched[1] != 2 || rpcSvc.fetched[2] != versionedHashBackfillAttempts {
		t.Fatalf("fetched %v", rpcSvc.fetched)
	}
}

func TestVersionedHashBackfillStarts(t *testing.T) {
	for name, expect := range map[string]func(sqlmock.Sqlmock){
		"after the checkpoint": func(mock sqlmock.Sqlmock) {
			expectBounds(mock, 1, 4)
			expectHashCheckpointRead(mock, "3")
			expectHashlessBlocks(mock, 4, 4)
			expectHashCheckpointWrite(mock, "4")
		},
		"not when finished": func(mock sqlmock.Sqlmock) {
			expectBounds(mock, 1, 4)
			expectHashCheckpointRead(mock, "4")
		},
		"not when nothing is indexed": func(mock sqlmock.Sqlmock) {
			expectBounds(mock, nil, nil)
			expectHashCheckpointRead(mock, "")
		},
		"not when bounds are unreadable": func(mock sqlmock.Sqlmock) {
			mock.ExpectQuery("min_block").WillReturnError(errors.New("down"))
		},
		"not when the checkpoint is unreadable": func(mock sqlmock.Sqlmock) {
			expectBounds(mock, 1, 4)
			mock.ExpectQuery("SELECT value FROM indexer_metadata").WillReturnError(errors.New("down"))
		},
		"not when the checkpoint is corrupt": func(mock sqlmock.Sqlmock) {
			expectBounds(mock, 1, 4)
			expectHashCheckpointRead(mock, "x")
		},
	} {
		t.Run(name, func(t *testing.T) {
			idx, mock, _ := newVersionedHashTestIndexer(t)
			expect(mock)
			runVersionedHashBackfillAndVerify(t, idx, mock)
		})
	}
}

func TestVersionedHashBackfillAbortsOnDatabaseFailure(t *testing.T) {
	for name, expect := range map[string]func(sqlmock.Sqlmock){
		"listing": func(mock sqlmock.Sqlmock) {
			for range versionedHashBackfillAttempts {
				mock.ExpectQuery("SELECT DISTINCT").WillReturnError(errors.New("down"))
			}
		},
		"writing": func(mock sqlmock.Sqlmock) {
			expectHashlessBlocks(mock, 1, 2, 1)
			for range versionedHashBackfillAttempts {
				mock.ExpectExec(regexp.QuoteMeta("UPDATE blobs b")).WillReturnError(errors.New("down"))
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			idx, mock, rpcSvc := newVersionedHashTestIndexer(t)
			rpcSvc.blockTxs = []*types.Transaction{newSignedBlobTx(t, int64(testIndexerChainID), 7)}
			expectBounds(mock, 1, 4)
			expectHashCheckpointRead(mock, "")
			expect(mock)
			runVersionedHashBackfillAndVerify(t, idx, mock)
		})
	}
}

func TestVersionedHashBackfillStopsWithTheIndexer(t *testing.T) {
	for name, configure := range map[string]func(*Indexer, sqlmock.Sqlmock){
		"between windows": func(idx *Indexer, mock sqlmock.Sqlmock) {
			idx.versionedHashBackfill.pause = time.Hour
			expectHashlessBlocks(mock, 1, 2)
			expectHashCheckpointWrite(mock, "2")
		},
		"between batches": func(idx *Indexer, mock sqlmock.Sqlmock) {
			idx.versionedHashBackfill.pause = time.Hour
			expectHashlessBlocks(mock, 1, 2, 1, 2)
			mock.ExpectExec(regexp.QuoteMeta("UPDATE blobs b")).WillReturnResult(sqlmock.NewResult(0, 1))
		},
		"between attempts": func(idx *Indexer, mock sqlmock.Sqlmock) {
			idx.versionedHashBackfill.retryBackoff = time.Hour
			mock.ExpectQuery("SELECT DISTINCT").WillReturnError(errors.New("down"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			idx, mock, rpcSvc := newVersionedHashTestIndexer(t)
			rpcSvc.blockTxs = []*types.Transaction{newSignedBlobTx(t, int64(testIndexerChainID), 7)}
			expectBounds(mock, 1, 4)
			expectHashCheckpointRead(mock, "")
			configure(idx, mock)

			done := make(chan struct{})
			go func() { idx.runVersionedHashBackfill(); close(done) }()
			deadline := time.Now().Add(5 * time.Second)
			for mock.ExpectationsWereMet() != nil && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			idx.cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("backfill did not stop")
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestBlockVersionedHashesNumbersBlobsAcrossTheBlock(t *testing.T) {
	idx, _, _ := newVersionedHashTestIndexer(t)
	chainID := int64(testIndexerChainID)
	first := newMultiBlobTx(t, chainID, 1, common.Hash{1, 1}, common.Hash{1, 2})
	second := newMultiBlobTx(t, chainID, 2, common.Hash{1, 3})
	unsigned := types.NewTx(&types.BlobTx{ChainID: uint256.NewInt(uint64(chainID)), BlobHashes: []common.Hash{{1, 9}}})
	block := types.NewBlockWithHeader(&types.Header{Number: big.NewInt(100)}).WithBody(types.Body{
		Transactions: []*types.Transaction{newSignedDynamicTx(t, chainID, 3), first, unsigned, second},
	})

	want := []db.BlobVersionedHashUpdate{
		{BlockNumber: 100, BlobIndex: 0, TxHash: first.Hash().Hex(), VersionedHash: common.Hash{1, 1}.Hex()},
		{BlockNumber: 100, BlobIndex: 1, TxHash: first.Hash().Hex(), VersionedHash: common.Hash{1, 2}.Hex()},
		{BlockNumber: 100, BlobIndex: 2, TxHash: second.Hash().Hex(), VersionedHash: common.Hash{1, 3}.Hex()},
	}
	if got := idx.blockVersionedHashes(block); !slices.Equal(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestNewVersionedHashBackfillSettings(t *testing.T) {
	got := newVersionedHashBackfillSettings(config.IndexerConfig{VersionedHashBackfillEnabled: true, VersionedHashBackfillPause: -1})
	if !got.enabled || got.pause != 0 || got.windowBlocks == 0 || got.updateBatch == 0 || got.fetchWorkers == 0 {
		t.Fatalf("settings %+v", got)
	}
}
