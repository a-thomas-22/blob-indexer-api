package indexer

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/a-thomas-22/blob-indexer-api/internal/config"
	"github.com/a-thomas-22/blob-indexer-api/internal/db/models"
)

// fakeArchive answers blob lookups the way a bloar follower does.
type fakeArchive struct {
	mu       sync.Mutex
	held     map[string]bool
	syncedTo int
	// answer overrides the response for one slot.
	answer map[int]func(http.ResponseWriter)
}

func archiveError(w http.ResponseWriter, code int, message string) {
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"code": code, "message": message})
}

func (f *fakeArchive) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var slot int
	if _, err := fmt.Sscanf(r.URL.Path, "/all/eth/v1/beacon/blobs/%d", &slot); err != nil {
		archiveError(w, http.StatusBadRequest, "bad path "+r.URL.Path)
		return
	}
	if answer := f.answer[slot]; answer != nil {
		answer(w)
		return
	}
	if slot > f.syncedTo {
		archiveError(w, http.StatusServiceUnavailable, fmt.Sprintf("slot %d is not archived yet", slot))
		return
	}
	for _, hash := range r.URL.Query()["versioned_hashes"] {
		if !f.held[hash] {
			archiveError(w, http.StatusNotFound, fmt.Sprintf("slot %d does not carry %s", slot, hash))
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}

func auditHash(n int) string { return fmt.Sprintf("0x01%062x", n) }

func newArchiveAuditTestIndexer(t *testing.T, held ...int) (*Indexer, sqlmock.Sqlmock, *fakeArchive) {
	t.Helper()
	archive := &fakeArchive{held: map[string]bool{}, syncedTo: 1000, answer: map[int]func(http.ResponseWriter){}}
	for _, n := range held {
		archive.held[auditHash(n)] = true
	}
	server := httptest.NewServer(archive)
	t.Cleanup(server.Close)

	idx := newTestIndexer()
	idxDB, mock := newMockIndexerDB(t)
	idx.db = idxDB
	idx.archiveAudit = archiveAuditSettings{
		url: server.URL + "/all", windowBlocks: 10, workers: 2, maxMissing: 3, client: server.Client(),
	}
	return idx, mock, archive
}

func expectAuditBounds(mock sqlmock.Sqlmock, lowest, highest any) {
	mock.ExpectQuery("min_block").WillReturnRows(
		sqlmock.NewRows([]string{"min_block", "max_block"}).AddRow(lowest, highest))
}

func expectAuditState(mock sqlmock.Sqlmock, state *models.ArchiveAuditState) {
	query := mock.ExpectQuery(regexp.QuoteMeta("SELECT value FROM indexer_metadata")).
		WithArgs(testIndexerChainID, models.MetadataArchiveAudit)
	if state == nil {
		query.WillReturnError(sql.ErrNoRows)
		return
	}
	value, _ := json.Marshal(state)
	query.WillReturnRows(sqlmock.NewRows([]string{"value"}).AddRow(string(value)))
}

// auditRow is one blob; a zero hash is a blob indexed without one. The slot
// equals the block number.
type auditRow struct{ block, hash int }

func expectAuditBlobs(mock sqlmock.Sqlmock, from, to int64, blobs ...auditRow) {
	rows := sqlmock.NewRows([]string{"block_number", "block_time", "slot", "versioned_hash"})
	for _, blob := range blobs {
		var hash any
		if blob.hash != 0 {
			hash = auditHash(blob.hash)
		}
		rows.AddRow(blob.block, 0, blob.block, hash)
	}
	mock.ExpectQuery(regexp.QuoteMeta("FROM blobs")).WithArgs(testIndexerChainID, from, to).WillReturnRows(rows)
}

// savedAudit captures the progress a step writes.
type savedAudit struct{ models.ArchiveAuditState }

func (s *savedAudit) Match(value driver.Value) bool {
	text, ok := value.(string)
	return ok && json.Unmarshal([]byte(text), &s.ArchiveAuditState) == nil
}

func expectAuditSave(mock sqlmock.Sqlmock) *savedAudit {
	saved := &savedAudit{}
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO indexer_metadata")).
		WithArgs(testIndexerChainID, models.MetadataArchiveAudit, saved).
		WillReturnResult(sqlmock.NewResult(0, 1))
	return saved
}

func assertAudit(t *testing.T, mock sqlmock.Sqlmock, saved *savedAudit, next, checked, unverifiable int64, missing ...int) {
	t.Helper()
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
	got := make([]string, 0, len(saved.Missing))
	for _, blob := range saved.Missing {
		got = append(got, blob.VersionedHash)
	}
	want := make([]string, 0, len(missing))
	for _, n := range missing {
		want = append(want, auditHash(n))
	}
	if saved.NextBlock != next || saved.CheckedBlobs != checked || saved.UnverifiableBlobs != unverifiable || !slices.Equal(got, want) {
		t.Fatalf("saved %+v; want next %d, checked %d, unverifiable %d, missing %v", saved.ArchiveAuditState, next, checked, unverifiable, want)
	}
}

func TestArchiveAuditStepRecordsEveryMissingBlob(t *testing.T) {
	idx, mock, _ := newArchiveAuditTestIndexer(t, 1, 3, 5)
	expectAuditBounds(mock, 100, 500)
	expectAuditState(mock, nil)
	expectAuditBlobs(mock, 100, 109,
		auditRow{100, 1}, auditRow{100, 2}, auditRow{100, 3}, auditRow{100, 4},
		auditRow{101, 0}, auditRow{105, 5})
	saved := expectAuditSave(mock)

	caughtUp, err := idx.archiveAuditStep()
	if err != nil || caughtUp {
		t.Fatalf("caughtUp %v, err %v", caughtUp, err)
	}
	assertAudit(t, mock, saved, 110, 5, 1, 2, 4)
	if saved.UpdatedAt.IsZero() || saved.Missing[0].Slot != 100 || saved.Missing[0].BlockNumber != 100 {
		t.Fatalf("incomplete record: %+v", saved.ArchiveAuditState)
	}
}

func TestArchiveAuditStepStopsAtTheEndOfTheArchive(t *testing.T) {
	for name, message := range map[string]string{
		"finalized head": "slot 103 is not archived yet",
		"live view":      `virtual head "live" has no coherent generation covering slot 103; retry`,
	} {
		t.Run(name, func(t *testing.T) {
			idx, mock, archive := newArchiveAuditTestIndexer(t, 1, 2, 9)
			archive.answer[103] = func(w http.ResponseWriter) {
				archiveError(w, http.StatusServiceUnavailable, message)
			}
			expectAuditBounds(mock, 100, 500)
			// Blob 9 was missing earlier and has since been archived.
			expectAuditState(mock, &models.ArchiveAuditState{
				NextBlock: 101, CheckedBlobs: 7,
				Missing: []models.ArchiveMissingBlob{{BlockNumber: 50, Slot: 50, VersionedHash: auditHash(9)}},
			})
			expectAuditBlobs(mock, 101, 110, auditRow{101, 1}, auditRow{103, 2}, auditRow{104, 2})
			saved := expectAuditSave(mock)

			caughtUp, err := idx.archiveAuditStep()
			if err != nil || !caughtUp {
				t.Fatalf("caughtUp %v, err %v", caughtUp, err)
			}
			assertAudit(t, mock, saved, 103, 8, 0)
		})
	}
}

func TestArchiveAuditStepNeverCallsAFailureMissing(t *testing.T) {
	for name, answer := range map[string]func(http.ResponseWriter){
		"unknown 404": func(w http.ResponseWriter) { archiveError(w, http.StatusNotFound, "not found") },
		"unrequested hash": func(w http.ResponseWriter) {
			archiveError(w, http.StatusNotFound, "slot 102 does not carry "+auditHash(77))
		},
		"404 not json": func(w http.ResponseWriter) { http.Error(w, "<html>", http.StatusNotFound) },
		"out of memory": func(w http.ResponseWriter) {
			archiveError(w, http.StatusServiceUnavailable, "server is at its response-memory budget; retry")
		},
		"sentinel found": func(w http.ResponseWriter) { w.WriteHeader(http.StatusOK) },
	} {
		t.Run(name, func(t *testing.T) {
			idx, mock, archive := newArchiveAuditTestIndexer(t, 1, 2)
			archive.answer[102] = answer
			expectAuditBounds(mock, 100, 500)
			expectAuditState(mock, nil)
			expectAuditBlobs(mock, 100, 109, auditRow{101, 1}, auditRow{102, 2})
			saved := expectAuditSave(mock)

			if _, err := idx.archiveAuditStep(); err == nil {
				t.Fatal("expected an error")
			}
			assertAudit(t, mock, saved, 102, 1, 0)
		})
	}
}

func TestArchiveAuditStepSavesNothingWithoutProgress(t *testing.T) {
	idx, mock, archive := newArchiveAuditTestIndexer(t)
	archive.answer[100] = func(w http.ResponseWriter) { w.WriteHeader(http.StatusInternalServerError) }
	expectAuditBounds(mock, 100, 500)
	expectAuditState(mock, nil)
	expectAuditBlobs(mock, 100, 109, auditRow{100, 1})
	if _, err := idx.archiveAuditStep(); err == nil {
		t.Fatal("expected an error")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestArchiveAuditStepWaits(t *testing.T) {
	missing := []models.ArchiveMissingBlob{}
	for n := 1; n <= 3; n++ {
		missing = append(missing, models.ArchiveMissingBlob{BlockNumber: int64(n), Slot: uint64(n), VersionedHash: auditHash(n)})
	}

	t.Run("behind the tip margin", func(t *testing.T) {
		idx, mock, _ := newArchiveAuditTestIndexer(t)
		expectAuditBounds(mock, 100, 500)
		expectAuditState(mock, &models.ArchiveAuditState{NextBlock: 437})
		saved := expectAuditSave(mock)
		if caughtUp, err := idx.archiveAuditStep(); err != nil || !caughtUp {
			t.Fatalf("caughtUp %v, err %v", caughtUp, err)
		}
		assertAudit(t, mock, saved, 437, 0, 0)
	})

	t.Run("when too much is missing", func(t *testing.T) {
		idx, mock, _ := newArchiveAuditTestIndexer(t, 2)
		expectAuditBounds(mock, 100, 500)
		expectAuditState(mock, &models.ArchiveAuditState{NextBlock: 200, Missing: missing})
		saved := expectAuditSave(mock)
		if caughtUp, err := idx.archiveAuditStep(); err != nil || !caughtUp {
			t.Fatalf("caughtUp %v, err %v", caughtUp, err)
		}
		assertAudit(t, mock, saved, 200, 0, 0, 1, 3)
	})

	t.Run("when a recheck fails", func(t *testing.T) {
		idx, mock, archive := newArchiveAuditTestIndexer(t)
		archive.answer[1] = func(w http.ResponseWriter) { w.WriteHeader(http.StatusBadGateway) }
		expectAuditBounds(mock, 100, 500)
		expectAuditState(mock, &models.ArchiveAuditState{NextBlock: 200, Missing: missing})
		if _, err := idx.archiveAuditStep(); err == nil {
			t.Fatal("expected an error")
		}
	})

	t.Run("when nothing is indexed", func(t *testing.T) {
		idx, mock, _ := newArchiveAuditTestIndexer(t)
		expectAuditBounds(mock, nil, nil)
		if caughtUp, err := idx.archiveAuditStep(); err != nil || !caughtUp {
			t.Fatalf("caughtUp %v, err %v", caughtUp, err)
		}
	})
}

func TestArchiveAuditStepReportsDatabaseErrors(t *testing.T) {
	boom := errors.New("boom")
	metadata := regexp.QuoteMeta("SELECT value FROM indexer_metadata")
	for name, expect := range map[string]func(sqlmock.Sqlmock){
		"bounds": func(mock sqlmock.Sqlmock) { mock.ExpectQuery("min_block").WillReturnError(boom) },
		"state": func(mock sqlmock.Sqlmock) {
			expectAuditBounds(mock, 100, 500)
			mock.ExpectQuery(metadata).WillReturnError(boom)
		},
		"corrupt state": func(mock sqlmock.Sqlmock) {
			expectAuditBounds(mock, 100, 500)
			mock.ExpectQuery(metadata).WillReturnRows(sqlmock.NewRows([]string{"value"}).AddRow("{"))
		},
		"blobs": func(mock sqlmock.Sqlmock) {
			expectAuditBounds(mock, 100, 500)
			expectAuditState(mock, nil)
			mock.ExpectQuery(regexp.QuoteMeta("FROM blobs")).WillReturnError(boom)
		},
	} {
		t.Run(name, func(t *testing.T) {
			idx, mock, _ := newArchiveAuditTestIndexer(t)
			expect(mock)
			if _, err := idx.archiveAuditStep(); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestArchiveAuditDerivesUnstoredSlots(t *testing.T) {
	idx, mock, _ := newArchiveAuditTestIndexer(t, 1)
	idx.network.BeaconGenesisTime = 1000
	rows := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"block_number", "block_time", "slot", "versioned_hash"})
	}
	expectAuditBounds(mock, 100, 500)
	expectAuditState(mock, nil)
	mock.ExpectQuery(regexp.QuoteMeta("FROM blobs")).WillReturnRows(rows().AddRow(100, 1000+12*7, nil, auditHash(2)))
	saved := expectAuditSave(mock)
	if _, err := idx.archiveAuditStep(); err != nil {
		t.Fatal(err)
	}
	assertAudit(t, mock, saved, 110, 1, 0, 2)
	if saved.Missing[0].Slot != 7 {
		t.Fatalf("slot %d, want 7", saved.Missing[0].Slot)
	}

	expectAuditBounds(mock, 100, 500)
	expectAuditState(mock, nil)
	mock.ExpectQuery(regexp.QuoteMeta("FROM blobs")).WillReturnRows(rows().AddRow(100, 5, nil, auditHash(2)))
	if _, err := idx.archiveAuditStep(); err == nil || !strings.Contains(err.Error(), "beacon slot") {
		t.Fatalf("err %v", err)
	}
}

func TestNewArchiveAuditSettings(t *testing.T) {
	cfg := config.IndexerConfig{ArchiveAuditURL: "http://follower/all/", ArchiveAuditNetwork: "mainnet", ArchiveAuditPause: -1}
	if got := newArchiveAuditSettings(cfg, "Mainnet"); got.url != "http://follower/all" || got.pause != 0 {
		t.Fatalf("settings %+v", got)
	}
	if got := newArchiveAuditSettings(cfg, "sepolia"); got.url != "" {
		t.Fatalf("sepolia audits %q", got.url)
	}
}

func TestRunArchiveAudit(t *testing.T) {
	t.Run("does nothing without an archive", func(t *testing.T) {
		idx := newTestIndexer()
		idx.runArchiveAudit()
	})

	t.Run("keeps going after a failure and stops with the indexer", func(t *testing.T) {
		idx, mock, _ := newArchiveAuditTestIndexer(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		idx.ctx = ctx
		idx.archiveAudit.idle = time.Millisecond
		mock.ExpectQuery("min_block").WillReturnError(errors.New("boom"))
		expectAuditBounds(mock, nil, nil)

		done := make(chan struct{})
		go func() { idx.runArchiveAudit(); close(done) }()
		for mock.ExpectationsWereMet() != nil && ctx.Err() == nil {
			time.Sleep(time.Millisecond)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("audit did not stop")
		}
	})
}

func TestFirstAbsentHashRequestErrors(t *testing.T) {
	idx, _, _ := newArchiveAuditTestIndexer(t)
	for _, target := range []string{"http://127.0.0.1:1", "://bad"} {
		idx.archiveAudit.url = target
		if _, err := idx.firstAbsentHash(1, nil); err == nil {
			t.Fatalf("%s: expected an error", target)
		}
	}
}

func TestArchiveAuditRevisitsBackfilledBlobs(t *testing.T) {
	idx, mock, _ := newArchiveAuditTestIndexer(t, 1, 3)
	// Progress from before the end of the unverifiable range was recorded: 3
	// blobs, which turn out to end at block 112.
	expectAuditBounds(mock, 100, 500)
	expectAuditState(mock, &models.ArchiveAuditState{NextBlock: 300, CheckedBlobs: 50, UnverifiableBlobs: 3})
	mock.ExpectQuery("SELECT COALESCE").WithArgs(testIndexerChainID, int64(3)).
		WillReturnRows(sqlmock.NewRows([]string{"block"}).AddRow(112))
	expectHashCheckpointRead(mock, "400")
	expectAuditBlobs(mock, 100, 109, auditRow{101, 1}, auditRow{105, 2})
	saved := expectAuditSave(mock)
	if caughtUp, err := idx.archiveAuditStep(); err != nil || caughtUp {
		t.Fatalf("caughtUp %v, err %v", caughtUp, err)
	}
	assertAudit(t, mock, saved, 300, 52, 1, 2)

	expectAuditBounds(mock, 100, 500)
	expectAuditState(mock, &saved.ArchiveAuditState)
	expectHashCheckpointRead(mock, "400")
	expectAuditBlobs(mock, 110, 112, auditRow{112, 3})
	saved = expectAuditSave(mock)
	if _, err := idx.archiveAuditStep(); err != nil {
		t.Fatal(err)
	}
	assertAudit(t, mock, saved, 300, 53, 0, 2)

	// With the range done, the audit carries on from where it was.
	expectAuditBounds(mock, 100, 500)
	expectAuditState(mock, &saved.ArchiveAuditState)
	expectAuditBlobs(mock, 300, 309, auditRow{300, 1})
	saved = expectAuditSave(mock)
	if _, err := idx.archiveAuditStep(); err != nil {
		t.Fatal(err)
	}
	assertAudit(t, mock, saved, 310, 54, 0, 2)
}

// Blobs checked the first time round can sit between the ones that were not.
// They are looked up again without being counted or reported twice.
func TestArchiveAuditRevisitCountsEachBlobOnce(t *testing.T) {
	idx, mock, _ := newArchiveAuditTestIndexer(t, 1)
	expectAuditBounds(mock, 100, 500)
	expectAuditState(mock, &models.ArchiveAuditState{
		NextBlock: 300, CheckedBlobs: 2, UnverifiableBlobs: 1, UnverifiableThrough: 104,
		Missing: []models.ArchiveMissingBlob{{BlockNumber: 101, Slot: 101, VersionedHash: auditHash(2)}},
	})
	expectHashCheckpointRead(mock, "104")
	expectAuditBlobs(mock, 100, 104, auditRow{100, 1}, auditRow{101, 2}, auditRow{104, 3})
	saved := expectAuditSave(mock)
	if _, err := idx.archiveAuditStep(); err != nil {
		t.Fatal(err)
	}
	assertAudit(t, mock, saved, 300, 3, 0, 2, 3)
}

func TestArchiveAuditDoesNotWaitForTheHashBackfill(t *testing.T) {
	idx, mock, _ := newArchiveAuditTestIndexer(t, 1)
	expectAuditBounds(mock, 100, 500)
	expectAuditState(mock, &models.ArchiveAuditState{NextBlock: 300, UnverifiableBlobs: 1, UnverifiableThrough: 104})
	expectHashCheckpointRead(mock, "103")
	expectAuditBlobs(mock, 300, 309, auditRow{300, 1}, auditRow{305, 0})
	saved := expectAuditSave(mock)
	if _, err := idx.archiveAuditStep(); err != nil {
		t.Fatal(err)
	}
	assertAudit(t, mock, saved, 310, 1, 2)
	if saved.UnverifiableThrough != 305 || saved.RevisitedThrough != 0 {
		t.Fatalf("saved %+v", saved.ArchiveAuditState)
	}
}

func TestArchiveAuditRevisitFailures(t *testing.T) {
	boom := errors.New("boom")
	state := &models.ArchiveAuditState{NextBlock: 300, UnverifiableBlobs: 2, UnverifiableThrough: 104}
	for name, test := range map[string]struct {
		expect func(sqlmock.Sqlmock)
		state  *models.ArchiveAuditState
	}{
		"locating the range": {func(mock sqlmock.Sqlmock) {
			mock.ExpectQuery("SELECT COALESCE").WillReturnError(boom)
		}, &models.ArchiveAuditState{NextBlock: 300, UnverifiableBlobs: 2}},
		"backfill checkpoint": {func(mock sqlmock.Sqlmock) {
			mock.ExpectQuery("SELECT value").WillReturnError(boom)
		}, state},
		"listing blobs": {func(mock sqlmock.Sqlmock) {
			expectHashCheckpointRead(mock, "400")
			mock.ExpectQuery(regexp.QuoteMeta("FROM blobs")).WillReturnError(boom)
		}, state},
		"first lookup": {func(mock sqlmock.Sqlmock) {
			expectHashCheckpointRead(mock, "400")
			expectAuditBlobs(mock, 100, 104, auditRow{102, 1})
		}, state},
	} {
		t.Run(name, func(t *testing.T) {
			idx, mock, archive := newArchiveAuditTestIndexer(t, 1)
			archive.answer[102] = func(w http.ResponseWriter) { w.WriteHeader(http.StatusTooManyRequests) }
			expectAuditBounds(mock, 100, 500)
			expectAuditState(mock, test.state)
			test.expect(mock)
			if _, err := idx.archiveAuditStep(); err == nil {
				t.Fatal("expected an error")
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}

	t.Run("keeps the blocks before a failed lookup", func(t *testing.T) {
		idx, mock, archive := newArchiveAuditTestIndexer(t, 1)
		archive.answer[102] = func(w http.ResponseWriter) { w.WriteHeader(http.StatusTooManyRequests) }
		expectAuditBounds(mock, 100, 500)
		expectAuditState(mock, state)
		expectHashCheckpointRead(mock, "400")
		expectAuditBlobs(mock, 100, 104, auditRow{100, 1}, auditRow{102, 1})
		saved := expectAuditSave(mock)
		if _, err := idx.archiveAuditStep(); err == nil {
			t.Fatal("expected an error")
		}
		assertAudit(t, mock, saved, 300, 1, 1)
		if saved.RevisitedThrough != 101 {
			t.Fatalf("revisited through %d, want 101", saved.RevisitedThrough)
		}
	})
}
