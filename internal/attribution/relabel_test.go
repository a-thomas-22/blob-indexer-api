package attribution

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/lib/pq"

	"github.com/a-thomas-22/blob-indexer-api/internal/db/models"
)

const secondTestAddress = "0x9999999999999999999999999999999999999999"

func expectQueueRelabels(mock sqlmock.Sqlmock, alreadyPending []string, want ...string) {
	rows := sqlmock.NewRows([]string{"address"})
	for _, address := range alreadyPending {
		rows.AddRow(address)
	}
	mock.ExpectQuery("SELECT jsonb_array_elements_text").
		WithArgs(1, models.MetadataBlobListRelabelPending).
		WillReturnRows(rows)
	queue, _ := json.Marshal(want)
	mock.ExpectExec("INSERT INTO indexer_metadata").
		WithArgs(1, models.MetadataBlobListRelabelPending, string(queue)).
		WillReturnResult(sqlmock.NewResult(0, 1))
}

func expectPendingRelabels(mock sqlmock.Sqlmock, addresses ...string) {
	rows := sqlmock.NewRows([]string{"address"})
	for _, address := range addresses {
		rows.AddRow(address)
	}
	mock.ExpectQuery("SELECT jsonb_array_elements_text").
		WithArgs(1, models.MetadataBlobListRelabelPending).
		WillReturnRows(rows)
}

func expectSenders(mock sqlmock.Sqlmock, address string, senders ...string) {
	rows := sqlmock.NewRows([]string{"from_address"})
	for _, sender := range senders {
		rows.AddRow(sender)
	}
	mock.ExpectQuery("SELECT from_address").WithArgs(1, address).WillReturnRows(rows)
}

type relabelPageRows struct {
	rows    int
	label   string
	updated int64
	last    bool
}

func expectRelabelPage(mock sqlmock.Sqlmock, sender string, page relabelPageRows, names []string, from, to []int64) {
	through := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	mock.ExpectBegin()
	mock.ExpectExec("SET LOCAL blob_indexer.defer_user_stats_refresh").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("SELECT COUNT").
		WithArgs(1, sender, sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnRows(sqlmock.NewRows([]string{"row_count", "through"}).AddRow(page.rows, through))
	mock.ExpectQuery("WITH page AS").
		WithArgs(1, sender, sqlmock.AnyArg(), through, pq.Array(names), pq.Array(from), pq.Array(to)).
		WillReturnRows(sqlmock.NewRows([]string{"label", "updated"}).AddRow(page.label, page.updated))
	if page.last {
		mock.ExpectExec("UPDATE blob_user_stats").
			WithArgs(1, sender, page.label).
			WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectCommit()
}

func expectFinishRelabel(mock sqlmock.Sqlmock, address, name string, pending int64) {
	mock.ExpectBegin()
	mock.ExpectExec("UPDATE mempool_blobs").
		WithArgs(name, 1, address).
		WillReturnResult(sqlmock.NewResult(0, pending))
	mock.ExpectExec("UPDATE indexer_metadata").
		WithArgs(1, models.MetadataBlobListRelabelPending, address).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()
}

func TestLabelWindowsMatchLiveLabels(t *testing.T) {
	end := int64(200)
	claims := []Claim{
		{Address: testBlobListAddress, Name: "Possible", Status: claimStatusActive, Confidence: claimConfidencePossible},
		{Address: testBlobListAddress, Name: "Old", Status: claimStatusActive, Confidence: claimConfidenceConfirmed, ValidFromBlock: 100, ValidToBlock: &end},
		{Address: testBlobListAddress, Name: "New", Status: claimStatusActive, Confidence: claimConfidenceConfirmed, ValidFromBlock: 150},
		{Address: testBlobListAddress, Name: "Disputed", Status: claimStatusDisputed, Confidence: claimConfidenceConfirmed},
	}
	svc := NewService(nil)
	svc.setClaims(claims, 300)

	windows := labelWindows(claims)
	for _, block := range []int64{0, 99, 100, 149, 150, 200, 201, 1000} {
		var got string
		for _, window := range windows {
			if block >= window.fromBlock && block <= window.toBlock {
				got = window.name
				break
			}
		}
		if want := svc.GetUserAttributionForBlock(testBlobListAddress, block); got != want {
			t.Errorf("block %d: relabel chooses %q, live indexing chooses %q", block, got, want)
		}
	}
}

func TestChangedLabelAddresses(t *testing.T) {
	end := int64(200)
	base := Claim{Address: testBlobListAddress, Name: "Base", Category: "rollup", Status: claimStatusActive, Confidence: claimConfidenceConfirmed}
	with := func(edit func(*Claim)) []Claim {
		claim := base
		edit(&claim)
		return []Claim{claim}
	}
	for name, tc := range map[string]struct {
		current []Claim
		changed bool
	}{
		"unchanged":        {with(func(*Claim) {}), false},
		"category only":    {with(func(c *Claim) { c.Category = "infra" }), false},
		"renamed":          {with(func(c *Claim) { c.Name = "Base 2" }), true},
		"window closed":    {with(func(c *Claim) { c.ValidToBlock = &end }), true},
		"disputed":         {with(func(c *Claim) { c.Status = claimStatusDisputed }), true},
		"dropped":          {nil, true},
		"address case":     {with(func(c *Claim) { c.Address = strings.ToUpper(c.Address) }), false},
		"duplicated claim": {[]Claim{base, base}, true},
	} {
		if got := len(changedLabelAddresses([]Claim{base}, tc.current)) > 0; got != tc.changed {
			t.Errorf("%s: changed = %v, want %v", name, got, tc.changed)
		}
	}
}

func TestSyncBlobListClaims_QueueKeepsUnfinishedAddresses(t *testing.T) {
	svc, mock := newMockService(t)
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT chain_id, source, address").WithArgs(1, blobListSource).
		WillReturnRows(sqlmock.NewRows([]string{"address"}))
	mock.ExpectQuery("SELECT COALESCE\\(MAX\\(block_number\\), -1\\)").WithArgs(1).
		WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(int64(-1)))
	mock.ExpectExec("DELETE FROM blob_attribution_claims").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("INSERT INTO blob_attribution_claims").WillReturnResult(sqlmock.NewResult(0, 1))
	want := []string{testBlobListAddress, secondTestAddress}
	slices.Sort(want)
	expectQueueRelabels(mock, []string{secondTestAddress}, want...)
	mock.ExpectCommit()

	if _, err := svc.syncBlobListClaims(context.Background(), []Claim{{
		Address: testBlobListAddress, Name: "Base", EntityID: "base", Status: claimStatusActive, ValidFromBlock: 100,
	}}); err != nil {
		t.Fatalf("syncBlobListClaims() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestRelabelPending(t *testing.T) {
	ctx := context.Background()
	openWindow := []int64{math.MaxInt64}

	t.Run("no database", func(t *testing.T) {
		if err := NewService(nil).relabelPending(ctx); err != nil {
			t.Fatalf("relabelPending() error = %v", err)
		}
	})

	t.Run("nothing queued", func(t *testing.T) {
		svc, mock := newMockService(t)
		expectPendingRelabels(mock)
		if err := svc.relabelPending(ctx); err != nil {
			t.Fatalf("relabelPending() error = %v", err)
		}
	})

	t.Run("queue unreadable", func(t *testing.T) {
		svc, mock := newMockService(t)
		mock.ExpectQuery("SELECT jsonb_array_elements_text").WillReturnError(assertiveError("boom"))
		if err := svc.relabelPending(ctx); err == nil {
			t.Fatal("expected an error")
		}
	})

	t.Run("pages under the write lock and keeps the last label", func(t *testing.T) {
		svc, mock := newMockService(t)
		svc.relabelBatchRows, svc.relabelPause = 2, 0
		svc.setClaims([]Claim{{Address: testBlobListAddress, Name: "Base", Status: claimStatusActive}}, 10)
		held, locked := false, 0
		svc.UseWriteLock(func() func() {
			if held {
				t.Error("write lock taken twice")
			}
			held = true
			locked++
			return func() { held = false }
		})
		names, from := []string{"Base"}, []int64{0}
		expectPendingRelabels(mock, testBlobListAddress)
		expectSenders(mock, testBlobListAddress, "0xSender")
		expectRelabelPage(mock, "0xSender", relabelPageRows{rows: 3, label: "Base", updated: 3}, names, from, openWindow)
		expectRelabelPage(mock, "0xSender", relabelPageRows{rows: 2, label: "Base"}, names, from, openWindow)
		mock.ExpectBegin()
		mock.ExpectExec("SET LOCAL").WillReturnResult(sqlmock.NewResult(0, 0))
		mock.ExpectQuery("SELECT COUNT").
			WillReturnRows(sqlmock.NewRows([]string{"row_count", "through"}).AddRow(0, time.Now()))
		mock.ExpectExec("UPDATE blob_user_stats").WithArgs(1, "0xSender", "Base").WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()
		expectFinishRelabel(mock, testBlobListAddress, "Base", 0)

		if err := svc.relabelPending(ctx); err != nil {
			t.Fatalf("relabelPending() error = %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet expectations: %v", err)
		}
		if locked != 4 || held {
			t.Fatalf("expected one released lock per transaction, got %d (held=%v)", locked, held)
		}
	})

	t.Run("one failing address does not stop the next", func(t *testing.T) {
		svc, mock := newMockService(t)
		expectPendingRelabels(mock, testBlobListAddress, secondTestAddress)
		mock.ExpectQuery("SELECT from_address").WithArgs(1, testBlobListAddress).WillReturnError(assertiveError("boom"))
		expectSenders(mock, secondTestAddress)
		expectFinishRelabel(mock, secondTestAddress, "", 0)
		if err := svc.relabelPending(ctx); err == nil {
			t.Fatal("expected the failure to be reported")
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet expectations: %v", err)
		}
	})

	t.Run("stops between pages when canceled", func(t *testing.T) {
		svc, mock := newMockService(t)
		svc.relabelBatchRows, svc.relabelPause = 2, time.Hour
		canceled, cancel := context.WithCancel(ctx)
		svc.UseWriteLock(func() func() { return cancel })
		expectPendingRelabels(mock, testBlobListAddress)
		expectSenders(mock, testBlobListAddress, "0xSender")
		expectRelabelPage(mock, "0xSender", relabelPageRows{rows: 2, updated: 2}, []string{}, []int64{}, []int64{})
		if err := svc.relabelPending(canceled); !errors.Is(err, context.Canceled) {
			t.Fatalf("relabelPending() error = %v, want context.Canceled", err)
		}
	})
}

func TestRelabelPage_Errors(t *testing.T) {
	boom := assertiveError("boom")
	page := func(mock sqlmock.Sqlmock) {
		mock.ExpectQuery("SELECT COUNT").
			WillReturnRows(sqlmock.NewRows([]string{"row_count", "through"}).AddRow(1, time.Now()))
	}
	steps := []func(sqlmock.Sqlmock, bool){
		func(m sqlmock.Sqlmock, fail bool) {
			if fail {
				m.ExpectBegin().WillReturnError(boom)
				return
			}
			m.ExpectBegin()
		},
		func(m sqlmock.Sqlmock, fail bool) {
			if fail {
				m.ExpectExec("SET LOCAL").WillReturnError(boom)
				return
			}
			m.ExpectExec("SET LOCAL").WillReturnResult(sqlmock.NewResult(0, 0))
		},
		func(m sqlmock.Sqlmock, fail bool) {
			if fail {
				m.ExpectQuery("SELECT COUNT").WillReturnError(boom)
				return
			}
			page(m)
		},
		func(m sqlmock.Sqlmock, fail bool) {
			if fail {
				m.ExpectQuery("WITH page AS").WillReturnError(boom)
				return
			}
			m.ExpectQuery("WITH page AS").WillReturnRows(sqlmock.NewRows([]string{"label", "updated"}).AddRow("", 0))
		},
		func(m sqlmock.Sqlmock, fail bool) {
			if fail {
				m.ExpectExec("UPDATE blob_user_stats").WillReturnError(boom)
				return
			}
			m.ExpectExec("UPDATE blob_user_stats").WillReturnResult(sqlmock.NewResult(0, 0))
		},
		func(m sqlmock.Sqlmock, _ bool) { m.ExpectCommit().WillReturnError(boom) },
	}
	for failing := range steps {
		svc, mock := newMockService(t)
		for step := 0; step <= failing; step++ {
			steps[step](mock, step == failing)
		}
		if _, err := svc.relabelSender(context.Background(), "0xSender", nil); err == nil {
			t.Errorf("step %d: expected an error", failing)
		}
	}
}

func TestFinishRelabel_Errors(t *testing.T) {
	boom := assertiveError("boom")
	for name, expect := range map[string]func(sqlmock.Sqlmock){
		"begin": func(m sqlmock.Sqlmock) { m.ExpectBegin().WillReturnError(boom) },
		"mempool": func(m sqlmock.Sqlmock) {
			m.ExpectBegin()
			m.ExpectExec("UPDATE mempool_blobs").WillReturnError(boom)
		},
		"dequeue": func(m sqlmock.Sqlmock) {
			m.ExpectBegin()
			m.ExpectExec("UPDATE mempool_blobs").WillReturnResult(sqlmock.NewResult(0, 0))
			m.ExpectExec("UPDATE indexer_metadata").WillReturnError(boom)
		},
		"commit": func(m sqlmock.Sqlmock) {
			m.ExpectBegin()
			m.ExpectExec("UPDATE mempool_blobs").WillReturnResult(sqlmock.NewResult(0, 0))
			m.ExpectExec("UPDATE indexer_metadata").WillReturnResult(sqlmock.NewResult(0, 1))
			m.ExpectCommit().WillReturnError(boom)
		},
	} {
		svc, mock := newMockService(t)
		expect(mock)
		if _, err := svc.finishRelabel(context.Background(), testBlobListAddress); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}

func TestRetryOnDeadlock(t *testing.T) {
	deadlock := error(&pq.Error{Code: pgDeadlockDetected})
	run := func(ctx context.Context, results ...error) (int, error) {
		calls := 0
		err := retryOnDeadlock(ctx, func() error {
			calls++
			return results[min(calls, len(results))-1]
		})
		return calls, err
	}
	if calls, err := run(context.Background(), deadlock, nil); calls != 2 || err != nil {
		t.Errorf("deadlock then success: calls=%d err=%v", calls, err)
	}
	if calls, err := run(context.Background(), deadlock); calls != deadlockAttempts || !errors.Is(err, deadlock) {
		t.Errorf("persistent deadlock: calls=%d err=%v", calls, err)
	}
	if calls, err := run(context.Background(), assertiveError("boom")); calls != 1 || err == nil {
		t.Errorf("other error: calls=%d err=%v", calls, err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := run(canceled, deadlock); !errors.Is(err, context.Canceled) {
		t.Errorf("canceled: err=%v", err)
	}
}

// TestInitialize_RelabelsInBackground holds the write lock a relabel needs and
// checks that Initialize, which indexing waits for, returns regardless.
func TestInitialize_RelabelsInBackground(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"schema_version":1,"submission_chain":"eip155-1","addresses":{}}`))
	}))
	t.Cleanup(server.Close)

	svc, mock := newMockService(t)
	svc.ConfigureBlobList(BlobListConfig{Enabled: true, BaseURL: server.URL, RequestTimeout: time.Second})
	waiting, release := make(chan struct{}), make(chan struct{})
	svc.UseWriteLock(func() func() {
		close(waiting)
		<-release
		return func() {}
	})

	mock.ExpectBegin()
	mock.ExpectQuery("SELECT chain_id, source, address").WillReturnRows(sqlmock.NewRows([]string{"address"}))
	mock.ExpectQuery("SELECT COALESCE").WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(int64(-1)))
	mock.ExpectExec("DELETE FROM blob_attribution_claims").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()
	expectPendingRelabels(mock, testBlobListAddress)
	expectSenders(mock, testBlobListAddress)

	if err := svc.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize() error = %v", err)
	}
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("expected the queued relabel to run in the background")
	}
	close(release)
}
