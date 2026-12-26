package attribution

import (
	"context"
	"database/sql/driver"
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
	updated int64
	last    bool
}

func boundsRow(last bool) *sqlmock.Rows {
	through := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	next := any(through.Add(time.Hour))
	if last {
		next = nil
	}
	return sqlmock.NewRows([]string{"through", "next"}).AddRow(through, next)
}

func expectRelabelPage(mock sqlmock.Sqlmock, sender string, page relabelPageRows, names []string, from, to []int64) {
	through := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	mock.ExpectBegin()
	mock.ExpectExec("SET LOCAL blob_indexer.relabeling").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectQuery("WITH page AS").
		WithArgs(1, sender, sqlmock.AnyArg(), sqlmock.AnyArg(), relabelPageSpan).
		WillReturnRows(boundsRow(page.last))
	mock.ExpectExec("UPDATE blobs b").
		WithArgs(1, sender, sqlmock.AnyArg(), through, pq.Array(names), pq.Array(from), pq.Array(to)).
		WillReturnResult(sqlmock.NewResult(0, page.updated))
	mock.ExpectExec("SELECT blob_chart_rollups_refresh").
		WithArgs(1, sender, sqlmock.AnyArg(), through, sqlmock.AnyArg(), page.updated > 0).
		WillReturnResult(sqlmock.NewResult(0, 3))
	if page.last {
		mock.ExpectExec("UPDATE blob_user_stats").
			WithArgs(1, sender, pq.Array(from), pq.Array(to)).
			WillReturnResult(sqlmock.NewResult(0, 1))
	}
	mock.ExpectCommit()
}

func expectRelabelMempool(mock sqlmock.Sqlmock, updated int64, addresses, names []string) {
	mock.ExpectBegin()
	mock.ExpectQuery("FROM indexed_blocks").WithArgs(1, models.MetadataCurrentChainHead).
		WillReturnRows(sqlmock.NewRows([]string{"head"}).AddRow(200))
	mock.ExpectExec("UPDATE mempool_blobs").
		WithArgs(1, pq.Array(addresses), pq.Array(names)).
		WillReturnResult(sqlmock.NewResult(0, updated))
	mock.ExpectCommit()
}

func expectDequeueRelabel(mock sqlmock.Sqlmock, address string) {
	mock.ExpectExec("UPDATE indexer_metadata").
		WithArgs(1, models.MetadataBlobListRelabelPending, address).
		WillReturnResult(sqlmock.NewResult(0, 1))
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

	t.Run("claims never loaded", func(t *testing.T) {
		svc, _ := newMockService(t)
		if err := svc.relabelPending(ctx); err != nil {
			t.Fatalf("relabelPending() queried without claims: %v", err)
		}
	})

	t.Run("nothing queued", func(t *testing.T) {
		svc, mock := newMockService(t)
		svc.setClaims(nil)
		expectPendingRelabels(mock)
		if err := svc.relabelPending(ctx); err != nil {
			t.Fatalf("relabelPending() error = %v", err)
		}
	})

	t.Run("queue unreadable", func(t *testing.T) {
		svc, mock := newMockService(t)
		svc.setClaims(nil)
		mock.ExpectQuery("SELECT jsonb_array_elements_text").WillReturnError(assertiveError("boom"))
		if err := svc.relabelPending(ctx); err == nil {
			t.Fatal("expected an error")
		}
	})

	t.Run("pages under the write lock", func(t *testing.T) {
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
		expectRelabelMempool(mock, 0, []string{testBlobListAddress}, []string{"Base"})
		expectSenders(mock, testBlobListAddress, "0xSender")
		expectRelabelPage(mock, "0xSender", relabelPageRows{updated: 3}, names, from, openWindow)
		expectRelabelPage(mock, "0xSender", relabelPageRows{}, names, from, openWindow)
		expectRelabelPage(mock, "0xSender", relabelPageRows{updated: 1, last: true}, names, from, openWindow)
		expectDequeueRelabel(mock, testBlobListAddress)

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
		svc.setClaims(nil)
		expectPendingRelabels(mock, testBlobListAddress, secondTestAddress)
		expectRelabelMempool(mock, 0, []string{testBlobListAddress, secondTestAddress}, []string{"", ""})
		mock.ExpectQuery("SELECT from_address").WithArgs(1, testBlobListAddress).WillReturnError(assertiveError("boom"))
		expectSenders(mock, secondTestAddress)
		expectDequeueRelabel(mock, secondTestAddress)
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
		svc.setClaims(nil)
		canceled, cancel := context.WithCancel(ctx)
		locks := 0
		svc.UseWriteLock(func() func() {
			locks++
			if locks == 2 {
				return cancel
			}
			return func() {}
		})
		expectPendingRelabels(mock, testBlobListAddress)
		expectRelabelMempool(mock, 0, []string{testBlobListAddress}, []string{""})
		expectSenders(mock, testBlobListAddress, "0xSender")
		expectRelabelPage(mock, "0xSender", relabelPageRows{updated: 2}, []string{}, []int64{}, []int64{})
		if err := svc.relabelPending(canceled); !errors.Is(err, context.Canceled) {
			t.Fatalf("relabelPending() error = %v, want context.Canceled", err)
		}
	})
}

func TestRelabelPage_Errors(t *testing.T) {
	boom := assertiveError("boom")
	ok := sqlmock.NewResult(0, 0)
	steps := []func(m sqlmock.Sqlmock, fail bool){
		func(m sqlmock.Sqlmock, fail bool) {
			if e := m.ExpectBegin(); fail {
				e.WillReturnError(boom)
			}
		},
		expectExecOrFail("SET LOCAL", ok, boom),
		func(m sqlmock.Sqlmock, fail bool) {
			if e := m.ExpectQuery("WITH page AS"); fail {
				e.WillReturnError(boom)
			} else {
				e.WillReturnRows(boundsRow(true))
			}
		},
		expectExecOrFail("UPDATE blobs b", ok, boom),
		expectExecOrFail("SELECT blob_chart_rollups_refresh", ok, boom),
		expectExecOrFail("UPDATE blob_user_stats", ok, boom),
		func(m sqlmock.Sqlmock, _ bool) { m.ExpectCommit().WillReturnError(boom) },
	}
	assertEachStepFails(t, steps, boom, func(svc *Service) error {
		_, err := svc.relabelSender(context.Background(), "0xSender", nil)
		return err
	})
}

func TestRelabelMempool_Errors(t *testing.T) {
	boom := assertiveError("boom")
	steps := []func(m sqlmock.Sqlmock, fail bool){
		func(m sqlmock.Sqlmock, fail bool) {
			if e := m.ExpectBegin(); fail {
				e.WillReturnError(boom)
			}
		},
		func(m sqlmock.Sqlmock, fail bool) {
			if e := m.ExpectQuery("FROM indexed_blocks"); fail {
				e.WillReturnError(boom)
			} else {
				e.WillReturnRows(sqlmock.NewRows([]string{"head"}).AddRow(5))
			}
		},
		expectExecOrFail("UPDATE mempool_blobs", sqlmock.NewResult(0, 0), boom),
		func(m sqlmock.Sqlmock, _ bool) { m.ExpectCommit().WillReturnError(boom) },
	}
	assertEachStepFails(t, steps, boom, func(svc *Service) error {
		_, err := svc.relabelMempool(context.Background(), []string{testBlobListAddress})
		return err
	})
}

func expectExecOrFail(query string, ok driver.Result, failure error) func(sqlmock.Sqlmock, bool) {
	return func(m sqlmock.Sqlmock, fail bool) {
		if e := m.ExpectExec(query); fail {
			e.WillReturnError(failure)
		} else {
			e.WillReturnResult(ok)
		}
	}
}

// assertEachStepFails fails each statement in turn and checks that run reports
// that failure and nothing runs after it.
func assertEachStepFails(t *testing.T, steps []func(sqlmock.Sqlmock, bool), want error, run func(*Service) error) {
	t.Helper()
	for failing := range steps {
		svc, mock := newMockService(t)
		for step := 0; step <= failing; step++ {
			steps[step](mock, step == failing)
		}
		if failing > 0 && failing < len(steps)-1 {
			mock.ExpectRollback()
		}
		if err := run(svc); !errors.Is(err, want) {
			t.Errorf("step %d: error = %v, want %v", failing, err, want)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Errorf("step %d: %v", failing, err)
		}
	}
}

func TestRelabelAddress_RetriesDequeueOnDeadlock(t *testing.T) {
	svc, mock := newMockService(t)
	expectSenders(mock, testBlobListAddress)
	mock.ExpectExec("UPDATE indexer_metadata").WillReturnError(&pq.Error{Code: "40P01"})
	expectDequeueRelabel(mock, testBlobListAddress)
	if _, err := svc.relabelAddress(context.Background(), testBlobListAddress); err != nil {
		t.Fatalf("relabelAddress() error = %v; a deadlock must not restart the walk", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestRelabelMempool_KeepsNamesWithoutAHead(t *testing.T) {
	svc, mock := newMockService(t)
	mock.ExpectBegin()
	mock.ExpectQuery("FROM indexed_blocks").WillReturnRows(sqlmock.NewRows([]string{"head"}).AddRow(-1))
	mock.ExpectRollback()
	if _, err := svc.relabelMempool(context.Background(), []string{testBlobListAddress}); err != nil {
		t.Fatalf("relabelMempool() error = %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// A failed relabel must be retried without waiting for the next fetch, or at
// all when there is none.
func TestStartBlobListRefresh_RetriesFailedRelabel(t *testing.T) {
	for name, interval := range map[string]time.Duration{"with interval": time.Hour, "without interval": 0} {
		t.Run(name, func(t *testing.T) {
			svc, mock := newMockService(t)
			svc.ConfigureBlobList(BlobListConfig{Enabled: true, RefreshInterval: interval})
			svc.relabelRetry = time.Millisecond
			svc.setClaims(nil)
			mock.ExpectQuery("SELECT jsonb_array_elements_text").WillReturnError(assertiveError("boom"))
			expectPendingRelabels(mock, testBlobListAddress)
			expectRelabelMempool(mock, 0, []string{testBlobListAddress}, []string{""})
			expectSenders(mock, testBlobListAddress)
			expectDequeueRelabel(mock, testBlobListAddress)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			svc.startBlobListRefresh(ctx)
			deadline := time.Now().Add(5 * time.Second)
			for mock.ExpectationsWereMet() != nil && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			cancel()
			svc.Wait()
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("relabel not retried: %v", err)
			}
			if svc.refreshing {
				t.Fatal("still marked as running after it stopped")
			}
		})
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

func expectStoredClaims(mock sqlmock.Sqlmock, head int64, names ...string) {
	rows := sqlmock.NewRows([]string{"address", "name", "status", "valid_from_block"})
	for _, name := range names {
		rows.AddRow(testBlobListAddress, name, claimStatusActive, 100)
	}
	mock.ExpectQuery("SELECT chain_id, source, address").WithArgs(1, blobListSource).WillReturnRows(rows)
	mock.ExpectQuery("SELECT COALESCE").WithArgs(1).WillReturnRows(sqlmock.NewRows([]string{"max"}).AddRow(head))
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
	// Publishing the stored and the fetched claims takes the lock twice, the
	// pending blobs once. The fourth is the first page.
	locks := 0
	waiting, release := make(chan struct{}), make(chan struct{})
	svc.UseWriteLock(func() func() {
		locks++
		if locks == 4 {
			close(waiting)
			<-release
		}
		return func() {}
	})

	expectStoredClaims(mock, -1)
	mock.ExpectBegin()
	expectStoredClaims(mock, -1)
	mock.ExpectExec("DELETE FROM blob_attribution_claims").WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()
	expectPendingRelabels(mock, testBlobListAddress)
	expectRelabelMempool(mock, 0, []string{testBlobListAddress}, []string{""})
	expectSenders(mock, testBlobListAddress, "0xSender")
	expectRelabelPage(mock, "0xSender", relabelPageRows{updated: 1, last: true}, []string{}, []int64{}, []int64{})
	expectDequeueRelabel(mock, testBlobListAddress)

	if err := svc.Initialize(context.Background()); err != nil {
		t.Fatalf("Initialize() error = %v", err)
	}
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("expected the queued relabel to run in the background")
	}
	close(release)
	svc.Wait()
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// TestInitialize_FallsBackToStoredClaims covers a restart while the artifact
// is unreachable: names must still resolve and the queue must still drain.
func TestInitialize_FallsBackToStoredClaims(t *testing.T) {
	for name, status := range map[string]int{"error": http.StatusBadGateway, "missing": http.StatusNotFound} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
			}))
			t.Cleanup(server.Close)
			svc, mock := newMockService(t)
			svc.ConfigureBlobList(BlobListConfig{Enabled: true, BaseURL: server.URL, RequestTimeout: time.Second})
			expectStoredClaims(mock, 200, "Base")
			expectPendingRelabels(mock, testBlobListAddress)
			expectRelabelMempool(mock, 0, []string{testBlobListAddress}, []string{"Base"})
			expectSenders(mock, testBlobListAddress)
			expectDequeueRelabel(mock, testBlobListAddress)

			if err := svc.Initialize(context.Background()); err != nil {
				t.Fatalf("Initialize() error = %v", err)
			}
			if got := svc.GetUserAttributionForBlock(testBlobListAddress, 150); got != "Base" {
				t.Fatalf("label = %q, want Base", got)
			}
			svc.Wait()
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}

	t.Run("database unreadable", func(t *testing.T) {
		svc, mock := newMockService(t)
		svc.ConfigureBlobList(BlobListConfig{Enabled: true, BaseURL: "http://127.0.0.1:0", RequestTimeout: time.Second})
		boom := assertiveError("boom")
		mock.ExpectQuery("SELECT chain_id, source, address").WillReturnError(boom)
		if err := svc.Initialize(context.Background()); !errors.Is(err, boom) {
			t.Fatalf("Initialize() error = %v; indexing must not start without claims", err)
		}
	})

	t.Run("head unreadable", func(t *testing.T) {
		svc, mock := newMockService(t)
		mock.ExpectQuery("SELECT chain_id, source, address").WillReturnRows(sqlmock.NewRows([]string{"address"}))
		mock.ExpectQuery("SELECT COALESCE").WillReturnError(assertiveError("boom"))
		if err := svc.loadStoredClaims(context.Background()); err == nil {
			t.Fatal("expected an error")
		}
	})
}
