package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func archiveAuditRequest(value string, stateErr, totalErr error, target string) *httptest.ResponseRecorder {
	a := newTestAPIWithDB(&mockDB{
		getFn: func(_ context.Context, dest any, query string, _ ...any) error {
			switch query {
			case queryArchiveAudit:
				*dest.(*string) = value
				return stateErr
			case queryTotalBlobs:
				*dest.(*int64) = 50
				return totalErr
			}
			return errors.New("unexpected query " + query)
		},
	})
	w := httptest.NewRecorder()
	a.GetArchiveAudit(w, httptest.NewRequest(http.MethodGet, target, http.NoBody))
	return w
}

func TestGetArchiveAudit(t *testing.T) {
	w := archiveAuditRequest(`{"next_block":120,"checked_blobs":40,"unverifiable_blobs":2,
		"missing":[{"block_number":7,"slot":9,"versioned_hash":"0x01"}],"updated_at":"2026-12-23T12:00:00Z"}`, nil, nil, "/")
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	var body struct {
		Data ArchiveAuditResponse `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	got := body.Data
	if got.TotalBlobs != 50 || got.CheckedBlobs != 40 || got.UnverifiableBlobs != 2 || got.NextBlock != 120 ||
		got.MissingBlobs != 1 || got.Missing[0].Slot != 9 || got.UpdatedAt.IsZero() {
		t.Fatalf("unexpected response: %+v", got)
	}
}

func TestGetArchiveAudit_NothingMissingIsAnEmptyList(t *testing.T) {
	w := archiveAuditRequest(`{"missing":null}`, nil, nil, "/")
	if !strings.Contains(w.Body.String(), `"missing":[]`) {
		t.Fatalf("body %s", w.Body)
	}
}

func TestGetArchiveAudit_Errors(t *testing.T) {
	boom := errors.New("boom")
	for name, tc := range map[string]struct {
		value              string
		stateErr, totalErr error
		target             string
		want               int
	}{
		"not audited":     {stateErr: sql.ErrNoRows, target: "/", want: http.StatusNotFound},
		"state query":     {stateErr: boom, target: "/", want: http.StatusInternalServerError},
		"corrupt state":   {value: "{", target: "/", want: http.StatusInternalServerError},
		"total query":     {value: "{}", totalErr: boom, target: "/", want: http.StatusInternalServerError},
		"unknown network": {target: "/?network=nope", want: http.StatusBadRequest},
	} {
		t.Run(name, func(t *testing.T) {
			if w := archiveAuditRequest(tc.value, tc.stateErr, tc.totalErr, tc.target); w.Code != tc.want {
				t.Fatalf("status %d, want %d", w.Code, tc.want)
			}
		})
	}
}
