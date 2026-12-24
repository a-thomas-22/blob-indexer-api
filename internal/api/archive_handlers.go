package api

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"go.uber.org/zap"

	"github.com/a-thomas-22/blob-indexer-api/internal/db/models"
	"github.com/a-thomas-22/blob-indexer-api/internal/logger"
)

const (
	queryArchiveAudit = `SELECT value FROM indexer_metadata WHERE chain_id = $1 AND key = $2`
	queryTotalBlobs   = `SELECT total_confirmed_blobs FROM network_blob_stats WHERE chain_id = $1`
)

// ArchiveAuditResponse compares the indexed blobs with the blob archive.
type ArchiveAuditResponse struct {
	ChainID     int    `json:"chain_id"`
	NetworkName string `json:"network_name"`
	// TotalBlobs is every confirmed blob indexed.
	TotalBlobs int64 `json:"total_blobs"`
	// CheckedBlobs is how many have been looked up in the archive so far.
	CheckedBlobs int64 `json:"checked_blobs"`
	// UnverifiableBlobs is how many had no versioned hash when the audit
	// reached them. The count falls as hashes are backfilled and looked up.
	UnverifiableBlobs int64 `json:"unverifiable_blobs"`
	// MissingBlobs is how many looked-up blobs the archive does not list.
	MissingBlobs int                         `json:"missing_blobs"`
	Missing      []models.ArchiveMissingBlob `json:"missing"`
	// NextBlock is the first block not yet audited. The audit runs oldest first.
	NextBlock int64     `json:"next_block"`
	UpdatedAt time.Time `json:"updated_at"`
}

// GetArchiveAudit godoc
// @Summary Get blob archive audit
// @Description Retrieve how many indexed blobs have been looked up in the blob archive, and which ones it does not list. The audit runs oldest first and then follows the chain; missing blobs are looked up again regularly and removed once archived.
// @Tags archive
// @Accept json
// @Produce json
// @Param network query string false "Network name or chain ID (default: first enabled network)"
// @Success 200 {object} Response{data=ArchiveAuditResponse} "Success"
// @Failure 400 {object} Response "Bad request"
// @Failure 404 {object} Response "The network's archive is not audited"
// @Failure 500 {object} Response "Internal server error"
// @Router /archive/audit [get]
func (a *API) GetArchiveAudit(w http.ResponseWriter, r *http.Request) {
	network, err := a.getNetworkFromRequest(r)
	if err != nil {
		a.respondError(w, http.StatusBadRequest, err.Error())
		return
	}

	var value string
	err = a.db.GetContext(r.Context(), &value, queryArchiveAudit, network.ChainID, models.MetadataArchiveAudit)
	if errors.Is(err, sql.ErrNoRows) {
		a.respondError(w, http.StatusNotFound, "No archive audit for this network")
		return
	}
	var state models.ArchiveAuditState
	if err == nil {
		err = json.Unmarshal([]byte(value), &state)
	}
	var total int64
	if err == nil {
		err = a.db.GetContext(r.Context(), &total, queryTotalBlobs, network.ChainID)
	}
	if err != nil {
		logger.Error("Failed to get archive audit", zap.String("network", network.Name), zap.Error(err))
		a.respondError(w, http.StatusInternalServerError, "Failed to get archive audit")
		return
	}

	missing := state.Missing
	if missing == nil {
		missing = []models.ArchiveMissingBlob{}
	}
	setCacheControl(w, networkStatusCacheTTL, networkStatusEdgeTTL)
	a.respondSuccess(w, ArchiveAuditResponse{
		ChainID:           network.ChainID,
		NetworkName:       network.Name,
		TotalBlobs:        total,
		CheckedBlobs:      state.CheckedBlobs,
		UnverifiableBlobs: state.UnverifiableBlobs,
		MissingBlobs:      len(missing),
		Missing:           missing,
		NextBlock:         state.NextBlock,
		UpdatedAt:         state.UpdatedAt,
	})
}
