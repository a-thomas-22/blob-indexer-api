package models

import "time"

// MetadataArchiveAudit holds the blob archive audit's progress as JSON: an
// ArchiveAuditState. One value rather than a key per field, so the position
// and the counts that belong to it can never be saved apart.
const MetadataArchiveAudit = "archive_audit"

// ArchiveAuditState is how far the archive audit has compared indexed blobs
// with the blob archive, and what it found.
type ArchiveAuditState struct {
	// NextBlock is the first block not yet audited.
	NextBlock int64 `json:"next_block"`
	// CheckedBlobs counts blobs looked up in the archive, found or not.
	CheckedBlobs int64 `json:"checked_blobs"`
	// UnverifiableBlobs counts blobs that had no versioned hash when the audit
	// reached them and have not been looked up since.
	UnverifiableBlobs int64 `json:"unverifiable_blobs"`
	// UnverifiableThrough is the last block with such a blob. Zero alongside a
	// count means the progress predates this field.
	UnverifiableThrough int64 `json:"unverifiable_through,omitempty"`
	// RevisitedThrough is how far the second pass, which looks those blobs up
	// once their hashes are filled in, has got towards UnverifiableThrough.
	RevisitedThrough int64 `json:"revisited_through,omitempty"`
	// Missing lists every blob the archive does not hold. Entries are looked
	// up again regularly and removed once the archive has them.
	Missing []ArchiveMissingBlob `json:"missing"`
	// UpdatedAt is when the archive last answered the audit.
	UpdatedAt time.Time `json:"updated_at"`
}

// ArchiveMissingBlob identifies one blob the archive does not hold.
type ArchiveMissingBlob struct {
	BlockNumber   int64  `json:"block_number"`
	Slot          uint64 `json:"slot"`
	VersionedHash string `json:"versioned_hash"`
}
