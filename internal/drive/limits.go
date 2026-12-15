package drive

import "errors"

const (
	MaxMetadataKeys         = 16
	MaxFileBytes      int64 = 500_000_000
	WorkspaceMaxBytes int64 = 500_000_000_000
	WorkspaceMaxFiles int64 = 100_000

	keptOldVersions = 10
)

const (
	retentionInterval   = `interval '30 days'`
	uploadGraceInterval = `interval '24 hours'`
)

var (
	ErrMetadataTooManyKeys = errors.New("metadata must have at most 16 keys")
	ErrDriveNotFound       = errors.New("drive not found")
	ErrDriveBound          = errors.New("the drive is bound to a Session; remove its Session bindings first")
	ErrNotFound            = errors.New("drive version not found")
	ErrRedactCurrent       = errors.New("the current version cannot be redacted; overwrite or delete the file first")
	ErrCursorExpired       = errors.New("drive change cursor expired")
	ErrContentHashMismatch = errors.New("drive content does not match its expected hash")
	ErrContentTooLarge     = errors.New("drive content exceeds the per-file limit")
)

type ContentMissingError struct {
	MissingSHA256 []string
}

func (e *ContentMissingError) Error() string { return "drive content missing" }

type CommitRejectedError struct {
	Index  int
	Path   string
	Result ChangeResult
}

func (e *CommitRejectedError) Error() string {
	return "drive commit rejected: " + string(e.Result.Reason)
}
