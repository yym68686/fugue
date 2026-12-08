package workspacefs

import (
	"errors"
	"io/fs"
	"path"
	"strings"
	"time"
)

const (
	MaxReadBytes  = 10 * 1024 * 1024
	MaxWriteBytes = 10 * 1024 * 1024
	MaxTreeEntries = 4096
	MaxPathDepth   = 64

	OpTree   = "tree"
	OpRead   = "read"
	OpWrite  = "write"
	OpMkdir  = "mkdir"
	OpDelete = "delete"

	ErrorCodeProtected     = "protected"
	ErrorCodeNotFound      = "not_found"
	ErrorCodeNotDirectory  = "not_directory"
	ErrorCodeIsDirectory   = "is_directory"
	ErrorCodeParentMissing = "parent_missing"
	ErrorCodeInvalidInput  = "invalid_input"
	ErrorCodeConflict      = "conflict"
	ErrorCodeInternal      = "internal"
)

var (
	ErrProtected     = errors.New("workspace path not accessible")
	ErrNotFound      = errors.New("workspace path not found")
	ErrNotDirectory  = errors.New("workspace path is not a directory")
	ErrIsDirectory   = errors.New("workspace path is a directory")
	ErrParentMissing = errors.New("workspace parent directory missing")
	ErrConflict      = errors.New("workspace path conflict")
)

type HelperRequest struct {
	Operation    string   `json:"operation"`
	RootPath     string   `json:"root_path"`
	RootIsFile   bool     `json:"root_is_file,omitempty"`
	RelativePath string   `json:"relative_path"`
	Reserved     []string `json:"reserved,omitempty"`
	MaxBytes     int64    `json:"max_bytes,omitempty"`
	Mode         uint32   `json:"mode,omitempty"`
	MkdirParents bool     `json:"mkdir_parents,omitempty"`
	Recursive    bool     `json:"recursive,omitempty"`
	DataLength   int64    `json:"data_length,omitempty"`
}

type TreeEntry struct {
	Name        string    `json:"name"`
	Relative    string    `json:"relative"`
	Kind        string    `json:"kind"`
	Size        int64     `json:"size"`
	Mode        uint32    `json:"mode"`
	ModifiedAt  time.Time `json:"modified_at"`
	HasChildren bool      `json:"has_children"`
}

type HelperResponse struct {
	OK          bool        `json:"ok"`
	ErrorCode   string      `json:"error_code,omitempty"`
	Error       string      `json:"error,omitempty"`
	Entries     []TreeEntry `json:"entries,omitempty"`
	Size        int64       `json:"size,omitempty"`
	Mode        uint32      `json:"mode,omitempty"`
	ModifiedAt  time.Time   `json:"modified_at,omitempty"`
	ContentLen  int64       `json:"content_len,omitempty"`
	Truncated   bool        `json:"truncated,omitempty"`
	Deleted     bool        `json:"deleted,omitempty"`
}

// BusinessRelativePath rejects aliases and protected components before the
// request reaches the kernel. The caller supplies its platform-owned list of
// reserved components; refusing symlinks does not secure mixed-content roots.
func BusinessRelativePath(name string, reserved []string) bool {
	if !fs.ValidPath(name) || strings.ContainsRune(name, 0) || strings.ContainsRune(name, '\\') {
		return false
	}
	if strings.Count(name, "/") >= MaxPathDepth {
		return false
	}
	for _, component := range strings.Split(name, "/") {
		for _, denied := range reserved {
			if denied != "" && component == denied {
				return false
			}
		}
	}
	return true
}

func ValidMountRoot(root string) bool {
	if root == "" || strings.ContainsAny(root, "\x00\\") || !strings.HasPrefix(root, "/") {
		return false
	}
	cleaned := path.Clean(root)
	if cleaned != root || cleaned == "/" {
		return false
	}
	return fs.ValidPath(strings.TrimPrefix(cleaned, "/"))
}
