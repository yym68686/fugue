//go:build linux

package workspacefs

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// ServeOnce executes a single typed HelperRequest from in and writes a JSON
// HelperResponse line (followed by raw file bytes for OpRead) to out.
// No shell commands or arbitrary paths are executed.
func ServeOnce(in io.Reader, out io.Writer) error {
	reader := bufio.NewReader(in)
	headerLine, err := reader.ReadBytes('\n')
	if err != nil {
		return writeErrorResponse(out, ErrorCodeInvalidInput, "failed to read request header")
	}
	var req HelperRequest
	dec := json.NewDecoder(strings.NewReader(string(headerLine)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		return writeErrorResponse(out, ErrorCodeInvalidInput, "invalid request header")
	}
	if !ValidMountRoot(req.RootPath) {
		return writeErrorResponse(out, ErrorCodeProtected, "invalid business mount root")
	}
	if !BusinessRelativePath(req.RelativePath, req.Reserved) {
		return writeErrorResponse(out, ErrorCodeProtected, "protected or invalid path")
	}

	switch req.Operation {
	case OpTree:
		if req.RootIsFile {
			return writeErrorResponse(out, ErrorCodeNotDirectory, "path must reference a directory")
		}
		root, err := OpenMountRoot(req.RootPath)
		if err != nil {
			return writeMappedError(out, err)
		}
		defer root.Close()
		entries, err := ListDir(root, req.RelativePath, req.Reserved)
		if err != nil {
			return writeMappedError(out, err)
		}
		return writeJSONResponse(out, HelperResponse{OK: true, Entries: entries})

	case OpRead:
		if req.MaxBytes < 1 || req.MaxBytes > MaxReadBytes {
			return writeErrorResponse(out, ErrorCodeInvalidInput, "invalid max_bytes")
		}
		var data []byte
		var size int64
		var mode uint32
		var modTime time.Time
		if req.RootIsFile {
			if req.RelativePath != "." {
				return writeErrorResponse(out, ErrorCodeProtected, "invalid direct file path")
			}
			b, fi, err := ReadDirectFile(req.RootPath, req.MaxBytes)
			if err != nil {
				return writeMappedError(out, err)
			}
			data = b
			size = fi.Size()
			mode = uint32(fi.Mode().Perm())
			modTime = fi.ModTime().UTC()
		} else {
			root, err := OpenMountRoot(req.RootPath)
			if err != nil {
				return writeMappedError(out, err)
			}
			defer root.Close()
			b, fi, err := ReadFile(root, req.RelativePath, req.MaxBytes, req.Reserved)
			if err != nil {
				return writeMappedError(out, err)
			}
			data = b
			size = fi.Size()
			mode = uint32(fi.Mode().Perm())
			modTime = fi.ModTime().UTC()
		}
		if err := writeJSONResponse(out, HelperResponse{
			OK:         true,
			Size:       size,
			Mode:       mode,
			ModifiedAt: modTime,
			ContentLen: int64(len(data)),
			Truncated:  size > req.MaxBytes,
		}); err != nil {
			return err
		}
		if len(data) > 0 {
			_, err = out.Write(data)
			return err
		}
		return nil

	case OpWrite:
		if req.DataLength < 0 || req.DataLength > MaxWriteBytes {
			return writeErrorResponse(out, ErrorCodeInvalidInput, "invalid write payload size")
		}
		payload := make([]byte, req.DataLength)
		if req.DataLength > 0 {
			if _, err := io.ReadFull(reader, payload); err != nil {
				return writeErrorResponse(out, ErrorCodeInvalidInput, "truncated write payload")
			}
		}
		var entry TreeEntry
		if req.RootIsFile {
			if req.RelativePath != "." {
				return writeErrorResponse(out, ErrorCodeProtected, "invalid direct file path")
			}
			entry, err = WriteDirectFile(req.RootPath, payload, req.Mode)
		} else {
			root, openErr := OpenMountRoot(req.RootPath)
			if openErr != nil {
				return writeMappedError(out, openErr)
			}
			defer root.Close()
			entry, err = WriteFile(root, req.RelativePath, payload, req.Mode, req.MkdirParents, req.Reserved)
		}
		if err != nil {
			return writeMappedError(out, err)
		}
		return writeJSONResponse(out, HelperResponse{
			OK:         true,
			Size:       entry.Size,
			Mode:       entry.Mode,
			ModifiedAt: entry.ModifiedAt,
		})

	case OpMkdir:
		if req.RootIsFile {
			return writeErrorResponse(out, ErrorCodeNotDirectory, "cannot create directory under file mount")
		}
		root, err := OpenMountRoot(req.RootPath)
		if err != nil {
			return writeMappedError(out, err)
		}
		defer root.Close()
		entry, err := CreateDir(root, req.RelativePath, req.Mode, req.MkdirParents, req.Reserved)
		if err != nil {
			return writeMappedError(out, err)
		}
		return writeJSONResponse(out, HelperResponse{
			OK:         true,
			Size:       entry.Size,
			Mode:       entry.Mode,
			ModifiedAt: entry.ModifiedAt,
		})

	case OpDelete:
		if req.RootIsFile {
			return writeErrorResponse(out, ErrorCodeProtected, "cannot delete mounted file root")
		}
		root, err := OpenMountRoot(req.RootPath)
		if err != nil {
			return writeMappedError(out, err)
		}
		defer root.Close()
		if err := DeletePath(root, req.RelativePath, req.Recursive, req.Reserved); err != nil {
			return writeMappedError(out, err)
		}
		return writeJSONResponse(out, HelperResponse{
			OK:      true,
			Deleted: true,
		})

	default:
		return writeErrorResponse(out, ErrorCodeInvalidInput, "unsupported operation")
	}
}

func writeMappedError(out io.Writer, err error) error {
	switch {
	case errors.Is(err, ErrIsDirectory):
		return writeErrorResponse(out, ErrorCodeIsDirectory, "path must reference a file")
	case errors.Is(err, ErrNotDirectory):
		return writeErrorResponse(out, ErrorCodeNotDirectory, "path must reference a directory")
	case errors.Is(err, ErrNotFound):
		return writeErrorResponse(out, ErrorCodeNotFound, "path not found")
	case errors.Is(err, ErrProtected):
		return writeErrorResponse(out, ErrorCodeProtected, "protected filesystem path")
	case errors.Is(err, ErrParentMissing):
		return writeErrorResponse(out, ErrorCodeParentMissing, "parent directory does not exist")
	case errors.Is(err, ErrConflict):
		return writeErrorResponse(out, ErrorCodeConflict, "filesystem path conflict")
	default:
		return writeErrorResponse(out, ErrorCodeInternal, fmt.Sprintf("filesystem operation failed: %v", err))
	}
}

func writeErrorResponse(out io.Writer, code, msg string) error {
	return writeJSONResponse(out, HelperResponse{
		OK:        false,
		ErrorCode: code,
		Error:     msg,
	})
}

func writeJSONResponse(out io.Writer, resp HelperResponse) error {
	raw, err := json.Marshal(resp)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	_, err = out.Write(raw)
	return err
}
