package main

import (
	"errors"
	"fmt"
	"io/fs"
	"syscall"
)

// Error classes of the helper. Each class maps to one exit code so the worker
// can tell "the archive tried to escape" from "the user's workspace is full"
// without parsing the human-readable message.
var (
	// ErrUsage is a malformed command line.
	ErrUsage = errors.New("invalid request")
	// ErrInvalidPath is a path that is not a clean workspace-relative path, or
	// an existing path component that is a symbolic link or not a directory.
	ErrInvalidPath = errors.New("invalid path")
	// ErrUnsafeArchivePath is an archive entry that is absolute or carries a
	// parent reference.
	ErrUnsafeArchivePath = errors.New("unsafe archive path")
	// ErrInvalidArchive is a stream that is not a readable tar archive.
	ErrInvalidArchive = errors.New("invalid archive")
	// ErrUnsupportedEntry is a non-regular archive entry (symbolic link, hard
	// link, device node, FIFO) or a file operation on something that is not a
	// regular file.
	ErrUnsupportedEntry = errors.New("unsupported entry")
	// ErrNotRegular is a read or write aimed at something other than a regular
	// file.
	ErrNotRegular = errors.New("not a regular file")
	// ErrLimitExceeded is an archive that exceeds the unpack limits.
	ErrLimitExceeded = errors.New("unpack limit exceeded")
	// ErrDuplicatePath is an archive that names the same path twice.
	ErrDuplicatePath = errors.New("duplicate archive path")
	// ErrConflict is an archive that uses one path as both a file and a
	// directory.
	ErrConflict = errors.New("path conflict")
	// ErrPathExists is an unpack target that already exists.
	ErrPathExists = errors.New("target path already exists")
	// ErrResourceExceeded is a write the workspace refused because the user's
	// quota or the disk is full.
	ErrResourceExceeded = errors.New("workspace resource limit exceeded")
	// ErrNotFound is a requested path that does not exist.
	ErrNotFound = errors.New("path not found")
	// ErrContentMismatch is a staged stream whose length or SHA-256 differs
	// from the values the import declared. Nothing was published.
	ErrContentMismatch = errors.New("content mismatch")
)

// Exit codes of the helper process.
const (
	exitOK          = 0
	exitUsage       = 2
	exitInvalidPath = 3
	exitUnsupported = 4
	exitLimit       = 5
	exitConflict    = 6
	exitResource    = 7
	exitIO          = 8
	exitNotFound    = 9
	exitMismatch    = 10
)

// exitCode maps an error to the process exit code.
func exitCode(err error) int {
	switch {
	case err == nil:
		return exitOK
	case errors.Is(err, ErrUsage):
		return exitUsage
	case errors.Is(err, ErrInvalidPath), errors.Is(err, ErrUnsafeArchivePath), errors.Is(err, ErrInvalidArchive):
		return exitInvalidPath
	case errors.Is(err, ErrUnsupportedEntry), errors.Is(err, ErrNotRegular):
		return exitUnsupported
	case errors.Is(err, ErrLimitExceeded):
		return exitLimit
	case errors.Is(err, ErrDuplicatePath), errors.Is(err, ErrConflict), errors.Is(err, ErrPathExists):
		return exitConflict
	case errors.Is(err, ErrResourceExceeded):
		return exitResource
	case errors.Is(err, ErrNotFound):
		return exitNotFound
	case errors.Is(err, ErrContentMismatch):
		return exitMismatch
	default:
		return exitIO
	}
}

// writeError turns a filesystem write failure into a class the worker can act
// on. A quota or a full disk is a user-facing resource outcome, not a helper
// fault, so it gets its own class.
func writeError(op, path string, err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, syscall.ENOSPC), errors.Is(err, syscall.EDQUOT):
		return fmt.Errorf("%w: %s %s: %v", ErrResourceExceeded, op, path, err)
	case errors.Is(err, fs.ErrExist):
		return fmt.Errorf("%w: %s", ErrPathExists, path)
	case errors.Is(err, fs.ErrNotExist):
		return fmt.Errorf("%w: %s", ErrNotFound, path)
	default:
		return fmt.Errorf("%s %s: %w", op, path, err)
	}
}
