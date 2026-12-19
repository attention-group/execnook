package main

import (
	"fmt"
	"io"
	"io/fs"
	"os"
)

// readWorkspaceFile streams one regular file of the workspace to stdout. Every
// directory on the way and the file itself must be a real entry: a symbolic
// link is rejected rather than followed, and only regular files are readable.
func readWorkspaceFile(root *os.Root, rel string, stdout io.Writer) (int64, error) {
	if _, err := ensureParents(root, rel, false); err != nil {
		return 0, err
	}
	info, exists, err := lstatOrAbsent(root, rel)
	if err != nil {
		return 0, err
	}
	if !exists {
		return 0, fmt.Errorf("%w: %s", ErrNotFound, rel)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return 0, fmt.Errorf("%w: %s is a symbolic link", ErrInvalidPath, rel)
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("%w: %s is %s", ErrNotRegular, rel, describeMode(info.Mode()))
	}

	file, err := root.Open(rel)
	if err != nil {
		return 0, fmt.Errorf("open %s: %w", rel, err)
	}
	defer file.Close()
	// Re-check on the opened descriptor: the path was already validated, and
	// this closes the gap between the metadata check and the open.
	opened, err := file.Stat()
	if err != nil {
		return 0, fmt.Errorf("inspect %s: %w", rel, err)
	}
	if !opened.Mode().IsRegular() {
		return 0, fmt.Errorf("%w: %s is %s", ErrNotRegular, rel, describeMode(opened.Mode()))
	}

	written, err := io.Copy(stdout, file)
	if err != nil {
		return written, fmt.Errorf("read %s: %w", rel, err)
	}
	return written, nil
}

// writeWorkspaceFile replaces (or creates) one regular file from stdin. Missing
// parent directories are created; an existing target must be a regular file so
// a symbolic link or directory is never overwritten. A new file whose write
// fails is removed again.
func writeWorkspaceFile(root *os.Root, rel string, stdin io.Reader) (int64, error) {
	createdParents, err := ensureParents(root, rel, true)
	if err != nil {
		return 0, err
	}
	info, exists, err := lstatOrAbsent(root, rel)
	if err != nil {
		removeCreatedDirs(root, createdParents)
		return 0, err
	}
	if exists {
		if info.Mode()&os.ModeSymlink != 0 {
			removeCreatedDirs(root, createdParents)
			return 0, fmt.Errorf("%w: %s is a symbolic link", ErrInvalidPath, rel)
		}
		if !info.Mode().IsRegular() {
			removeCreatedDirs(root, createdParents)
			return 0, fmt.Errorf("%w: %s is %s", ErrNotRegular, rel, describeMode(info.Mode()))
		}
	}

	flags := os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	if !exists {
		// O_EXCL makes the create fail instead of replacing a file that
		// appeared after the inspection above.
		flags |= os.O_EXCL
	}
	file, err := root.OpenFile(rel, flags, 0o644)
	if err != nil {
		removeCreatedDirs(root, createdParents)
		return 0, writeError("open", rel, err)
	}

	written, copyErr := io.Copy(file, stdin)
	if copyErr != nil {
		_ = file.Close()
		discard := !exists
		if discard {
			_ = root.Remove(rel)
		}
		removeCreatedDirs(root, createdParents)
		return written, writeError("write", rel, copyErr)
	}
	if err := file.Close(); err != nil {
		if !exists {
			_ = root.Remove(rel)
		}
		removeCreatedDirs(root, createdParents)
		return written, writeError("close", rel, err)
	}
	return written, nil
}

// describeMode names the kind of a non-regular entry for diagnostics.
func describeMode(mode fs.FileMode) string {
	switch {
	case mode&os.ModeSymlink != 0:
		return "a symbolic link"
	case mode.IsDir():
		return "a directory"
	case mode&os.ModeNamedPipe != 0:
		return "a FIFO"
	case mode&os.ModeSocket != 0:
		return "a socket"
	case mode&os.ModeDevice != 0:
		return "a device"
	case mode&os.ModeCharDevice != 0:
		return "a character device"
	default:
		return "not a regular file"
	}
}
