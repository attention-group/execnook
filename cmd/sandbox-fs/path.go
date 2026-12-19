package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"unicode/utf8"
)

// Path bounds. A workspace-relative path is short enough for any reasonable
// project tree, and each component fits the POSIX NAME_MAX of the filesystems a
// node may use.
const (
	maxPathBytes      = 1024
	maxComponentBytes = 255
)

// cleanRelativePath validates a workspace-relative POSIX path and returns its
// canonical spelling. It refuses absolute paths, parent references, backslashes
// (a separator on other systems and never used by this protocol), empty
// components, control characters and over-long names. "." components and a
// redundant "./" prefix are ignored; the workspace root itself is spelled "".
func cleanRelativePath(raw string) (string, error) {
	if raw == "" {
		return "", fmt.Errorf("%w: the path is empty", ErrInvalidPath)
	}
	if !utf8.ValidString(raw) {
		return "", fmt.Errorf("%w: the path is not valid UTF-8", ErrInvalidPath)
	}
	if strings.ContainsAny(raw, "\\\x00") {
		return "", fmt.Errorf("%w: the path contains a backslash or NUL byte", ErrInvalidPath)
	}
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("%w: %q is absolute; paths are relative to /workspace", ErrInvalidPath, raw)
	}
	parts := strings.Split(raw, "/")
	cleaned := make([]string, 0, len(parts))
	for _, part := range parts {
		switch part {
		case "":
			return "", fmt.Errorf("%w: %q has an empty path component", ErrInvalidPath, raw)
		case ".":
			continue
		case "..":
			return "", fmt.Errorf("%w: %q escapes the workspace", ErrInvalidPath, raw)
		}
		if len(part) > maxComponentBytes {
			return "", fmt.Errorf("%w: %q has a component longer than %d bytes", ErrInvalidPath, raw, maxComponentBytes)
		}
		for i := 0; i < len(part); i++ {
			if part[i] < 0x20 || part[i] == 0x7f {
				return "", fmt.Errorf("%w: %q contains a control character", ErrInvalidPath, raw)
			}
		}
		cleaned = append(cleaned, part)
	}
	joined := strings.Join(cleaned, "/")
	if len(joined) > maxPathBytes {
		return "", fmt.Errorf("%w: the path is longer than %d bytes", ErrInvalidPath, maxPathBytes)
	}
	return joined, nil
}

// cleanRequestPath is cleanRelativePath for a path named on the command line:
// the workspace root itself is not a file the helper operates on.
func cleanRequestPath(raw string) (string, error) {
	cleaned, err := cleanRelativePath(raw)
	if err != nil {
		return "", err
	}
	if cleaned == "" {
		return "", fmt.Errorf("%w: the workspace root is not a file path", ErrInvalidPath)
	}
	return cleaned, nil
}

// lstatOrAbsent reports the entry at rel without following a final symbolic
// link. exists is false when the path is simply absent.
func lstatOrAbsent(root *os.Root, rel string) (info fs.FileInfo, exists bool, err error) {
	info, err = root.Lstat(rel)
	if err == nil {
		return info, true, nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	return nil, false, fmt.Errorf("inspect %s: %w", rel, err)
}

// ensureParents walks every directory above rel, one component at a time. Any
// existing component must be a real directory: a symbolic link, even one that
// points inside the workspace, is rejected instead of followed. Missing
// components are created when create is true; the returned slice lists them in
// creation order so a failed operation can remove exactly what it added.
func ensureParents(root *os.Root, rel string, create bool) ([]string, error) {
	parts := strings.Split(rel, "/")
	if len(parts) < 2 {
		return nil, nil
	}
	var created []string
	prefix := ""
	for i := 0; i < len(parts)-1; i++ {
		if prefix == "" {
			prefix = parts[i]
		} else {
			prefix += "/" + parts[i]
		}
		info, exists, err := lstatOrAbsent(root, prefix)
		if err != nil {
			return created, err
		}
		if exists {
			if info.Mode()&os.ModeSymlink != 0 {
				return created, fmt.Errorf("%w: %s is a symbolic link", ErrInvalidPath, prefix)
			}
			if !info.IsDir() {
				return created, fmt.Errorf("%w: %s is not a directory", ErrInvalidPath, prefix)
			}
			continue
		}
		if !create {
			return created, fmt.Errorf("%w: %s", ErrNotFound, prefix)
		}
		if err := root.Mkdir(prefix, 0o755); err != nil {
			return created, writeError("create directory", prefix, err)
		}
		created = append(created, prefix)
	}
	return created, nil
}

// removeCreatedDirs removes directories a failed operation added, newest first.
// A directory that is not empty is left alone rather than forced.
func removeCreatedDirs(root *os.Root, created []string) {
	for i := len(created) - 1; i >= 0; i-- {
		_ = root.Remove(created[i])
	}
}

// removeTree removes rel and everything beneath it through the workspace root.
// It is used to discard an unpack that was rejected halfway, so a failed import
// leaves no partial target behind. Entries are only ever regular files and
// directories created by the unpack itself.
func removeTree(root *os.Root, rel string) error {
	info, exists, err := lstatOrAbsent(root, rel)
	if err != nil || !exists {
		return err
	}
	if info.IsDir() {
		sub, err := root.OpenRoot(rel)
		if err != nil {
			return err
		}
		dir, err := sub.Open(".")
		if err != nil {
			_ = sub.Close()
			return err
		}
		names, err := dir.Readdirnames(-1)
		_ = dir.Close()
		if err != nil {
			_ = sub.Close()
			return err
		}
		for _, name := range names {
			if err := removeTree(sub, name); err != nil {
				_ = sub.Close()
				return err
			}
		}
		if err := sub.Close(); err != nil {
			return err
		}
	}
	return root.Remove(rel)
}
