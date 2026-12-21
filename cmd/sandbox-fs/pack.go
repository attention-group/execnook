package main

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"time"
)

// Pack limits. They mirror the unpack limits of archive.go: one export packs
// the same shape of tree an import is allowed to publish, so a workspace file
// or directory can be exported and imported again without hitting a different
// bound on the way back.
const (
	DefaultPackMaxTotalBytes int64 = DefaultMaxTotalBytes
	DefaultPackMaxFileBytes  int64 = DefaultMaxFileBytes
	DefaultPackMaxFiles            = DefaultMaxFiles
	DefaultPackMaxDepth            = DefaultMaxDepth
)

// PackOptions are the limits of one pack. A zero field takes its default; a
// negative field is rejected.
type PackOptions struct {
	MaxTotalBytes int64
	MaxFileBytes  int64
	MaxFiles      int
	MaxDepth      int
}

// withDefaults fills unset limits and rejects negative ones.
func (o PackOptions) withDefaults() (PackOptions, error) {
	if o.MaxTotalBytes < 0 || o.MaxFileBytes < 0 || o.MaxFiles < 0 || o.MaxDepth < 0 {
		return PackOptions{}, fmt.Errorf("%w: pack limits must not be negative", ErrUsage)
	}
	if o.MaxTotalBytes == 0 {
		o.MaxTotalBytes = DefaultPackMaxTotalBytes
	}
	if o.MaxFileBytes == 0 {
		o.MaxFileBytes = DefaultPackMaxFileBytes
	}
	if o.MaxFiles == 0 {
		o.MaxFiles = DefaultPackMaxFiles
	}
	if o.MaxDepth == 0 {
		o.MaxDepth = DefaultPackMaxDepth
	}
	return o, nil
}

// PackResult counts what an accepted pack streamed.
type PackResult struct {
	Files int
	Dirs  int
	Bytes int64
}

// Pack streams the workspace path rel to out as an uncompressed tar archive:
//
//   - a regular file becomes one regular-file entry named by its base name;
//   - a directory becomes its entries below the directory, with directory
//     entries named with a trailing "/" and no entry for the directory itself;
//   - only regular files and directories are exported. A symbolic link,
//     device, FIFO or socket anywhere below the path is refused instead of
//     followed or skipped, and so is an existing path component that is a
//     symbolic link;
//   - the file count, total bytes, single-file length and nesting depth are
//     bounded by opts. A limit is checked before the entry that would cross it
//     is written, and the error is returned after whatever was already
//     streamed; the caller must discard the partial output of a failed pack.
//
// Entry order is deterministic (directory entries sorted by name, parents
// before children), modes are normalised to 0644/0755 and timestamps are zero,
// so the same workspace tree always yields the same archive bytes.
func Pack(root *os.Root, rel string, out io.Writer, opts PackOptions) (PackResult, error) {
	var result PackResult
	clean, err := cleanRequestPath(rel)
	if err != nil {
		return result, err
	}
	limits, err := opts.withDefaults()
	if err != nil {
		return result, err
	}
	if _, err := ensureParents(root, clean, false); err != nil {
		return result, err
	}
	info, exists, err := lstatOrAbsent(root, clean)
	if err != nil {
		return result, err
	}
	if !exists {
		return result, fmt.Errorf("%w: %s", ErrNotFound, clean)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return result, fmt.Errorf("%w: %s is a symbolic link", ErrInvalidPath, clean)
	}
	if !info.Mode().IsRegular() && !info.IsDir() {
		return result, fmt.Errorf("%w: %s is %s", ErrNotRegular, clean, describeMode(info.Mode()))
	}

	writer := tar.NewWriter(out)
	if info.Mode().IsRegular() {
		// A single file is exported under its own base name, so unpacking the
		// archive into a fresh directory restores the file the user named.
		if err := packFile(root, clean, path.Base(clean), info.Size(), limits, &result, writer); err != nil {
			return result, err
		}
	} else if err := packDir(root, clean, "", limits, &result, writer); err != nil {
		return result, err
	}
	if err := writer.Close(); err != nil {
		return result, fmt.Errorf("finish archive: %w", err)
	}
	return result, nil
}

// packDir writes the entries of the directory rel below the exported root.
// prefix is the entry name of rel inside the archive ("" for the root itself).
func packDir(root *os.Root, rel, prefix string, limits PackOptions, result *PackResult, writer *tar.Writer) error {
	dir, err := root.Open(rel)
	if err != nil {
		return fmt.Errorf("open directory %s: %w", rel, err)
	}
	entries, readErr := dir.ReadDir(-1)
	closeErr := dir.Close()
	if readErr != nil {
		return fmt.Errorf("list directory %s: %w", rel, readErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close directory %s: %w", rel, closeErr)
	}
	// File.ReadDir returns entries in directory order; sorting by name makes
	// the archive deterministic across filesystems and runs.
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	for _, entry := range entries {
		name := entry.Name()
		child := rel + "/" + name
		entryName := name
		if prefix != "" {
			entryName = prefix + "/" + name
		}
		depth := strings.Count(entryName, "/") + 1
		if depth > limits.MaxDepth {
			return fmt.Errorf("%w: %q nests %d levels deep, the limit is %d", ErrLimitExceeded, entryName, depth, limits.MaxDepth)
		}
		info, exists, err := lstatOrAbsent(root, child)
		if err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("%w: %s disappeared while packing", ErrNotFound, child)
		}
		switch {
		case info.Mode()&os.ModeSymlink != 0:
			return fmt.Errorf("%w: %q is a symbolic link", ErrUnsupportedEntry, entryName)
		case info.IsDir():
			if err := packDirEntry(entryName, writer); err != nil {
				return err
			}
			result.Dirs++
			if err := packDir(root, child, entryName, limits, result, writer); err != nil {
				return err
			}
		case info.Mode().IsRegular():
			if err := packFile(root, child, entryName, info.Size(), limits, result, writer); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: %q is %s", ErrUnsupportedEntry, entryName, describeMode(info.Mode()))
		}
	}
	return nil
}

// packDirEntry writes one directory header.
func packDirEntry(name string, writer *tar.Writer) error {
	header := &tar.Header{
		Name:     name + "/",
		Typeflag: tar.TypeDir,
		Mode:     0o755,
		ModTime:  time.Unix(0, 0).UTC(),
		Format:   tar.FormatPAX,
	}
	if err := writer.WriteHeader(header); err != nil {
		return fmt.Errorf("write archive header %s: %w", name, err)
	}
	return nil
}

// packFile writes one regular-file header and streams exactly size bytes from
// the workspace file. The limit checks run before the header is written.
func packFile(root *os.Root, rel, name string, size int64, limits PackOptions, result *PackResult, writer *tar.Writer) error {
	if size > limits.MaxFileBytes {
		return fmt.Errorf("%w: %q is %d bytes, the single-file limit is %d", ErrLimitExceeded, name, size, limits.MaxFileBytes)
	}
	if result.Files+1 > limits.MaxFiles {
		return fmt.Errorf("%w: the export holds more than %d files", ErrLimitExceeded, limits.MaxFiles)
	}
	if size > limits.MaxTotalBytes-result.Bytes {
		return fmt.Errorf("%w: the export expands beyond %d bytes", ErrLimitExceeded, limits.MaxTotalBytes)
	}
	file, err := root.Open(rel)
	if err != nil {
		return fmt.Errorf("open %s: %w", rel, err)
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return fmt.Errorf("inspect %s: %w", rel, err)
	}
	if !opened.Mode().IsRegular() {
		return fmt.Errorf("%w: %s is %s", ErrNotRegular, rel, describeMode(opened.Mode()))
	}
	header := &tar.Header{
		Name:     name,
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     size,
		ModTime:  time.Unix(0, 0).UTC(),
		Format:   tar.FormatPAX,
	}
	if err := writer.WriteHeader(header); err != nil {
		return fmt.Errorf("write archive header %s: %w", name, err)
	}
	written, err := io.CopyN(writer, file, size)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("%s changed while packing: %d of %d bytes", name, written, size)
		}
		return fmt.Errorf("read %s: %w", rel, err)
	}
	// The file must not have grown since it was inspected: the header
	// declared exactly size bytes and a larger file is a concurrent change
	// the archive cannot represent.
	var probe [1]byte
	if n, err := file.Read(probe[:]); n > 0 || (err != nil && !errors.Is(err, io.EOF)) {
		if err == nil || errors.Is(err, io.EOF) {
			return fmt.Errorf("%s grew while packing", name)
		}
		return fmt.Errorf("read %s: %w", rel, err)
	}
	result.Files++
	result.Bytes += written
	return nil
}
