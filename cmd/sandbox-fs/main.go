// Command sandbox-fs is the file helper that runs inside the gVisor container
// of a KindFiles execution. The worker starts it through the same container
// profile as a user command (runsc, no network, the fixed non-root identity, a
// read-only root filesystem and the workspace as the only writable mount) and
// moves bytes over the container's stdin and stdout.
//
// Every path is a workspace-relative path below /workspace. The helper opens
// the workspace as an os.Root, so the kernel-backed namespace confines every
// operation to that directory tree, and it rejects symbolic links on the way
// instead of following them.
//
// Usage:
//
//	sandbox-fs read <path>
//	sandbox-fs write <path>      (bytes are read from stdin)
//	sandbox-fs pack <path>       (a tar stream is written to stdout)
//	sandbox-fs unpack <target>   (a tar stream is read from stdin)
//	sandbox-fs import-file <target> <staging> <sha256> <size>
//	sandbox-fs import-archive <target> <staging> <sha256> <size>
//	sandbox-fs discard <path>
//
// Exit codes:
//
//	0  success
//	2  malformed command line
//	3  invalid path, unsafe archive path or unreadable archive
//	4  unsupported entry type (symbolic link, hard link, device, FIFO) or a
//	   file operation on something that is not a regular file
//	5  unpack limit exceeded (bytes, files, depth, single-file length)
//	6  duplicate archive path, path conflict or an existing unpack target
//	7  workspace quota or disk full
//	8  input/output failure
//	9  path not found
//	10 staged content length or digest mismatch (nothing published)
package main

import (
	"fmt"
	"io"
	"os"
)

// workspaceRoot is where the worker binds the sandbox workspace. It is fixed
// by the runtime profile and is not configurable from the command line.
const workspaceRoot = "/workspace"

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// run executes one helper command and returns the process exit code. Output
// from a successful read goes to stdout; diagnostics go to stderr only.
func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	return runAt(workspaceRoot, args, stdin, stdout, stderr)
}

// runAt is run against an explicit workspace root. The process always calls it
// with /workspace; tests use a temporary directory.
func runAt(rootPath string, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, usageText())
		return exitUsage
	}
	switch args[0] {
	case "-h", "--help", "help":
		fmt.Fprintln(stdout, usageText())
		return exitOK
	}

	root, err := os.OpenRoot(rootPath)
	if err != nil {
		fmt.Fprintf(stderr, "sandbox-fs: cannot open the workspace root %s: %v\n", rootPath, err)
		return exitIO
	}
	defer root.Close()

	err = execute(rootPath, root, args, stdin, stdout)
	if err != nil {
		fmt.Fprintf(stderr, "sandbox-fs: %v\n", err)
	}
	return exitCode(err)
}

// execute dispatches a validated command against the workspace root.
func execute(rootPath string, root *os.Root, args []string, stdin io.Reader, stdout io.Writer) error {
	command := args[0]
	switch command {
	case "import-file", "import-archive":
		parsed, err := parseImportArgs(args[1:])
		if err != nil {
			return err
		}
		if command == "import-file" {
			return importFile(root, rootPath, parsed, stdin)
		}
		return importArchive(root, rootPath, parsed, stdin)
	}

	if len(args) != 2 {
		return fmt.Errorf("%w: %s takes exactly one path argument", ErrUsage, command)
	}
	rel, err := cleanRequestPath(args[1])
	if err != nil {
		return err
	}
	switch command {
	case "read":
		_, err := readWorkspaceFile(root, rel, stdout)
		return err
	case "write":
		_, err := writeWorkspaceFile(root, rel, stdin)
		return err
	case "pack":
		_, err := Pack(root, rel, stdout, PackOptions{})
		return err
	case "unpack":
		_, err := Unpack(root, rel, stdin, UnpackOptions{})
		return err
	case "discard":
		return discardWorkspacePath(root, rel)
	default:
		return fmt.Errorf("%w: unknown command %q", ErrUsage, command)
	}
}

// usageText is printed for help and for a missing command.
func usageText() string {
	return `usage:
  sandbox-fs read <path>
  sandbox-fs write <path>      write stdin to the file
  sandbox-fs pack <path>       write a tar archive of the file or directory to stdout
  sandbox-fs unpack <target>   unpack a tar stream from stdin into a new directory
  sandbox-fs import-file <target> <staging> <sha256> <size>
  sandbox-fs import-archive <target> <staging> <sha256> <size>
  sandbox-fs discard <path>    remove a staging path left by an interrupted import

Paths are relative to ` + workspaceRoot + `; symbolic links are rejected.`
}
