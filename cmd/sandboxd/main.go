package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: sandboxd <api|doctor|worker|reaper|import-worker|execution-worker> [flags]")
		fmt.Fprintln(stderr, "  api     serve the control-plane HTTP API")
		fmt.Fprintln(stderr, "  doctor  inspect the node platform before accepting work")
		fmt.Fprintln(stderr, "  worker  register the node and run its initialisation, cleanup and execution work")
		fmt.Fprintln(stderr, "  reaper  end containers whose deadline passed while their worker was gone")
		return 2
	}
	switch args[0] {
	case "api":
		return runAPI(ctx, args[1:], stdout, stderr)
	case "doctor":
		return runDoctor(ctx, args[1:], stdout, stderr)
	case "worker":
		return runWorker(ctx, args[1:], stdout, stderr)
	case "execution-worker":
		return runExecutionWorker(ctx, args[1:], stdout, stderr)
	case "import-worker":
		return runImportWorker(ctx, args[1:], stdout, stderr)
	case "reaper":
		return runReaper(ctx, args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		fmt.Fprintln(stderr, "usage: sandboxd <api|doctor|worker|reaper|import-worker|execution-worker> [flags]")
		return 2
	}
}
