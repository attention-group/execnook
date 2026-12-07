package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/attention-group/execnook/internal/runtime"
)

// runDoctor performs the read-only node platform preflight and prints one line
// per requirement. It exits non-zero when the node must not accept work.
func runDoctor(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("sandboxd doctor", flag.ContinueOnError)
	flags.SetOutput(stderr)
	socket := flags.String("socket", "", "Docker unix socket (default "+runtime.DefaultSocketPath+" or DOCKER_HOST)")
	timeout := flags.Duration("timeout", 5*time.Second, "timeout for each Docker Engine request")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "sandboxd doctor does not accept positional arguments")
		return 2
	}

	report, err := runtime.Preflight(ctx, runtime.Options{SocketPath: *socket, Timeout: *timeout})
	fmt.Fprint(stdout, report.String())
	if err != nil {
		fmt.Fprintf(stderr, "doctor: %v\n", err)
		return 1
	}
	fmt.Fprintln(stdout, "node platform satisfies the sandbox runtime baseline")
	return 0
}
