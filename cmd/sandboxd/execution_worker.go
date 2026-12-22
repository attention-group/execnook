package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/attention-group/execnook/internal/executionlog"
	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/worker"
	"github.com/attention-group/execnook/internal/workspace"
)

func runExecutionWorker(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("sandboxd execution-worker", flag.ContinueOnError)
	flags.SetOutput(stderr)
	node := flags.String("node", "", "registered worker ID (required)")
	root := flags.String("workspace-root", "", "node's XFS project-quota mount (required)")
	state := flags.String("state-dir", "", "node state directory (required)")
	socket := flags.String("socket", "", "local Docker Engine socket")
	once := flags.Bool("once", false, "process or recover at most one job")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	dsn := os.Getenv("EXECNOOK_POSTGRES_DSN")
	if flags.NArg() != 0 || worker.ValidateWorkerID(*node) != nil || *root == "" || *state == "" || dsn == "" {
		fmt.Fprintln(stderr, "execution-worker requires -node, -workspace-root, -state-dir and EXECNOOK_POSTGRES_DSN")
		return 2
	}
	if err := processExecutions(ctx, *node, *root, *state, *socket, dsn, *once); err != nil {
		fmt.Fprintf(stderr, "execution-worker: %v\n", err)
		return 1
	}
	if *once {
		fmt.Fprintln(stdout, "execution worker pass finished")
	}
	return 0
}

func processExecutions(ctx context.Context, node, root, state, socket, dsn string, once bool) error {
	opts := runtime.Options{SocketPath: socket, Timeout: 10 * time.Second}
	if _, err := runtime.Preflight(ctx, opts); err != nil {
		return err
	}
	engine, err := runtime.NewLifecycleForNode(opts)
	if err != nil {
		return err
	}
	quota, err := workspace.NewXFSQuota(root)
	if err != nil {
		return err
	}
	if _, err := workspace.NewProvisioner(root, state, quota); err != nil {
		return err
	}
	if _, err := quota.Projects(ctx); err != nil {
		return err
	}
	deadlines, err := worker.NewDeadlineStore(filepath.Join(state, "deadlines"))
	if err != nil {
		return err
	}
	lock, err := deadlines.Lock("execution-worker")
	if err != nil {
		return err
	}
	defer lock.Release()
	spool, err := executionlog.OpenSpool(filepath.Join(state, "execution-logs"), executionlog.DefaultSpoolBytes)
	if err != nil {
		return err
	}
	starter, err := worker.NewStarter(deadlines, engine, node)
	if err != nil {
		return err
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return errors.New("invalid PostgreSQL configuration")
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return errors.New("PostgreSQL is unreachable")
	}

	runner := worker.ExecutionRunner{
		DB: db, NodeID: node, Starter: starter, Engine: engine, Logs: spool,
		LookupWorkspace: func(id string) (workspace.Allocation, error) {
			provisioner, err := workspace.NewProvisioner(root, state, quota)
			if err != nil {
				return workspace.Allocation{}, err
			}
			return provisioner.Lookup(id)
		},
	}
	for ctx.Err() == nil {
		ran, err := runner.RunOnce(ctx)
		if err != nil {
			return err
		}
		if once {
			return nil
		}
		if ran {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
	return nil
}
