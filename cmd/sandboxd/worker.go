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
	"syscall"
	"time"

	"github.com/attention-group/execnook/internal/executionlog"
	"github.com/attention-group/execnook/internal/files"
	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/worker"
	"github.com/attention-group/execnook/internal/workspace"
)

// The unified node worker is the single process that turns a Linux node into a
// schedulable ExecNook worker (design §12.9, §13.1): it registers the node and
// reports health and capacity on a lease, then claims the node's work in one
// place -- sandbox initialisation, cleanup, executions and file transfers.
//
// The pieces it wires were built and tested one by one (D05.2 registration,
// D06.1 deadlines, D06.3 reconciliation, D07.2 reaper, D08.1 initialisation,
// D10.1 cleanup, D12.1/D12.3/D13.2 executions, D15.2/D16.1/D16.3/D17.2 file
// operations). What was still missing at the acceptance reviews was the node
// half of those invariants, and that is what this command owns:
//
//   - Restart recovery: before a single operation may be claimed, the process
//     holds the node's instance locks, runs the startup reconciliation and
//     stops claiming when the node's own health or lease is not good.
//   - Stop on shutdown: the worker is driven by the process context. When the
//     unit stops, no new pass is started, in-flight calls are unwound by the
//     runners' own cancellation handling, and the locks are released.
//   - Resource limits: every heartbeat reports the measured host ceilings with
//     their reserves through HostCapacity, and a node that cannot measure them
//     reports itself unhealthy instead of publishing guessed numbers.
//
// The unified command holds the same instance locks as the standalone
// execution-worker and import-worker commands, so the two layouts can never
// claim from the same state directory at once.

// nodeWorkerConfig is the complete input of the unified node worker.
type nodeWorkerConfig struct {
	NodeID        string
	DiskID        string
	WorkspaceRoot string
	StateDir      string
	Socket        string
	ControlPlane  string
	Token         string
	DSN           string
	S3Endpoint    string
	HelperImage   string
	Interval      time.Duration
	Once          bool
}

// validate refuses a configuration that must never reach Docker, PostgreSQL or
// the workspace volume. Every error names the flag or environment variable the
// operator has to set.
func (c nodeWorkerConfig) validate() error {
	if err := worker.ValidateWorkerID(c.NodeID); err != nil {
		return errors.New("a valid worker id is required (-node or EXECNOOK_NODE_ID)")
	}
	if err := worker.ValidateDiskID(c.DiskID); err != nil {
		return errors.New("a valid disk id is required (-disk-id or EXECNOOK_DISK_ID)")
	}
	if c.WorkspaceRoot == "" || !filepath.IsAbs(c.WorkspaceRoot) {
		return errors.New("-workspace-root must be the absolute path of the node's XFS volume")
	}
	if c.StateDir == "" || !filepath.IsAbs(c.StateDir) {
		return errors.New("-state-dir must be an absolute path")
	}
	if c.ControlPlane == "" {
		return errors.New("a control-plane endpoint is required (-control-plane or EXECNOOK_CONTROL_PLANE)")
	}
	if c.Token == "" {
		return errors.New("EXECNOOK_WORKER_TOKEN is required (the node credential issued for this worker id)")
	}
	if c.DSN == "" {
		return errors.New("EXECNOOK_POSTGRES_DSN is required")
	}
	if c.Interval <= 0 {
		return errors.New("-interval must be positive")
	}
	return nil
}

func runWorker(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("sandboxd worker", flag.ContinueOnError)
	flags.SetOutput(stderr)
	node := flags.String("node", os.Getenv("EXECNOOK_NODE_ID"), "registered worker ID (default $EXECNOOK_NODE_ID)")
	disk := flags.String("disk-id", os.Getenv("EXECNOOK_DISK_ID"), "stable disk identifier of the workspace volume (default $EXECNOOK_DISK_ID)")
	root := flags.String("workspace-root", "", "node's XFS project-quota mount (required)")
	state := flags.String("state-dir", "", "node state directory (required)")
	socket := flags.String("socket", "", "local Docker Engine socket")
	control := flags.String("control-plane", os.Getenv("EXECNOOK_CONTROL_PLANE"), "control-plane base URL (default $EXECNOOK_CONTROL_PLANE)")
	image := flags.String("image", files.DefaultHelperImage, "local sandbox file helper image")
	interval := flags.Duration("interval", time.Second, "idle wait between work passes")
	once := flags.Bool("once", false, "run the startup reconciliation and one work pass, then exit")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "sandboxd worker does not accept positional arguments")
		return 2
	}
	cfg := nodeWorkerConfig{
		NodeID:        *node,
		DiskID:        *disk,
		WorkspaceRoot: *root,
		StateDir:      *state,
		Socket:        *socket,
		ControlPlane:  *control,
		Token:         os.Getenv("EXECNOOK_WORKER_TOKEN"),
		DSN:           os.Getenv("EXECNOOK_POSTGRES_DSN"),
		S3Endpoint:    os.Getenv("EXECNOOK_S3_ENDPOINT"),
		HelperImage:   *image,
		Interval:      *interval,
		Once:          *once,
	}
	if err := cfg.validate(); err != nil {
		fmt.Fprintf(stderr, "sandboxd worker: %v\n", err)
		return 2
	}
	if err := runNodeWorker(ctx, cfg, stdout); err != nil {
		fmt.Fprintf(stderr, "worker: %v\n", err)
		return 1
	}
	if cfg.Once {
		fmt.Fprintln(stdout, "node worker pass finished")
	}
	return 0
}

// runNodeWorker wires the node and runs it until ctx ends.
func runNodeWorker(ctx context.Context, cfg nodeWorkerConfig, stdout io.Writer) error {
	opts := runtime.Options{SocketPath: cfg.Socket, Timeout: 10 * time.Second}
	if _, err := runtime.Preflight(ctx, opts); err != nil {
		return err
	}
	engine, err := runtime.NewLifecycleForNode(opts)
	if err != nil {
		return err
	}
	quota, err := workspace.NewXFSQuota(cfg.WorkspaceRoot)
	if err != nil {
		return err
	}
	// One provisioner instance owns the volume ledger for the whole process:
	// it is the node's single writer, so every path below shares it instead of
	// reopening the ledger per call.
	provisioner, err := workspace.NewProvisioner(cfg.WorkspaceRoot, cfg.StateDir, quota)
	if err != nil {
		return err
	}
	if _, err := quota.Projects(ctx); err != nil {
		return err
	}
	deadlines, err := worker.NewDeadlineStore(filepath.Join(cfg.StateDir, "deadlines"))
	if err != nil {
		return err
	}
	nodeLock, err := deadlines.Lock("worker")
	if err != nil {
		return err
	}
	defer nodeLock.Release()
	execLock, err := deadlines.Lock("execution-worker")
	if err != nil {
		return err
	}
	defer execLock.Release()

	// Restart recovery comes before any claim: the node explains what it
	// already has, and an inventory it cannot read stops the process instead of
	// starting work on an unknown state.
	reconciler, err := worker.NewReconciler(deadlines, engine, cfg.NodeID)
	if err != nil {
		return err
	}
	report, err := reconciler.Reconcile(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintln(stdout, report.Summary())
	if report.NeedsAttention() {
		fmt.Fprintf(stdout, "reconcile: %d container(s) are not recorded locally and need an operator\n", len(report.Unknown))
	}

	db, err := sql.Open("postgres", cfg.DSN)
	if err != nil {
		return errors.New("invalid PostgreSQL configuration")
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return errors.New("PostgreSQL is unreachable")
	}
	spool, err := executionlog.OpenSpool(filepath.Join(cfg.StateDir, "execution-logs"), executionlog.DefaultSpoolBytes)
	if err != nil {
		return err
	}
	starter, err := worker.NewStarter(deadlines, engine, cfg.NodeID)
	if err != nil {
		return err
	}
	terminator, err := worker.NewSandboxTerminator(deadlines, engine, cfg.NodeID, cfg.WorkspaceRoot, 0)
	if err != nil {
		return err
	}
	reclaimer, err := workspace.NewReclaimer(provisioner, terminator, workspace.ProcMounts{}, quota)
	if err != nil {
		return err
	}
	initRunner, err := worker.NewInitRunner(worker.InitRunnerOptions{
		Source:    &worker.PostgresInitJobs{DB: db},
		Workspace: provisioner,
		Quota:     quota,
		WorkerID:  cfg.NodeID,
	})
	if err != nil {
		return err
	}
	cleanupRunner, err := worker.NewCleanupRunner(worker.CleanupRunnerOptions{
		Source:     &worker.PostgresCleanupJobs{DB: db},
		Terminator: terminator,
		Workspace:  reclaimer,
		WorkerID:   cfg.NodeID,
	})
	if err != nil {
		return err
	}
	executions := worker.ExecutionRunner{
		DB: db, NodeID: cfg.NodeID, Starter: starter, Engine: engine, Logs: spool,
		LookupWorkspace: provisioner.Lookup,
	}

	// File transfers need an object store; a node without one still runs as a
	// sandbox and execution worker and says so.
	steps := []workerStep{
		{name: "init", gated: true, run: func(ctx context.Context) (bool, error) {
			result, ran, err := initRunner.RunOnce(ctx)
			if ran {
				outcome := result.Outcome
				if outcome == "" {
					outcome = "unreported"
				}
				fmt.Fprintf(stdout, "init %s: %s\n", result.Job.SandboxID, outcome)
			}
			return ran, err
		}},
		{name: "cleanup", run: func(ctx context.Context) (bool, error) {
			result, ran, err := cleanupRunner.RunOnce(ctx)
			if ran {
				outcome := result.Outcome
				if outcome == "" {
					outcome = "unreported"
				}
				fmt.Fprintf(stdout, "cleanup %s: %s\n", result.Job.SandboxID, outcome)
			}
			return ran, err
		}},
		{name: "execution", run: executions.RunOnce},
	}
	if cfg.S3Endpoint != "" {
		importLock, err := os.OpenFile(filepath.Join(cfg.StateDir, "import-worker.lock"), os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return err
		}
		defer importLock.Close()
		if err := lockFileExclusive(importLock); err != nil {
			return err
		}
		importSteps, err := newImportSteps(cfg, db, engine, provisioner)
		if err != nil {
			return err
		}
		steps = append(steps, importSteps...)
	} else {
		fmt.Fprintln(stdout, "object store not configured: import and export steps are disabled")
	}

	// The node registers and keeps its lease in the background. Until the
	// control plane accepts a ready heartbeat, and whenever the lease lapses or
	// the node is drained, Accepting() gates the only step that creates new
	// work: sandbox initialisation. Cleanup, executions and transfers belong to
	// sandboxes that already exist and keep running during a drain.
	control, err := worker.NewHTTPControlPlane(worker.HTTPControlPlaneOptions{Endpoint: cfg.ControlPlane, Bearer: cfg.Token})
	if err != nil {
		return err
	}
	identity, err := worker.NewIdentityStore(filepath.Join(cfg.StateDir, "identity"))
	if err != nil {
		return err
	}
	capacity, err := worker.NewHostCapacity(worker.DefaultHostCapacityOptions(cfg.WorkspaceRoot))
	if err != nil {
		return err
	}
	registrar, err := worker.NewRegistrar(worker.RegistrarOptions{
		Control:  control,
		Identity: identity,
		WorkerID: cfg.NodeID,
		DiskID:   cfg.DiskID,
		Capacity: capacity,
	})
	if err != nil {
		return err
	}

	loop := workerLoop{steps: steps, accepting: registrar.Accepting, interval: cfg.Interval}
	if cfg.Once {
		// A single pass runs without the lease gate so an operator can smoke
		// the node before the control plane has admitted its registration.
		loop.accepting = func() bool { return true }
		_, err := loop.pass(ctx)
		return err
	}

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	registered := make(chan error, 1)
	go func() {
		registered <- registrar.Run(runCtx, func() worker.Health { return worker.HealthReady })
	}()
	loopErr := loop.run(runCtx)
	stop()
	<-registered
	if loopErr != nil && !errors.Is(loopErr, context.Canceled) {
		return loopErr
	}
	return nil
}

// newImportSteps builds the import and export steps around the object store
// configured in the environment, mirroring the standalone import-worker.
func newImportSteps(cfg nodeWorkerConfig, db *sql.DB, engine *runtime.Lifecycle, provisioner *workspace.Provisioner) ([]workerStep, error) {
	journal, err := files.NewRecoveryJournal(filepath.Join(cfg.StateDir, "import-journal"))
	if err != nil {
		return nil, err
	}
	helper, err := files.NewHelper(files.HelperOptions{Lifecycle: engine, NodeID: cfg.NodeID, Image: cfg.HelperImage})
	if err != nil {
		return nil, err
	}
	importer, err := files.NewImporterWithJournal(helper, journal)
	if err != nil {
		return nil, err
	}
	// Recovery keeps the record until the operation has been settled in PostgreSQL.
	recoverer, err := files.NewRecoverer(helper, filepath.Join(cfg.StateDir, "import-locks"), nil)
	if err != nil {
		return nil, err
	}
	exporter, err := files.NewExporter(helper)
	if err != nil {
		return nil, err
	}
	store, err := newWorkspaceObjectStore(cfg.S3Endpoint)
	if err != nil {
		return nil, err
	}
	imports := worker.ImportRunner{
		DB: db, NodeID: cfg.NodeID, Engine: engine, Journal: journal, Recoverer: recoverer,
		Publish: func(ctx context.Context, req files.ImportRequest) (files.ImportResult, error) {
			return importer.ImportFromStore(ctx, req, store)
		},
		LookupWorkspace: provisioner.Lookup,
	}
	exports := worker.ExportRunner{
		DB: db, NodeID: cfg.NodeID, Engine: engine, Export: exporter, Store: store, TempDir: cfg.StateDir,
		LookupWorkspace: provisioner.Lookup,
	}
	return []workerStep{
		{name: "import", run: imports.RunOnce},
		{name: "export", run: exports.RunOnce},
	}, nil
}

// lockFileExclusive takes the non-blocking whole-file lock that keeps two
// processes from running the import path on one state directory.
func lockFileExclusive(f *os.File) error {
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("worker lock %s: %w", f.Name(), err)
	}
	return nil
}

// workerStep is one claim-and-execute pass over a single kind of node work.
// run reports whether it executed something; an error ends the worker unless
// the worker is already shutting down.
type workerStep struct {
	name string
	// gated marks work that creates a new sandbox: it only runs while the node
	// is eligible to accept new sandboxes.
	gated bool
	run   func(context.Context) (bool, error)
}

// workerLoop runs the steps in a fixed order until the context ends. A pass
// that executed anything is followed immediately by the next pass, so a busy
// node does not sit idle for the interval; an idle pass waits out the interval
// or the shutdown signal, whichever comes first.
type workerLoop struct {
	steps     []workerStep
	accepting func() bool
	interval  time.Duration
}

// pass runs each step at most once, in order, and reports whether any of them
// executed work.
func (l workerLoop) pass(ctx context.Context) (bool, error) {
	busy := false
	for _, step := range l.steps {
		if ctx.Err() != nil {
			return busy, nil
		}
		if step.gated && (l.accepting == nil || !l.accepting()) {
			continue
		}
		ran, err := step.run(ctx)
		if err != nil {
			return busy, fmt.Errorf("worker step %s: %w", step.name, err)
		}
		if ran {
			busy = true
		}
	}
	return busy, nil
}

// run loops over pass until ctx ends. Cancellation is a normal stop, not an
// error: a shutdown that interrupts an in-flight step leaves that attempt to
// the control plane's lease handling, exactly as the runners document.
func (l workerLoop) run(ctx context.Context) error {
	interval := l.interval
	if interval <= 0 {
		interval = time.Second
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		busy, err := l.pass(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if busy {
			continue
		}
		if ctx.Err() != nil {
			return nil
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}
