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

	"github.com/attention-group/execnook/internal/files"
	"github.com/attention-group/execnook/internal/objectstore"
	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/worker"
	"github.com/attention-group/execnook/internal/workspace"
)

func runImportWorker(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("sandboxd import-worker", flag.ContinueOnError)
	flags.SetOutput(stderr)
	node := flags.String("node", "", "ID of the registered worker (required)")
	root := flags.String("workspace-root", "", "XFS project-quota mount used by the node (required)")
	state := flags.String("state-dir", "", "node state directory containing the workspace ledger (required)")
	socket := flags.String("socket", "", "local Docker Engine socket")
	image := flags.String("image", files.DefaultHelperImage, "local sandbox file helper image")
	once := flags.Bool("once", false, "process or recover at most one import or export")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	dsn, endpoint := os.Getenv("EXECNOOK_POSTGRES_DSN"), os.Getenv("EXECNOOK_S3_ENDPOINT")
	if flags.NArg() != 0 || worker.ValidateWorkerID(*node) != nil || *root == "" || *state == "" || dsn == "" || endpoint == "" {
		fmt.Fprintln(stderr, "import-worker requires -node, -workspace-root, -state-dir, EXECNOOK_POSTGRES_DSN and EXECNOOK_S3_ENDPOINT")
		return 2
	}
	if err := processImports(ctx, *node, *root, *state, *socket, *image, dsn, endpoint, *once); err != nil {
		fmt.Fprintf(stderr, "import-worker: %v\n", err)
		return 1
	}
	if *once {
		fmt.Fprintln(stdout, "import worker pass finished")
	}
	return 0
}

func processImports(ctx context.Context, node, root, state, socket, image, dsn, endpoint string, once bool) error {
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

	lock, err := os.OpenFile(filepath.Join(state, "import-worker.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("import-worker lock: %w", err)
	}
	journal, err := files.NewRecoveryJournal(filepath.Join(state, "import-journal"))
	if err != nil {
		return err
	}
	helper, err := files.NewHelper(files.HelperOptions{Lifecycle: engine, NodeID: node, Image: image})
	if err != nil {
		return err
	}
	importer, err := files.NewImporterWithJournal(helper, journal)
	if err != nil {
		return err
	}
	// Recovery keeps the record until the operation has been settled in PostgreSQL.
	recoverer, err := files.NewRecoverer(helper, filepath.Join(state, "import-locks"), nil)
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
	store, err := newWorkspaceObjectStore(endpoint)
	if err != nil {
		return errors.New("invalid object-store configuration")
	}

	lookupWorkspace := func(id string) (workspace.Allocation, error) {
		// Initialization can add an allocation while this process is running.
		provisioner, err := workspace.NewProvisioner(root, state, quota)
		if err != nil {
			return workspace.Allocation{}, err
		}
		return provisioner.Lookup(id)
	}
	exporter, err := files.NewExporter(helper)
	if err != nil {
		return err
	}
	exports := worker.ExportRunner{DB: db, NodeID: node, Engine: engine, Export: exporter, Store: store, TempDir: state, LookupWorkspace: lookupWorkspace}
	runner := worker.ImportRunner{
		DB: db, NodeID: node, Engine: engine, Journal: journal, Recoverer: recoverer,
		Publish: func(ctx context.Context, req files.ImportRequest) (files.ImportResult, error) {
			return importer.ImportFromStore(ctx, req, store)
		},
		LookupWorkspace: lookupWorkspace,
	}
	for ctx.Err() == nil {
		ran, err := runner.RunOnce(ctx)
		if err != nil {
			return err
		}
		if !once || !ran {
			exported, err := exports.RunOnce(ctx)
			if err != nil {
				return err
			}
			ran = ran || exported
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

func newWorkspaceObjectStore(endpoint string) (*objectstore.Client, error) {
	region := os.Getenv("EXECNOOK_S3_REGION")
	if region == "" {
		region = "us-east-1"
	}
	return objectstore.New(objectstore.Config{
		Endpoint: endpoint, Region: region, Bucket: os.Getenv("EXECNOOK_S3_BUCKET"),
		AccessKey: os.Getenv("EXECNOOK_S3_ACCESS_KEY"), SecretKey: os.Getenv("EXECNOOK_S3_SECRET_KEY"),
		SessionToken: os.Getenv("EXECNOOK_S3_SESSION_TOKEN"), Prefix: os.Getenv("EXECNOOK_S3_PREFIX"),
		PathStyle: true,
	})
}
