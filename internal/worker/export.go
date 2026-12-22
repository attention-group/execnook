package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/attention-group/execnook/internal/files"
	"github.com/attention-group/execnook/internal/objectstore"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/workspace"
)

// ExportRunner turns a bounded read-only helper stream into a verified published object.
type ExportRunner struct {
	DB              *sql.DB
	NodeID          string
	Engine          CleanupEngine
	Export          *files.Exporter
	Store           *objectstore.Client
	TempDir         string
	LookupWorkspace func(string) (workspace.Allocation, error)
}

func (r *ExportRunner) RunOnce(ctx context.Context) (bool, error) {
	job, err := postgres.ExpiredExportJob(ctx, r.DB, r.NodeID)
	if err == nil {
		return true, r.recover(ctx, job)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	job, err = postgres.ClaimExportJob(ctx, r.DB, r.NodeID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, r.run(ctx, job)
}

func (r *ExportRunner) run(ctx context.Context, job postgres.ExportJob) error {
	allocation, err := r.LookupWorkspace(job.SandboxID)
	if err != nil {
		return r.finish(ctx, job, postgres.OperationFailed, false)
	}
	scratch, err := os.CreateTemp(r.TempDir, "artifact-*.tmp")
	if err != nil {
		return r.finish(ctx, job, postgres.OperationFailed, false)
	}
	defer scratch.Close()
	// Unlink the private scratch file while it is open on Linux so a killed
	// process cannot leave an export payload behind on the node.
	if err := os.Remove(scratch.Name()); err != nil {
		return err
	}

	transfer, cancel := context.WithDeadline(ctx, job.Deadline)
	defer cancel()
	result, err := r.Export.Export(transfer, files.ExportRequest{
		TaskID: job.ID, Attempt: int(job.Version), Workspace: allocation.Path, Path: job.Path,
		Kind: files.ExportKind(job.Kind), MaxBytes: files.DefaultExportMaxBytes,
	}, scratch)
	if err != nil {
		return r.finish(ctx, job, postgres.OperationFailed, false)
	}

	job.ObjectKey, err = r.Store.Key(objectstore.NamespacePublished, job.ArtifactID)
	if err != nil {
		return r.finish(ctx, job, postgres.OperationFailed, false)
	}
	job.SHA256, job.SizeBytes = result.SHA256, result.SizeBytes
	if _, err := scratch.Seek(0, io.SeekStart); err != nil {
		return r.finish(ctx, job, postgres.OperationFailed, false)
	}
	if err := postgres.PrepareExportObject(transfer, r.DB, job, r.NodeID); err != nil {
		if errors.Is(err, postgres.ErrProjectQuotaExceeded) {
			return r.finish(ctx, job, postgres.OperationFailed, false)
		}
		return err
	}
	stored, err := r.Store.Upload(transfer, job.ObjectKey, io.LimitReader(scratch, job.SizeBytes),
		objectstore.UploadOptions{MaxBytes: job.SizeBytes, ContentType: "application/octet-stream"})
	if err != nil {
		return fmt.Errorf("export %s: uploaded object needs reconciliation: %w", job.ID, err)
	}
	if stored.Size != job.SizeBytes || stored.SHA256 != job.SHA256 {
		return objectstore.ErrChecksumMismatch
	}
	if err := r.verify(transfer, job); err != nil {
		return err
	}
	return r.finish(ctx, job, postgres.OperationSucceeded, false)
}

func (r *ExportRunner) verify(ctx context.Context, job postgres.ExportJob) error {
	checked, err := r.Store.Download(ctx, job.ObjectKey, io.Discard, objectstore.DownloadOptions{ExpectedSHA256: job.SHA256})
	if err != nil {
		return err
	}
	if !checked.Verified || checked.Size != job.SizeBytes {
		return objectstore.ErrChecksumMismatch
	}
	return nil
}

func (r *ExportRunner) recover(ctx context.Context, job postgres.ExportJob) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := stopNodeFileHelpers(ctx, r.Engine, r.NodeID, job.ID); err != nil {
		return err
	}
	if job.ObjectKey == "" {
		return r.finish(ctx, job, postgres.OperationInterrupted, true)
	}
	err := r.verify(ctx, job)
	if err == nil {
		return r.finish(ctx, job, postgres.OperationSucceeded, true)
	}
	if !errors.Is(err, objectstore.ErrObjectNotFound) {
		return err
	}

	incomplete, err := r.Store.ListIncompleteUploads(ctx, job.ObjectKey)
	if err != nil {
		return err
	}
	for _, pending := range incomplete {
		if pending.Key == job.ObjectKey {
			if err := r.Store.AbortUpload(ctx, job.ObjectKey, pending.UploadID); err != nil {
				return err
			}
		}
	}
	// Recheck the immutable key after aborting any write which never completed.
	err = r.verify(ctx, job)
	if err == nil {
		return r.finish(ctx, job, postgres.OperationSucceeded, true)
	}
	if !errors.Is(err, objectstore.ErrObjectNotFound) {
		return err
	}
	return r.finish(ctx, job, postgres.OperationInterrupted, true)
}

func (r *ExportRunner) finish(ctx context.Context, job postgres.ExportJob, result postgres.OperationResult, recovery bool) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	if err := stopNodeFileHelpers(ctx, r.Engine, r.NodeID, job.ID); err != nil {
		return err
	}
	return postgres.FinishExport(ctx, r.DB, job, r.NodeID, result, recovery)
}
