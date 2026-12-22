package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/attention-group/execnook/internal/files"
	"github.com/attention-group/execnook/internal/postgres"
	"github.com/attention-group/execnook/internal/runtime"
	"github.com/attention-group/execnook/internal/workspace"
)

const importLease = 5 * time.Minute

// ImportRunner consumes one workspace import at a time on its assigned node.
type ImportRunner struct {
	DB              *sql.DB
	NodeID          string
	Engine          CleanupEngine
	Journal         *files.RecoveryJournal
	Recoverer       *files.Recoverer
	Publish         func(context.Context, files.ImportRequest) (files.ImportResult, error)
	LookupWorkspace func(string) (workspace.Allocation, error)
}

// RunOnce reconciles one expired attempt or processes one queued import.
// The caller owns the node's import-worker lock for the entire call.
func (r *ImportRunner) RunOnce(ctx context.Context) (bool, error) {
	job, err := postgres.ExpiredImportJob(ctx, r.DB, r.NodeID)
	if err == nil {
		return true, r.recover(ctx, job)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	job, err = postgres.ClaimImportJob(ctx, r.DB, r.NodeID, importLease)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, r.run(ctx, job)
}

func (r *ImportRunner) run(ctx context.Context, job postgres.ImportJob) error {
	alloc, err := r.LookupWorkspace(job.SandboxID)
	if err != nil {
		return fmt.Errorf("import %s: look up workspace: %w", job.ID, err)
	}
	req := importRequest(job, alloc.Path)
	runCtx, stop := context.WithTimeout(ctx, job.RunFor)
	result, publishErr := r.Publish(runCtx, req)
	stop()

	// The DB queue stays closed until a fresh Engine listing confirms no helper remains.
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	if err := r.stopHelpers(settleCtx, job); err != nil {
		return errors.Join(publishErr, err)
	}

	outcome := postgres.OperationSucceeded
	if !result.Published {
		outcome = postgres.OperationInterrupted
		switch {
		case errors.Is(publishErr, files.ErrImportConflict),
			errors.Is(publishErr, files.ErrImportResourceExhausted),
			errors.Is(publishErr, files.ErrImportRejected),
			errors.Is(publishErr, files.ErrImportInvalidRequest),
			errors.Is(publishErr, files.ErrImportDigestMismatch):
			outcome = postgres.OperationFailed
		}
	}
	if outcome == postgres.OperationInterrupted {
		// Keep the journal and attempt active until recovery can establish what was published.
		if publishErr == nil {
			publishErr = errors.New("publication was not confirmed")
		}
		return fmt.Errorf("import %s needs recovery: %w", job.ID, publishErr)
	}
	if err := postgres.FinishImport(settleCtx, r.DB, job.ProjectID, job.ID, r.NodeID, job.Version, outcome); err != nil {
		return err
	}
	return r.Journal.Remove(job.ID, int(job.Version))
}

func importRequest(job postgres.ImportJob, path string) files.ImportRequest {
	return files.ImportRequest{
		TaskID: job.ID, Attempt: int(job.Version), Workspace: path,
		Target: job.Path, Kind: files.ImportKind(job.Kind), RetainJournal: true,
		Object: files.StagedObject{Key: job.Key, SizeBytes: job.SizeBytes, SHA256: job.SHA256},
	}
}

func (r *ImportRunner) recover(ctx context.Context, job postgres.ImportJob) error {
	if err := r.stopHelpers(ctx, job); err != nil {
		return err
	}
	records, err := r.Journal.Pending()
	if err != nil {
		return err
	}
	outcome := postgres.OperationInterrupted
	for _, record := range records {
		if record.TaskID != job.ID || record.Attempt != int(job.Version) {
			continue
		}
		alloc, err := r.LookupWorkspace(job.SandboxID)
		if err != nil {
			return err
		}
		expected := importRequest(job, alloc.Path)
		if record.Workspace != expected.Workspace || record.Target != expected.Target ||
			record.Kind != expected.Kind || record.Object != expected.Object {
			return fmt.Errorf("import %s: recovery record does not match the claimed job", job.ID)
		}
		recovered, err := r.Recoverer.Recover(ctx, record)
		if err != nil {
			return err
		}
		if err := r.stopHelpers(ctx, job); err != nil {
			return err
		}
		if recovered.Outcome == files.RecoveryPublished {
			outcome = postgres.OperationSucceeded
		}
		break
	}
	if err := postgres.FinishRecoveredImport(ctx, r.DB, job.ProjectID, job.ID, r.NodeID, job.Version, outcome); err != nil {
		return err
	}
	return r.Journal.Remove(job.ID, int(job.Version))
}

// stopHelpers uses trusted node and task labels to fence an abandoned helper before recovery.
func (r *ImportRunner) stopHelpers(ctx context.Context, job postgres.ImportJob) error {
	return stopNodeFileHelpers(ctx, r.Engine, r.NodeID, job.ID)
}

func stopNodeFileHelpers(ctx context.Context, engine CleanupEngine, nodeID, jobID string) error {
	list, err := engine.ListManaged(ctx, nodeID)
	if err != nil {
		return err
	}
	match := func(container runtime.ContainerSummary) bool {
		label := container.Labels[runtime.LabelTask]
		return container.ManagedByExecnook() && container.Labels[runtime.LabelNode] == nodeID &&
			container.Labels[runtime.LabelKind] == string(runtime.KindFiles) &&
			(label == jobID || label == jobID+"-recover" || label == jobID+"-discard")
	}
	found := false
	for _, container := range list {
		if !match(container) {
			continue
		}
		found = true
		if err := engine.Stop(ctx, container.ID, defaultStopGrace); err != nil {
			return err
		}
		if err := engine.Remove(ctx, container.ID); err != nil {
			return err
		}
	}
	if !found {
		return nil
	}
	list, err = engine.ListManaged(ctx, nodeID)
	if err != nil {
		return err
	}
	for _, container := range list {
		if match(container) {
			return fmt.Errorf("workspace operation %s helper %s is still present", jobID, container.ID)
		}
	}
	return nil
}
