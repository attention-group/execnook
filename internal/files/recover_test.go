package files

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// recordingImport builds a file import request carrying a service-assigned
// staging path, as the worker recorded it before the helper started.
func recordingImport(taskID, target string, kind ImportKind, payload string) ImportRequest {
	req := testImportRequest(target, kind, payload)
	req.TaskID = taskID
	req.StagingPath = ".execnook-import-" + strings.Repeat("0123456789abcdef", 2)
	if kind == ImportArchive {
		req.StagingPath += ".d"
	} else {
		req.StagingPath += ".tmp"
	}
	return req
}

func newTestJournal(t *testing.T) *RecoveryJournal {
	t.Helper()
	journal, err := NewRecoveryJournal(filepath.Join(t.TempDir(), "journal"))
	if err != nil {
		t.Fatalf("NewRecoveryJournal: %v", err)
	}
	return journal
}

func newTestRecoverer(t *testing.T, engine *importEngine, journal *RecoveryJournal) *Recoverer {
	t.Helper()
	helper := newTestImporter(t, engine).Helper()
	recoverer, err := NewRecoverer(helper, filepath.Join(t.TempDir(), "locks"), journal)
	if err != nil {
		t.Fatalf("NewRecoverer: %v", err)
	}
	return recoverer
}

func newTestJournalImporter(t *testing.T, engine *importEngine, journal *RecoveryJournal) *Importer {
	t.Helper()
	importer, err := NewImporterWithJournal(newTestImporter(t, engine).Helper(), journal)
	if err != nil {
		t.Fatalf("NewImporterWithJournal: %v", err)
	}
	return importer
}

func assertRunArgs(t *testing.T, runs []importRun, want ...[]string) {
	t.Helper()
	if len(runs) != len(want) {
		t.Fatalf("helper runs = %d, want %d", len(runs), len(want))
	}
	for i, args := range want {
		got := runs[i].args
		if len(got) != len(args)+1 || got[0] != HelperBinary {
			t.Errorf("run %d argv = %v, want %s %v", i, got, HelperBinary, args)
			continue
		}
		if strings.Join(got[1:], "\x00") != strings.Join(args, "\x00") {
			t.Errorf("run %d argv = %v, want %v", i, got[1:], args)
		}
	}
}

func TestRecovererConfirmsPublishedFileByDigest(t *testing.T) {
	payload := "hello import"
	engine := newImportEngine(t,
		importScript{exitCode: 0, stdout: payload},
		importScript{exitCode: 0},
	)
	journal := newTestJournal(t)
	rec := recordingImport("op-1", "app/data.txt", ImportFile, payload)
	if err := journal.Record(rec); err != nil {
		t.Fatalf("Record: %v", err)
	}
	recoverer := newTestRecoverer(t, engine, journal)

	result, err := recoverer.Recover(context.Background(), rec)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Outcome != RecoveryPublished {
		t.Fatalf("Outcome = %q, want %q (detail: %s)", result.Outcome, RecoveryPublished, result.Detail)
	}
	if !result.StagingRemoved {
		t.Error("StagingRemoved = false, want true after the discard completed")
	}
	if result.ObservedSize != int64(len(payload)) || result.ObservedDigest != payloadDigest(payload) {
		t.Errorf("observed %d bytes / %s, want %d / %s", result.ObservedSize, result.ObservedDigest, len(payload), payloadDigest(payload))
	}
	if result.TaskID != "op-1" || result.Attempt != 2 || result.Workspace != rec.Workspace || result.Target != "app/data.txt" || result.Kind != ImportFile {
		t.Errorf("result identity = %+v", result)
	}
	assertRunArgs(t, engine.observed(),
		[]string{"read", "app/data.txt"},
		[]string{"discard", rec.StagingPath},
	)
	pending, err := journal.Pending()
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if len(pending) != 0 {
		t.Errorf("journal still holds %d records after recovery", len(pending))
	}
}

func TestRecovererReclaimsStagingWhenNothingWasPublished(t *testing.T) {
	engine := newImportEngine(t,
		importScript{exitCode: 9, stderr: "sandbox-fs: path not found: app/data.txt"},
		importScript{exitCode: 0},
	)
	journal := newTestJournal(t)
	rec := recordingImport("op-2", "app/data.txt", ImportFile, "payload")
	if err := journal.Record(rec); err != nil {
		t.Fatalf("Record: %v", err)
	}
	recoverer := newTestRecoverer(t, engine, journal)

	result, err := recoverer.Recover(context.Background(), rec)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Outcome != RecoveryNotPublished {
		t.Fatalf("Outcome = %q, want %q (detail: %s)", result.Outcome, RecoveryNotPublished, result.Detail)
	}
	if !result.StagingRemoved {
		t.Error("StagingRemoved = false, want true")
	}
	if result.ObservedDigest != "" {
		t.Errorf("ObservedDigest = %q, want empty for an absent target", result.ObservedDigest)
	}
	assertRunArgs(t, engine.observed(),
		[]string{"read", "app/data.txt"},
		[]string{"discard", rec.StagingPath},
	)
	if pending, _ := journal.Pending(); len(pending) != 0 {
		t.Errorf("journal still holds %d records after recovery", len(pending))
	}
}

func TestRecovererReportsUnknownWhenTargetDiffers(t *testing.T) {
	engine := newImportEngine(t,
		importScript{exitCode: 0, stdout: "other"},
		importScript{exitCode: 0},
	)
	journal := newTestJournal(t)
	rec := recordingImport("op-3", "app/data.txt", ImportFile, "payload")
	if err := journal.Record(rec); err != nil {
		t.Fatalf("Record: %v", err)
	}
	recoverer := newTestRecoverer(t, engine, journal)

	result, err := recoverer.Recover(context.Background(), rec)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Outcome != RecoveryUnknown {
		t.Fatalf("Outcome = %q, want %q", result.Outcome, RecoveryUnknown)
	}
	if result.ObservedDigest != payloadDigest("other") || result.ObservedSize != int64(len("other")) {
		t.Errorf("observed %d / %s, want the target's own size and digest", result.ObservedSize, result.ObservedDigest)
	}
	if !strings.Contains(result.Detail, "differs from the declared") {
		t.Errorf("Detail = %q, want it to explain the mismatch", result.Detail)
	}
	if !result.StagingRemoved {
		t.Error("StagingRemoved = false, want the attempt's own staging path reclaimed")
	}
	// Discarding our own staging path must not require touching the target.
	assertRunArgs(t, engine.observed(),
		[]string{"read", "app/data.txt"},
		[]string{"discard", rec.StagingPath},
	)
	if pending, _ := journal.Pending(); len(pending) != 0 {
		t.Errorf("journal still holds %d records after an unknown outcome", len(pending))
	}
}

func TestRecovererStopsReadingATargetLargerThanDeclared(t *testing.T) {
	engine := newImportEngine(t,
		importScript{exitCode: 0, stdout: "payload that grew far beyond the declaration"},
		importScript{exitCode: 0},
	)
	journal := newTestJournal(t)
	rec := recordingImport("op-4", "app/data.txt", ImportFile, "tiny")
	if err := journal.Record(rec); err != nil {
		t.Fatalf("Record: %v", err)
	}
	recoverer := newTestRecoverer(t, engine, journal)

	result, err := recoverer.Recover(context.Background(), rec)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Outcome != RecoveryUnknown {
		t.Fatalf("Outcome = %q, want %q", result.Outcome, RecoveryUnknown)
	}
	if !strings.Contains(result.Detail, "larger than the declared") {
		t.Errorf("Detail = %q, want it to mention the oversized target", result.Detail)
	}
	if !result.StagingRemoved {
		t.Error("StagingRemoved = false, want true")
	}
	if pending, _ := journal.Pending(); len(pending) != 0 {
		t.Errorf("journal still holds %d records after recovery", len(pending))
	}
}

func TestRecovererClassifiesExistingNonRegularTargets(t *testing.T) {
	payload := "archive bytes"
	cases := []struct {
		name       string
		kind       ImportKind
		exitCode   int64
		stdout     string
		stderr     string
		wantDetail string
	}{
		{"archive target exists", ImportArchive, 4, "", "sandbox-fs: not a regular file", "archive content cannot be confirmed"},
		{"archive target is a regular file", ImportArchive, 0, payload, "", "not an archive publication"},
		{"file target is not regular", ImportFile, 4, "", "sandbox-fs: not a regular file", "not a regular file"},
		{"target path unsafe", ImportFile, 3, "", "sandbox-fs: invalid path: app/link", "invalid path: app/link"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newImportEngine(t,
				importScript{exitCode: tc.exitCode, stdout: tc.stdout, stderr: tc.stderr},
				importScript{exitCode: 0},
			)
			journal := newTestJournal(t)
			rec := recordingImport("op-5", "app/data", tc.kind, payload)
			recoverer := newTestRecoverer(t, engine, journal)

			result, err := recoverer.Recover(context.Background(), rec)
			if err != nil {
				t.Fatalf("Recover: %v", err)
			}
			if result.Outcome != RecoveryUnknown {
				t.Fatalf("Outcome = %q, want %q (detail: %s)", result.Outcome, RecoveryUnknown, result.Detail)
			}
			if !strings.Contains(result.Detail, tc.wantDetail) {
				t.Errorf("Detail = %q, want it to contain %q", result.Detail, tc.wantDetail)
			}
			if !result.StagingRemoved {
				t.Error("StagingRemoved = false, want true")
			}
			assertRunArgs(t, engine.observed(),
				[]string{"read", "app/data"},
				[]string{"discard", rec.StagingPath},
			)
		})
	}
}

func TestRecovererReportsNotPublishedForAbsentArchive(t *testing.T) {
	engine := newImportEngine(t,
		importScript{exitCode: 9, stderr: "sandbox-fs: path not found: docs"},
		importScript{exitCode: 0},
	)
	recoverer := newTestRecoverer(t, engine, newTestJournal(t))
	rec := recordingImport("op-6", "docs", ImportArchive, "archive bytes")

	result, err := recoverer.Recover(context.Background(), rec)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if result.Outcome != RecoveryNotPublished || !result.StagingRemoved {
		t.Fatalf("result = %+v, want not_published with staging removed", result)
	}
	assertRunArgs(t, engine.observed(),
		[]string{"read", "docs"},
		[]string{"discard", rec.StagingPath},
	)
}

func TestRecovererRefusesUnsafeOrIncompleteRecords(t *testing.T) {
	valid := recordingImport("op-7", "app/data.txt", ImportFile, "payload")
	cases := []struct {
		name   string
		mutate func(*ImportRequest)
		want   string
	}{
		{"missing staging path", func(r *ImportRequest) { r.StagingPath = "" }, "recorded staging path"},
		{"unrelated staging path", func(r *ImportRequest) { r.StagingPath = "app/notes.txt" }, "service-assigned"},
		{"user hidden file", func(r *ImportRequest) { r.StagingPath = ".env" }, "service-assigned"},
		{"uppercase hex", func(r *ImportRequest) {
			r.StagingPath = ".execnook-import-" + strings.Repeat("ABCDEF0123456789", 2) + ".tmp"
		}, "service-assigned"},
		{"wrong suffix for file", func(r *ImportRequest) {
			r.StagingPath = ".execnook-import-" + strings.Repeat("0123456789abcdef", 2) + ".d"
		}, "service-assigned"},
		{"staging equals target", func(r *ImportRequest) { r.Target = r.StagingPath }, "is the target"},
		{"escaping staging", func(r *ImportRequest) { r.StagingPath = "../" + r.StagingPath }, "escapes the workspace"},
		{"absolute target", func(r *ImportRequest) { r.Target = "/etc/passwd" }, "absolute"},
		{"unknown kind", func(r *ImportRequest) { r.Kind = "symlink" }, "unknown import kind"},
		{"malformed digest", func(r *ImportRequest) { r.Object.SHA256 = "not-a-digest" }, "SHA-256"},
		{"zero attempt", func(r *ImportRequest) { r.Attempt = 0 }, "attempt"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newImportEngine(t)
			recoverer := newTestRecoverer(t, engine, newTestJournal(t))
			rec := valid
			tc.mutate(&rec)
			if _, err := recoverer.Recover(context.Background(), rec); !errors.Is(err, ErrImportInvalidRequest) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want ErrImportInvalidRequest containing %q", err, tc.want)
			}
			if runs := engine.observed(); len(runs) != 0 {
				t.Errorf("helper runs = %d, want 0 for a rejected record", len(runs))
			}
			if err := recoverer.journal.Record(rec); !errors.Is(err, ErrImportInvalidRequest) {
				t.Errorf("journal.Record error = %v, want ErrImportInvalidRequest", err)
			}
		})
	}
}

func TestRecovererHoldsTheWorkspaceExclusively(t *testing.T) {
	engine := newImportEngine(t,
		importScript{exitCode: 9},
		importScript{exitCode: 0},
		importScript{exitCode: 0, stdout: "payload"},
		importScript{exitCode: 0},
	)
	journal := newTestJournal(t)
	lockDir := filepath.Join(t.TempDir(), "locks")
	helper := newTestImporter(t, engine).Helper()
	recoverer, err := NewRecoverer(helper, lockDir, journal)
	if err != nil {
		t.Fatalf("NewRecoverer: %v", err)
	}
	rec := recordingImport("op-8", "app/data.txt", ImportFile, "payload")

	held, err := acquireWorkspaceLock(lockDir, rec.Workspace)
	if err != nil {
		t.Fatalf("acquireWorkspaceLock: %v", err)
	}

	result, err := recoverer.Recover(context.Background(), rec)
	if !errors.Is(err, ErrRecoveryBusy) {
		t.Fatalf("Recover error = %v, want ErrRecoveryBusy", err)
	}
	if result.Outcome != "" {
		t.Errorf("Outcome = %q, want empty while the workspace is busy", result.Outcome)
	}
	if runs := engine.observed(); len(runs) != 0 {
		t.Errorf("helper runs = %d, want 0 while the workspace is busy", len(runs))
	}

	// Another workspace is a different lock and is not blocked.
	other := recordingImport("op-9", "app/other.txt", ImportFile, "payload")
	other.Workspace = "/srv/execnook-workspaces/sbx-2"
	if res, err := recoverer.Recover(context.Background(), other); err != nil || res.Outcome != RecoveryNotPublished {
		t.Fatalf("other workspace Recover = %+v, %v; want not_published", res, err)
	}

	if err := held.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	// The lock is reusable after release: the same workspace now recovers.
	result, err = recoverer.Recover(context.Background(), rec)
	if err != nil {
		t.Fatalf("Recover after release: %v", err)
	}
	if result.Outcome != RecoveryPublished {
		t.Fatalf("Outcome = %q, want %q (detail: %s)", result.Outcome, RecoveryPublished, result.Detail)
	}
}

func TestRecovererLeavesInconclusiveAttemptsRecorded(t *testing.T) {
	cases := []struct {
		name   string
		script importScript
	}{
		{"helper cannot inspect (io error)", importScript{exitCode: 8, stderr: "sandbox-fs: read app/data.txt: input/output error"}},
		{"helper refuses to start", importScript{failStart: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newImportEngine(t, tc.script)
			journal := newTestJournal(t)
			rec := recordingImport("op-10", "app/data.txt", ImportFile, "payload")
			if err := journal.Record(rec); err != nil {
				t.Fatalf("Record: %v", err)
			}
			recoverer := newTestRecoverer(t, engine, journal)

			result, err := recoverer.Recover(context.Background(), rec)
			if err == nil {
				t.Fatalf("Recover succeeded with %+v, want an inconclusive error", result)
			}
			if result.Outcome != "" || result.StagingRemoved {
				t.Errorf("result = %+v, want no outcome and no staging removal", result)
			}
			assertRunArgs(t, engine.observed(), []string{"read", "app/data.txt"})
			pending, pendingErr := journal.Pending()
			if pendingErr != nil {
				t.Fatalf("Pending: %v", pendingErr)
			}
			if len(pending) != 1 || pending[0].StagingPath != rec.StagingPath {
				t.Errorf("pending = %+v, want the record kept for a later retry", pending)
			}
		})
	}
}

func TestRecovererKeepsRecordWhenStagingCannotBeDiscarded(t *testing.T) {
	engine := newImportEngine(t,
		importScript{exitCode: 9},
		importScript{exitCode: 7, stderr: "sandbox-fs: workspace resource limit exceeded: discard"},
	)
	journal := newTestJournal(t)
	rec := recordingImport("op-11", "app/data.txt", ImportFile, "payload")
	if err := journal.Record(rec); err != nil {
		t.Fatalf("Record: %v", err)
	}
	recoverer := newTestRecoverer(t, engine, journal)

	result, err := recoverer.Recover(context.Background(), rec)
	if err == nil || !strings.Contains(err.Error(), "discard") {
		t.Fatalf("Recover error = %v, want the discard failure", err)
	}
	if result.Outcome != RecoveryNotPublished || result.StagingRemoved {
		t.Errorf("result = %+v, want not_published with StagingRemoved=false", result)
	}
	pending, _ := journal.Pending()
	if len(pending) != 1 {
		t.Fatalf("pending = %d records, want 1 kept for retry", len(pending))
	}

	// The next recovery run with a working helper completes the same attempt.
	retryEngine := newImportEngine(t,
		importScript{exitCode: 9},
		importScript{exitCode: 0},
	)
	retry := newTestRecoverer(t, retryEngine, journal)
	results, err := retry.RecoverPending(context.Background())
	if err != nil {
		t.Fatalf("RecoverPending: %v", err)
	}
	if len(results) != 1 || results[0].Outcome != RecoveryNotPublished || !results[0].StagingRemoved {
		t.Fatalf("results = %+v, want one not_published result with staging removed", results)
	}
	if pending, _ := journal.Pending(); len(pending) != 0 {
		t.Errorf("journal still holds %d records after the retry", len(pending))
	}
}

func TestRecovererRecoversEveryPendingRecord(t *testing.T) {
	engine := newImportEngine(t,
		importScript{exitCode: 0, stdout: "first"},
		importScript{exitCode: 0},
		importScript{exitCode: 9},
		importScript{exitCode: 0},
	)
	journal := newTestJournal(t)
	first := recordingImport("op-a", "one.txt", ImportFile, "first")
	second := recordingImport("op-b", "two.txt", ImportArchive, "second")
	// Record out of order to prove Pending's stable ordering by identity.
	if err := journal.Record(second); err != nil {
		t.Fatalf("Record second: %v", err)
	}
	if err := journal.Record(first); err != nil {
		t.Fatalf("Record first: %v", err)
	}
	recoverer := newTestRecoverer(t, engine, journal)

	results, err := recoverer.RecoverPending(context.Background())
	if err != nil {
		t.Fatalf("RecoverPending: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("results = %d, want 2", len(results))
	}
	if results[0].TaskID != "op-a" || results[0].Outcome != RecoveryPublished {
		t.Errorf("first result = %+v, want op-a published", results[0])
	}
	if results[1].TaskID != "op-b" || results[1].Outcome != RecoveryNotPublished {
		t.Errorf("second result = %+v, want op-b not_published", results[1])
	}
	if pending, _ := journal.Pending(); len(pending) != 0 {
		t.Errorf("journal still holds %d records", len(pending))
	}
}

func TestRecoveryJournalPersistsAndValidatesRecords(t *testing.T) {
	journal := newTestJournal(t)
	first := recordingImport("op-j1", "app/a.txt", ImportFile, "alpha")
	nested := recordingImport("op-j2", "docs", ImportArchive, "beta")
	nested.StagingPath = "docs/" + nested.StagingPath
	if err := journal.Record(first); err != nil {
		t.Fatalf("Record first: %v", err)
	}
	if err := journal.Record(nested); err != nil {
		t.Fatalf("Record archive: %v", err)
	}
	entries, err := os.ReadDir(journal.Dir())
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("journal entries = %d, want 2 without leftover temporary files", len(entries))
	}
	for _, entry := range entries {
		info, statErr := entry.Info()
		if statErr != nil {
			t.Fatalf("stat journal entry: %v", statErr)
		}
		if info.Mode().Perm() != 0o600 {
			t.Errorf("journal record mode = %v, want 0600", info.Mode().Perm())
		}
	}

	// A fresh handle on the same directory sees the persisted records.
	reopened, err := NewRecoveryJournal(journal.Dir())
	if err != nil {
		t.Fatalf("reopen journal: %v", err)
	}
	pending, err := reopened.Pending()
	if err != nil {
		t.Fatalf("Pending: %v", err)
	}
	if len(pending) != 2 || pending[0].TaskID != "op-j1" || pending[1].TaskID != "op-j2" {
		t.Fatalf("pending = %+v, want op-j1 then op-j2", pending)
	}
	if pending[0].StagingPath != first.StagingPath || pending[0].Target != first.Target || pending[0].Object != first.Object || pending[0].Attempt != first.Attempt || pending[0].Workspace != first.Workspace {
		t.Errorf("decoded record = %+v, want %+v", pending[0], first)
	}
	if pending[1].StagingPath != nested.StagingPath || pending[1].Kind != ImportArchive {
		t.Errorf("decoded archive record = %+v", pending[1])
	}

	// Recording the same attempt again replaces its record in place.
	first.Object.SizeBytes++
	if err := reopened.Record(first); err != nil {
		t.Fatalf("re-record: %v", err)
	}
	pending, _ = reopened.Pending()
	if len(pending) != 2 || pending[0].Object.SizeBytes != first.Object.SizeBytes {
		t.Errorf("record was not replaced: %+v", pending)
	}

	if err := reopened.Remove("op-j1", first.Attempt); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if err := reopened.Remove("op-j1", first.Attempt); err != nil {
		t.Fatalf("Remove absent: %v", err)
	}
	if pending, _ := reopened.Pending(); len(pending) != 1 || pending[0].TaskID != "op-j2" {
		t.Errorf("pending after removal = %+v", pending)
	}

	// Records without a service-assigned staging path are never written.
	bad := first
	bad.StagingPath = ""
	if err := reopened.Record(bad); !errors.Is(err, ErrImportInvalidRequest) {
		t.Errorf("Record without staging path error = %v, want ErrImportInvalidRequest", err)
	}

	// A corrupt record is reported, not skipped or deleted.
	corruptPath := filepath.Join(reopened.Dir(), "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff.json")
	if err := os.WriteFile(corruptPath, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write corrupt record: %v", err)
	}
	if _, err := reopened.Pending(); !errors.Is(err, ErrImportJournalCorrupt) {
		t.Errorf("Pending with a corrupt record error = %v, want ErrImportJournalCorrupt", err)
	}
	if _, err := os.Stat(corruptPath); err != nil {
		t.Errorf("corrupt record must stay in place for inspection: %v", err)
	}
}

func TestImporterWithJournalClearsTheRecordOnConclusiveOutcomes(t *testing.T) {
	cases := []struct {
		name     string
		script   importScript
		wantErr  error
		wantPub  bool
		wantRuns int // successful imports plus the helper's own attempt
	}{
		{"published", importScript{exitCode: 0}, nil, true, 1},
		{"classified failure", importScript{exitCode: 7, stderr: "sandbox-fs: workspace resource limit exceeded"}, ErrImportResourceExhausted, false, 1},
		{"timeout with working discard", importScript{holdWait: true}, ErrHelperTimeout, false, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newImportEngine(t, tc.script, importScript{exitCode: 0})
			journal := newTestJournal(t)
			helper, err := NewHelper(HelperOptions{
				Lifecycle:    startImportEngine(t, engine),
				NodeID:       "node-a",
				Timeout:      150 * time.Millisecond,
				CleanupGrace: 50 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("NewHelper: %v", err)
			}
			importer, err := NewImporterWithJournal(helper, journal)
			if err != nil {
				t.Fatalf("NewImporterWithJournal: %v", err)
			}
			importer.random = fixedRandom(0x11)
			req := testImportRequest("app/data.txt", ImportFile, "payload")
			result, importErr := importer.Import(context.Background(), req, strings.NewReader("payload"))
			if tc.wantErr == nil {
				if importErr != nil {
					t.Fatalf("Import error = %v, want nil", importErr)
				}
			} else if !errors.Is(importErr, tc.wantErr) {
				t.Fatalf("Import error = %v, want %v", importErr, tc.wantErr)
			}
			if result.Published != tc.wantPub {
				t.Errorf("Published = %v, want %v", result.Published, tc.wantPub)
			}
			if runs := engine.observed(); len(runs) != tc.wantRuns {
				t.Errorf("helper runs = %d, want %d", len(runs), tc.wantRuns)
			}
			if pending, err := journal.Pending(); err != nil || len(pending) != 0 {
				t.Errorf("journal pending = %+v, %v; want empty after a conclusive outcome", pending, err)
			}
		})
	}
}

func TestImporterWithJournalRefusesToStartWithoutARecord(t *testing.T) {
	engine := newImportEngine(t, importScript{exitCode: 0})
	journal := newTestJournal(t)
	dir := journal.Dir()
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("remove journal dir: %v", err)
	}
	importer, err := NewImporterWithJournal(newTestImporter(t, engine).Helper(), journal)
	if err != nil {
		t.Fatalf("NewImporterWithJournal: %v", err)
	}
	req := testImportRequest("app/data.txt", ImportFile, "payload")
	result, importErr := importer.Import(context.Background(), req, strings.NewReader("payload"))
	if importErr == nil || !strings.Contains(importErr.Error(), "cannot record the attempt") {
		t.Fatalf("Import error = %v, want the journal failure", importErr)
	}
	if result.Published {
		t.Error("Published = true without a durable record")
	}
	if runs := engine.observed(); len(runs) != 0 {
		t.Errorf("helper runs = %d, want 0 when the attempt could not be recorded", len(runs))
	}
}

func TestImporterCrashRecordIsRecoveredAfterRestart(t *testing.T) {
	// The worker starts an import, the helper hangs, the worker's context is
	// cancelled, and the best-effort discard cannot run either: the process
	// "dies" with the record still in the journal.
	engine := newImportEngine(t,
		importScript{holdWait: true},
		importScript{failStart: true},
	)
	journal := newTestJournal(t)
	importer, err := NewImporterWithJournal(newTestImporter(t, engine, func(o *HelperOptions) {
		o.Timeout = 10 * time.Second
		o.CleanupGrace = 50 * time.Millisecond
	}).Helper(), journal)
	if err != nil {
		t.Fatalf("NewImporterWithJournal: %v", err)
	}
	importer.random = fixedRandom(0x22)
	payload := "durable payload"
	req := testImportRequest("app/data.txt", ImportFile, payload)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, importErr := importer.Import(ctx, req, strings.NewReader(payload))
		done <- importErr
	}()

	// Wait until the attempt is durable, then let the "worker" die.
	deadline := time.After(5 * time.Second)
	for {
		pending, pendingErr := journal.Pending()
		if pendingErr != nil {
			t.Fatalf("Pending: %v", pendingErr)
		}
		if len(pending) == 1 && len(engine.observed()) == 1 {
			// The record is durable and the helper container is running.
			if pending[0].StagingPath == "" || pending[0].Target != "app/data.txt" {
				t.Fatalf("pending record = %+v", pending[0])
			}
			break
		}
		select {
		case <-deadline:
			t.Fatal("the import attempt was never recorded in the journal")
		case <-time.After(5 * time.Millisecond):
		}
	}
	cancel()
	select {
	case importErr := <-done:
		if importErr == nil {
			t.Fatal("Import succeeded although its helper never returned")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Import did not return after cancellation")
	}

	// The discard could not run, so the record is still pending for recovery.
	pending, err := journal.Pending()
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending after crash = %+v, %v; want the record kept", pending, err)
	}
	staging := pending[0].StagingPath

	// A restarted worker recovers: the target is absent, so nothing was
	// published and the recorded staging path is reclaimed.
	restartEngine := newImportEngine(t,
		importScript{exitCode: 9},
		importScript{exitCode: 0},
	)
	recoverer := newTestRecoverer(t, restartEngine, journal)
	results, err := recoverer.RecoverPending(context.Background())
	if err != nil {
		t.Fatalf("RecoverPending: %v", err)
	}
	if len(results) != 1 || results[0].Outcome != RecoveryNotPublished || !results[0].StagingRemoved {
		t.Fatalf("results = %+v, want one not_published result with staging reclaimed", results)
	}
	if results[0].StagingPath != staging || results[0].Target != "app/data.txt" {
		t.Errorf("recovered identity = %+v, want staging %s", results[0], staging)
	}
	assertRunArgs(t, restartEngine.observed(),
		[]string{"read", "app/data.txt"},
		[]string{"discard", staging},
	)
	if pending, _ := journal.Pending(); len(pending) != 0 {
		t.Errorf("journal still holds %d records after recovery", len(pending))
	}
}

func TestRecovererConfirmsAPublishedFileAfterACrashAcrossRestart(t *testing.T) {
	// The helper published the file before the worker died, so the target now
	// holds exactly the declared bytes. Recovery must confirm the publication
	// by digest instead of reporting an unknown outcome.
	payload := "already published"
	journal := newTestJournal(t)
	rec := recordingImport("op-crash", "app/data.txt", ImportFile, payload)
	if err := journal.Record(rec); err != nil {
		t.Fatalf("Record: %v", err)
	}
	engine := newImportEngine(t,
		importScript{exitCode: 0, stdout: payload},
		importScript{exitCode: 0},
	)
	recoverer := newTestRecoverer(t, engine, journal)
	results, err := recoverer.RecoverPending(context.Background())
	if err != nil {
		t.Fatalf("RecoverPending: %v", err)
	}
	if len(results) != 1 || results[0].Outcome != RecoveryPublished {
		t.Fatalf("results = %+v, want one published result", results)
	}
	if results[0].ObservedDigest != payloadDigest(payload) {
		t.Errorf("ObservedDigest = %q, want %q", results[0].ObservedDigest, payloadDigest(payload))
	}
}
