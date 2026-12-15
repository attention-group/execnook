package objectstore

// Reconciling incomplete object writes.
//
// Every write the node starts is recorded first (write.go) and then committed
// on an S3-compatible service. The commit lives on the service while the
// decision to publish lives in the control-plane database, so a crash, a lost
// response, or a failed abort leaves the two disagreeing. This file settles
// those disagreements without guessing:
//
//   - confirm: the object exists and reads back with the sealed size and
//     digest. The write happened; the record says so and the caller can
//     persist the confirmation it never got to write. Truth wins over expiry:
//     an object whose digest matches is never reclaimed.
//   - retry: the service holds no matching object yet and the write is still
//     inside its window. Nothing is mutated; the owner retries the upload (a
//     retry reuses the same key and record). Leftover parts are reported so the
//     retry knows they exist, but are not aborted under an in-flight retry.
//   - reclaim: the window has passed and the write cannot be confirmed. Only
//     then, and only after the reference source answers that no live operation
//     still points at the key, are leftover multipart uploads aborted, the
//     object deleted, and the record settled. Cleanup is ordered abort → delete
//     → settle, and the record outlives a failed step so the next pass resumes.
//   - paused: the reference source cannot answer (database recovering, query
//     failed). Reclaim pauses and the record stays pending. A recovered
//     database must not be raced by a reclaimer that cannot see live rows.
//   - blocked: the record or the service state needs a human — a key outside
//     the record's namespace, a still-referenced key past its deadline, or a
//     response the reconciler could not read. Nothing destructive happens.
//
// The reconciler is split into Inspect (read-only, produces the plan shown to
// an operator and asserted in tests) and Recover (executes confirm/reclaim).
// Both are idempotent: a second pass over settled records is empty, and a pass
// after a partial failure resumes from the first unsettled step.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

// ErrReferenceUnknown is the canonical error a ReferenceChecker returns (or
// wraps) when it cannot tell whether a key is referenced. The reconciler
// pauses reclaim on any checker error; this sentinel lets callers and tests
// recognize the paused case without matching message text.
var ErrReferenceUnknown = errors.New("objectstore: object references are unknown")

// ReferenceChecker answers whether a key is still referenced by a live
// operation in the control-plane database. It is a required dependency: an
// object is never deleted on the node's own assumption that nobody wants it.
// Any error means "unknown" and pauses reclaim for that key.
type ReferenceChecker interface {
	Referenced(ctx context.Context, key string) (bool, error)
}

// ReferenceCheckerFunc adapts a function to ReferenceChecker.
type ReferenceCheckerFunc func(ctx context.Context, key string) (bool, error)

// Referenced implements ReferenceChecker.
func (f ReferenceCheckerFunc) Referenced(ctx context.Context, key string) (bool, error) {
	return f(ctx, key)
}

// ReconcileAction is what the reconciler decided for one pending record.
type ReconcileAction string

const (
	// ActionConfirm means the object matches the sealed size and digest.
	ActionConfirm ReconcileAction = "confirm"
	// ActionRetry means the write is uncommitted and still inside its window;
	// the owner should retry the upload.
	ActionRetry ReconcileAction = "retry"
	// ActionReclaim means the write expired unconfirmed and unreferenced; its
	// leftovers are removed on the service and the record settled.
	ActionReclaim ReconcileAction = "reclaim"
	// ActionPaused means reclaim could not be decided because the reference
	// source did not answer. The record stays pending.
	ActionPaused ReconcileAction = "paused"
	// ActionBlocked means a human must look: the record is malformed, the key
	// is still referenced past its deadline, or an inspection call failed.
	ActionBlocked ReconcileAction = "blocked"
)

// Decision is the reconciler's judgment of one pending write record.
type Decision struct {
	// Record is the pending record this decision is about.
	Record WriteRecord
	// Action is what should happen.
	Action ReconcileAction
	// Reason explains the action in a sentence fit for an operator.
	Reason string
	// Err is set when the decision could not be reached cleanly (inspection
	// failure) or when a malformed record was refused. It is nil for retry and
	// paused, which are ordinary outcomes.
	Err error
	// ObjectExists and ObjectSize describe the committed object, if any.
	ObjectExists bool
	ObjectSize   int64
	// Incomplete lists the service's multipart uploads for the exact key.
	Incomplete []MultipartUpload
}

// ReconcilePlan is the read-only result of Inspect.
type ReconcilePlan struct {
	Decisions []Decision
}

// Actionable returns the decisions Recover would mutate.
func (p ReconcilePlan) Actionable() []Decision {
	out := make([]Decision, 0, len(p.Decisions))
	for _, d := range p.Decisions {
		if d.Action == ActionConfirm || d.Action == ActionReclaim {
			out = append(out, d)
		}
	}
	return out
}

// Retryable returns the writes the owner should retry.
func (p ReconcilePlan) Retryable() []Decision {
	out := make([]Decision, 0, len(p.Decisions))
	for _, d := range p.Decisions {
		if d.Action == ActionRetry {
			out = append(out, d)
		}
	}
	return out
}

// NeedsAttention returns decisions an operator has to look at.
func (p ReconcilePlan) NeedsAttention() []Decision {
	out := make([]Decision, 0, len(p.Decisions))
	for _, d := range p.Decisions {
		if d.Action == ActionBlocked {
			out = append(out, d)
		}
	}
	return out
}

// Outcome is what Recover did for one decision.
type Outcome struct {
	Decision Decision
	// Done means the record reached the state the action asked for.
	Done bool
	// Skipped means Recover left the record untouched (retry, paused, blocked,
	// already settled, or a re-check that changed the answer).
	Skipped bool
	// Confirmed means the record was settled as confirmed.
	Confirmed bool
	// Reclaimed means the record was settled as reclaimed.
	Reclaimed bool
	// AbortedUploads counts leftover multipart uploads aborted this pass.
	AbortedUploads int
	// DeletedObject reports whether a committed object was actually removed
	// (false when none existed or it was already gone).
	DeletedObject bool
	Detail        string
	Err           error
}

// ReconcileResult is the outcome of Recover.
type ReconcileResult struct {
	Plan     ReconcilePlan
	Outcomes []Outcome
}

// Confirmed counts records settled as confirmed this pass.
func (r ReconcileResult) Confirmed() int {
	return r.count(func(o Outcome) bool { return o.Confirmed })
}

// Reclaimed counts records settled as reclaimed this pass.
func (r ReconcileResult) Reclaimed() int {
	return r.count(func(o Outcome) bool { return o.Reclaimed })
}

// Failed counts outcomes that hit an error (inspection or execution).
func (r ReconcileResult) Failed() int {
	return r.count(func(o Outcome) bool { return o.Err != nil })
}

// Complete reports whether every decision was carried out without error.
func (r ReconcileResult) Complete() bool { return r.Failed() == 0 }

func (r ReconcileResult) count(match func(Outcome) bool) int {
	n := 0
	for _, o := range r.Outcomes {
		if match(o) {
			n++
		}
	}
	return n
}

// ReconcilerOptions tunes one reconciler. Zero fields take safe defaults.
type ReconcilerOptions struct {
	// Now is the clock used to judge deadlines and settle records. Zero means
	// time.Now; tests inject a fixed clock.
	Now func() time.Time
}

// Reconciler settles pending object writes against the service.
type Reconciler struct {
	client *Client
	store  *WriteStore
	refs   ReferenceChecker
	now    func() time.Time
}

// NewReconciler builds a reconciler. All three dependencies are required: the
// client to read and clean the service, the store to find pending writes, and
// the reference source without which nothing may be reclaimed.
func NewReconciler(client *Client, store *WriteStore, refs ReferenceChecker, opts ReconcilerOptions) (*Reconciler, error) {
	if client == nil {
		return nil, errors.New("objectstore: a reconcile needs an object store client")
	}
	if store == nil {
		return nil, errors.New("objectstore: a reconcile needs a write record store")
	}
	if refs == nil {
		return nil, errors.New("objectstore: a reconcile needs a reference source; objects are never reclaimed without one")
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Reconciler{client: client, store: store, refs: refs, now: now}, nil
}

// keyInNamespace reports whether key is exactly an object of ns for this
// client's configured prefix (prefix + "/" + ns + "/" + id...). It is stricter
// than the store's own check so a hand-edited record cannot make reconcile
// abort or delete an object in another object family.
func (c *Client) keyInNamespace(ns Namespace, key string) bool {
	if !validNamespace(ns) {
		return false
	}
	rest := key
	if c.cfg.Prefix != "" {
		prefix := strings.TrimSuffix(c.cfg.Prefix, "/") + "/"
		if !strings.HasPrefix(rest, prefix) {
			return false
		}
		rest = strings.TrimPrefix(rest, prefix)
	}
	return strings.HasPrefix(rest, string(ns)+"/") && len(rest) > len(ns)+1
}

// Inspect reads the store and the service and returns the decisions without
// changing anything: no upload is aborted, no object deleted, no record
// written. A failure to list the store is returned as an error (there is no
// safe conclusions without the list); failures for one record are reported as
// a blocked decision carrying the error so the other records still reconcile.
func (r *Reconciler) Inspect(ctx context.Context) (ReconcilePlan, error) {
	records, err := r.store.List()
	if err != nil {
		return ReconcilePlan{}, err
	}
	plan := ReconcilePlan{Decisions: make([]Decision, 0, len(records))}
	for _, rec := range records {
		if rec.State != WritePending {
			continue
		}
		plan.Decisions = append(plan.Decisions, r.decide(ctx, rec))
	}
	return plan, nil
}

func (r *Reconciler) decide(ctx context.Context, rec WriteRecord) Decision {
	dec := Decision{Record: rec}
	if !r.client.keyInNamespace(rec.Namespace, rec.Key) {
		dec.Action = ActionBlocked
		dec.Reason = fmt.Sprintf("key %q is not in namespace %q for this client", rec.Key, rec.Namespace)
		dec.Err = fmt.Errorf("%w: key %q is outside namespace %q", ErrInvalidWrite, rec.Key, rec.Namespace)
		return dec
	}

	info, err := r.client.Stat(ctx, rec.Key)
	switch {
	case err == nil:
		dec.ObjectExists = true
		dec.ObjectSize = info.Size
	case errors.Is(err, ErrObjectNotFound):
	default:
		dec.Action = ActionBlocked
		dec.Err = fmt.Errorf("objectstore: reconcile %s: stat %s: %w", rec.ID, rec.Key, err)
		dec.Reason = "object metadata could not be read"
		return dec
	}

	uploads, err := r.incompleteFor(ctx, rec.Key)
	if err != nil {
		dec.Action = ActionBlocked
		dec.Err = fmt.Errorf("objectstore: reconcile %s: list incomplete uploads for %s: %w", rec.ID, rec.Key, err)
		dec.Reason = "incomplete uploads could not be listed"
		return dec
	}
	dec.Incomplete = uploads

	expired := rec.Expired(r.now())
	if dec.ObjectExists {
		switch {
		case !rec.Measured():
			dec.Reason = "object exists but the write record carries no sealed digest"
		case info.Size != rec.Size:
			dec.Reason = fmt.Sprintf("object size %d does not match recorded size %d", info.Size, rec.Size)
		default:
			vererr := r.verifyDigest(ctx, rec)
			switch {
			case vererr == nil:
				dec.Action = ActionConfirm
				dec.Reason = "object committed and matches the recorded size and digest"
				return dec
			case errors.Is(vererr, ErrChecksumMismatch):
				dec.Reason = "object digest does not match the recorded digest"
			default:
				dec.Action = ActionBlocked
				dec.Err = fmt.Errorf("objectstore: reconcile %s: verify %s: %w", rec.ID, rec.Key, vererr)
				dec.Reason = "object digest could not be verified"
				return dec
			}
		}
		if !expired {
			dec.Action = ActionRetry
			return dec
		}
	} else {
		dec.Reason = "object is not committed yet"
		if !expired {
			dec.Action = ActionRetry
			return dec
		}
	}

	// Expired and not confirmable: reclaim, but only if the control plane says
	// the key is no longer referenced, and only if it answers at all.
	referenced, rerr := r.refs.Referenced(ctx, rec.Key)
	switch {
	case rerr != nil:
		dec.Action = ActionPaused
		dec.Reason = fmt.Sprintf("object references are unknown; reclaim paused: %v", rerr)
		return dec
	case referenced:
		dec.Action = ActionBlocked
		dec.Reason = "write is past its deadline but the key is still referenced by a live operation"
		return dec
	default:
		dec.Action = ActionReclaim
		dec.Reason = "write is past its deadline and unreferenced"
		return dec
	}
}

// verifyDigest streams the committed object and compares it against the sealed
// expected digest. A mismatch is ErrChecksumMismatch; anything else is a
// service failure that leaves the decision open.
func (r *Reconciler) verifyDigest(ctx context.Context, rec WriteRecord) error {
	result, err := r.client.Download(ctx, rec.Key, io.Discard, DownloadOptions{ExpectedSHA256: rec.SHA256})
	if err != nil {
		return err
	}
	if result.Size != rec.Size || result.SHA256 != rec.SHA256 || !result.Verified {
		return fmt.Errorf("%w: %s: read %d bytes / %s, recorded %d bytes / %s",
			ErrChecksumMismatch, rec.Key, result.Size, result.SHA256, rec.Size, rec.SHA256)
	}
	return nil
}

// incompleteFor lists the service's incomplete uploads whose key is exactly
// key. S3 prefix listing also returns keys that merely start with key, so the
// exact match is done here rather than trusting the prefix filter.
func (r *Reconciler) incompleteFor(ctx context.Context, key string) ([]MultipartUpload, error) {
	all, err := r.client.ListIncompleteUploads(ctx, key)
	if err != nil {
		return nil, err
	}
	out := make([]MultipartUpload, 0, len(all))
	for _, u := range all {
		if u.Key == key {
			out = append(out, u)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UploadID < out[j].UploadID })
	return out, nil
}

// Recover inspects and then carries out every confirm and reclaim decision in
// record order. A failure on one record is reported on its outcome and does
// not stop the others: each record is an independent write.
func (r *Reconciler) Recover(ctx context.Context) (ReconcileResult, error) {
	plan, err := r.Inspect(ctx)
	if err != nil {
		return ReconcileResult{}, err
	}
	result := ReconcileResult{Plan: plan, Outcomes: make([]Outcome, 0, len(plan.Decisions))}
	for _, dec := range plan.Decisions {
		var outcome Outcome
		switch dec.Action {
		case ActionConfirm:
			outcome = r.confirm(ctx, dec)
		case ActionReclaim:
			outcome = r.reclaim(ctx, dec)
		default:
			outcome = Outcome{Decision: dec, Skipped: true, Detail: dec.Reason, Err: dec.Err}
		}
		result.Outcomes = append(result.Outcomes, outcome)
	}
	return result, nil
}

func (r *Reconciler) confirm(ctx context.Context, dec Decision) Outcome {
	out := Outcome{Decision: dec}
	id := dec.Record.ID
	rec, err := r.store.Load(id)
	if err != nil {
		out.Err = err
		return out
	}
	if rec.State == WriteConfirmed {
		out.Done = true
		out.Confirmed = true
		out.Detail = "record was already confirmed"
		return out
	}
	if rec.State != WritePending {
		out.Skipped = true
		out.Detail = fmt.Sprintf("record is %s, not pending", rec.State)
		return out
	}
	// The digest was verified during Inspect. Confirm re-stats first so an
	// object that vanished between the plan and this step is not recorded as
	// confirmed on the strength of a stale read.
	info, err := r.client.Stat(ctx, rec.Key)
	if err != nil {
		out.Err = fmt.Errorf("objectstore: confirm %s: stat %s: %w", id, rec.Key, err)
		return out
	}
	if info.Size != rec.Size {
		out.Skipped = true
		out.Detail = fmt.Sprintf("object size changed to %d since it was verified", info.Size)
		return out
	}
	if info.SHA256 != "" && !strings.EqualFold(info.SHA256, rec.SHA256) {
		out.Skipped = true
		out.Detail = "object metadata digest no longer matches the record"
		return out
	}
	if _, err := r.store.Confirm(id, r.now()); err != nil {
		out.Err = err
		return out
	}
	out.Done = true
	out.Confirmed = true
	out.Detail = "confirmed: object matches the recorded size and digest"
	return out
}

func (r *Reconciler) reclaim(ctx context.Context, dec Decision) Outcome {
	out := Outcome{Decision: dec}
	id := dec.Record.ID
	rec, err := r.store.Load(id)
	if err != nil {
		out.Err = err
		return out
	}
	if rec.State == WriteReclaimed {
		out.Done = true
		out.Reclaimed = true
		out.Detail = "record was already reclaimed"
		return out
	}
	if rec.State != WritePending {
		out.Skipped = true
		out.Detail = fmt.Sprintf("record is %s, not pending", rec.State)
		return out
	}
	// The plan was computed without holding anything; ask the control plane
	// again immediately before the destructive step.
	referenced, err := r.refs.Referenced(ctx, rec.Key)
	if err != nil {
		out.Skipped = true
		out.Detail = fmt.Sprintf("reference check failed, reclaim paused: %v", err)
		return out
	}
	if referenced {
		out.Skipped = true
		out.Detail = "key is referenced by a live operation"
		return out
	}
	// Re-list rather than trusting the plan: a retry may have started a new
	// multipart upload since Inspect ran.
	uploads, err := r.incompleteFor(ctx, rec.Key)
	if err != nil {
		out.Err = fmt.Errorf("objectstore: reclaim %s: list incomplete uploads for %s: %w", id, rec.Key, err)
		return out
	}
	var abortErrs []error
	for _, u := range uploads {
		if err := r.client.AbortUpload(ctx, rec.Key, u.UploadID); err != nil {
			abortErrs = append(abortErrs, fmt.Errorf("upload %s: %w", u.UploadID, err))
			continue
		}
		out.AbortedUploads++
	}
	if len(abortErrs) > 0 {
		// Stop before deleting the object: the record stays pending so the next
		// pass lists the survivors again and finishes the cleanup.
		out.Err = fmt.Errorf("objectstore: reclaim %s: abort incomplete uploads: %w", id, errors.Join(abortErrs...))
		return out
	}
	deleted, err := r.client.Delete(ctx, rec.Key)
	if err != nil {
		out.Err = fmt.Errorf("objectstore: reclaim %s: delete %s: %w", id, rec.Key, err)
		return out
	}
	out.DeletedObject = deleted
	if _, err := r.store.Reclaim(id, r.now()); err != nil {
		out.Err = err
		return out
	}
	out.Done = true
	out.Reclaimed = true
	out.Detail = "reclaimed: incomplete uploads aborted, object removed, record settled"
	return out
}
