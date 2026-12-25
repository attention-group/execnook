package objectstore

// Reclaiming expired staging objects.
//
// Staging objects are never published directly. An upload reserves a key in
// the control-plane database before the bytes are written, and the database
// row is what makes the object live until the import consumes it or the upload
// expires. A crash, a lost response, or an expired upload therefore leaves
// objects in the staging namespace that no row names any more. The staging
// reclaimer removes those leftovers, and only those, under three safety
// conditions:
//
//   - the cleanup gate confirms the database is available for reference
//     decisions (recovery or migration in progress pauses every pass);
//   - the service listing of the staging namespace is complete (a failed or
//     truncated listing pauses the pass rather than deleting from a partial
//     view);
//   - for each candidate the reference source answers that no live upload,
//     import or export still names the key. An unreachable or uncertain
//     reference source pauses the rest of the pass immediately; no answer is
//     never read as "unreferenced".
//
// In addition a staging object is only eligible once it is older than the
// reclaimer's grace age, so a just-written object whose database transaction
// is still being acknowledged on another connection cannot be mistaken for a
// leftover. Deletion is idempotent: an object that is already gone counts as
// reclaimed, so a pass interrupted after a delete can simply run again.

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrCleanupPaused is joined into a staging sweep's pause error when a safety
// condition stopped the cleanup. Callers and tests can recognize a paused pass
// with errors.Is, and read the reason from the result.
var ErrCleanupPaused = errors.New("objectstore: cleanup paused")

// CleanupGate reports whether the control-plane database is in a state where
// reference answers can be trusted. A non-nil error (database recovering,
// migration running, reference reconciliation unfinished) pauses staging
// cleanup for every key on the node.
type CleanupGate interface {
	CleanupReady(ctx context.Context) error
}

// CleanupGateFunc adapts a function to CleanupGate.
type CleanupGateFunc func(ctx context.Context) error

// CleanupReady implements CleanupGate.
func (f CleanupGateFunc) CleanupReady(ctx context.Context) error { return f(ctx) }

// StagingReclaimerOptions tunes one staging reclaimer. Zero fields take safe
// defaults; a negative age or page budget is refused.
type StagingReclaimerOptions struct {
	// Now is the clock used to judge age. Zero means time.Now; tests inject
	// a fixed clock.
	Now func() time.Time
	// MinAge is how old a staging object must be before it can be reclaimed
	// as orphaned. Zero means one hour. It is a grace window against a live
	// upload whose database acknowledgement is still in flight.
	MinAge time.Duration
	// MaxPages bounds the listing pages one sweep reads. Zero means 1000.
	MaxPages int
	// PageSize asks the service for at most this many keys per page. Zero
	// leaves the service default.
	PageSize int
}

const defaultStagingMinAge = time.Hour

// StagingReclaimer sweeps orphaned staging objects from the service.
type StagingReclaimer struct {
	client  *Client
	refs    ReferenceChecker
	gate    CleanupGate
	now     func() time.Time
	minAge  time.Duration
	maxPage int
	pageLen int
}

// NewStagingReclaimer builds a reclaimer. The client, the reference source and
// the cleanup gate are all required: staging objects are never deleted without
// a gate answer, a complete listing and a reference answer for the key.
func NewStagingReclaimer(client *Client, refs ReferenceChecker, gate CleanupGate, opts StagingReclaimerOptions) (*StagingReclaimer, error) {
	if client == nil {
		return nil, errors.New("objectstore: a staging reclaimer needs an object store client")
	}
	if refs == nil {
		return nil, errors.New("objectstore: a staging reclaimer needs a reference source; objects are never reclaimed without one")
	}
	if gate == nil {
		return nil, errors.New("objectstore: a staging reclaimer needs a cleanup gate; cleanup pauses while the database is recovering")
	}
	if opts.MinAge < 0 {
		return nil, fmt.Errorf("objectstore: staging minimum age %s is negative", opts.MinAge)
	}
	if opts.MaxPages < 0 {
		return nil, fmt.Errorf("objectstore: staging page budget %d is negative", opts.MaxPages)
	}
	if opts.PageSize < 0 {
		return nil, fmt.Errorf("objectstore: staging page size %d is negative", opts.PageSize)
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	minAge := opts.MinAge
	if minAge == 0 {
		minAge = defaultStagingMinAge
	}
	maxPages := opts.MaxPages
	if maxPages == 0 {
		maxPages = 1000
	}
	return &StagingReclaimer{
		client:  client,
		refs:    refs,
		gate:    gate,
		now:     now,
		minAge:  minAge,
		maxPage: maxPages,
		pageLen: opts.PageSize,
	}, nil
}

// StagingFailure records one object that could not be reclaimed.
type StagingFailure struct {
	Key string
	Err error
}

// StagingSweepResult reports what one Sweep pass observed and did.
type StagingSweepResult struct {
	// Paused means a safety condition stopped the pass. No object is deleted
	// after the condition was observed.
	Paused bool
	// PauseReason is an operator-facing explanation when Paused is true.
	PauseReason string
	// PauseErr carries the underlying error when Paused is true; it joins
	// ErrCleanupPaused for conditions that are safety pauses.
	PauseErr error
	// Listed is the number of keys the namespace listing returned.
	Listed int
	// ListComplete reports whether the listing covered the whole namespace.
	ListComplete bool
	// Referenced counts keys the database still names.
	Referenced int
	// TooYoung counts keys skipped because they are inside the grace age or
	// carry no readable modification time.
	TooYoung int
	// Ignored counts keys that do not belong to this client's staging
	// namespace (defensive: the listing prefix already excludes them).
	Ignored int
	// Deleted counts keys removed or already absent on the service.
	Deleted int
	// Failures lists objects whose deletion failed.
	Failures []StagingFailure
}

// Sweep lists the staging namespace and reclaims expired orphaned objects in
// key order. It changes nothing when the gate, the listing, or any reference
// answer is not trustworthy, and stops at the first uncertain answer so the
// remaining keys are left for a later, healthy pass.
func (r *StagingReclaimer) Sweep(ctx context.Context) (StagingSweepResult, error) {
	var result StagingSweepResult

	pause := func(reason string, err error) (StagingSweepResult, error) {
		result.Paused = true
		result.PauseReason = reason
		if err != nil {
			result.PauseErr = errors.Join(ErrCleanupPaused, err)
		} else {
			result.PauseErr = ErrCleanupPaused
		}
		return result, result.PauseErr
	}

	if err := ctx.Err(); err != nil {
		return pause("sweep context ended before it started", err)
	}
	if err := r.gate.CleanupReady(ctx); err != nil {
		return pause("cleanup gate closed: database not ready for reference decisions", err)
	}

	listing, err := r.client.ListObjects(ctx, NamespaceStaging, ListOptions{MaxPages: r.maxPage, PageSize: r.pageLen})
	if err != nil {
		return pause("staging namespace listing failed", err)
	}
	result.Listed = len(listing.Objects)
	result.ListComplete = listing.Complete
	if !listing.Complete {
		return pause("staging namespace listing is incomplete", fmt.Errorf("%w: listing stopped after %d objects in %d pages", ErrIncompleteListing, len(listing.Objects), listing.Pages))
	}

	now := r.now()
	for _, obj := range listing.Objects {
		if err := ctx.Err(); err != nil {
			return pause("sweep context ended", err)
		}
		if !r.client.keyInNamespace(NamespaceStaging, obj.Key) {
			result.Ignored++
			continue
		}
		if obj.LastModified.IsZero() || now.Sub(obj.LastModified) < r.minAge {
			result.TooYoung++
			continue
		}
		referenced, err := r.refs.Referenced(ctx, obj.Key)
		if err != nil {
			return pause(fmt.Sprintf("object references are unknown for %s; remaining staging cleanup paused", obj.Key), err)
		}
		if referenced {
			result.Referenced++
			continue
		}
		if _, err := r.client.Delete(ctx, obj.Key); err != nil {
			result.Failures = append(result.Failures, StagingFailure{Key: obj.Key, Err: err})
			return pause(fmt.Sprintf("delete failed for %s; remaining staging cleanup paused", obj.Key), err)
		}
		result.Deleted++
	}
	return result, nil
}

// ErrIncompleteListing marks a listing that is a partial view of the namespace.
var ErrIncompleteListing = errors.New("objectstore: object listing is incomplete")
