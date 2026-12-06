package sandbox

import (
	"errors"
	"testing"
)

func TestLifecycleTransitions(t *testing.T) {
	allowed := map[State][]State{
		Creating: {Ready, Failed, Deleting, Lost},
		Ready:    {Failed, Deleting, Lost},
		Failed:   {Deleting, Lost},
		Lost:     {Deleting},
		Deleting: {Deleted, Lost},
	}
	states := []State{Creating, Ready, Failed, Lost, Deleting, Deleted, "unknown"}

	for _, from := range states {
		for _, to := range states {
			t.Run(string(from)+"_to_"+string(to), func(t *testing.T) {
				wantAllowed := false
				for _, next := range allowed[from] {
					if next == to {
						wantAllowed = true
						break
					}
				}
				err := from.ValidateTransition(to, false)
				if wantAllowed && err != nil {
					t.Fatalf("expected transition to succeed, got %v", err)
				}
				if !wantAllowed && !errors.Is(err, ErrInvalidTransition) {
					t.Fatalf("expected ErrInvalidTransition, got %v", err)
				}
			})
		}
	}
}

func TestDeletionWaitsForCancellation(t *testing.T) {
	if err := Ready.ValidateTransition(Deleting, true); err != nil {
		t.Fatalf("starting deletion must allow cleanup to begin: %v", err)
	}
	if err := Deleting.ValidateTransition(Deleted, true); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("expected pending cancellation to block completed deletion, got %v", err)
	}
}
