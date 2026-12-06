package sandbox

import (
	"errors"
	"fmt"
)

// State describes the lifecycle of a sandbox independently of its cleanup status.
type State string

const (
	Creating State = "creating"
	Ready    State = "ready"
	Failed   State = "failed"
	Lost     State = "lost"
	Deleting State = "deleting"
	Deleted  State = "deleted"
)

var ErrInvalidTransition = errors.New("invalid sandbox state transition")

// ValidateTransition checks a state change. The caller still has to condition
// the database update on the stored state and cancellation status, and settle
// duplicate requests.
func (s State) ValidateTransition(next State, cancellationPending bool) error {
	switch s {
	case Creating:
		if next == Ready || next == Failed || next == Deleting || next == Lost {
			return nil
		}
	case Ready:
		if next == Failed || next == Deleting || next == Lost {
			return nil
		}
	case Failed:
		if next == Deleting || next == Lost {
			return nil
		}
	case Lost:
		if next == Deleting {
			return nil
		}
	case Deleting:
		if (next == Deleted && !cancellationPending) || next == Lost {
			return nil
		}
	}
	return fmt.Errorf("%w: %q to %q", ErrInvalidTransition, s, next)
}
