package runtime

import (
	"time"
)

// DockerCallObserver receives one observation per Docker Engine request the
// Lifecycle makes. Operation is one of the bounded DockerOperation names below,
// duration is the wall time of the whole call including retries, and err is
// non-nil when the call did not produce an Engine answer. Callers must not pass
// container names, task IDs or paths as labels: the operation is the only
// label and it is drawn from a fixed set.
type DockerCallObserver interface {
	ObserveDockerCall(operation string, duration time.Duration, err error)
}

// Bounded operation names reported to a DockerCallObserver. Any Engine call
// that does not map onto one of these is reported as OpOther so a new endpoint
// can never explode the label cardinality.
const (
	OpCreate  = "create"
	OpInspect = "inspect"
	OpStart   = "start"
	OpWait    = "wait"
	OpStop    = "stop"
	OpRemove  = "remove"
	OpList    = "list"
	OpCleanup = "cleanup"
	OpOther   = "other"
)

var dockerOperations = map[string]string{
	"create":  OpCreate,
	"inspect": OpInspect,
	"start":   OpStart,
	"wait":    OpWait,
	"stop":    OpStop,
	"remove":  OpRemove,
	"list":    OpList,
	"cleanup": OpCleanup,
}

// DockerOperation maps an internal Engine request op onto the bounded
// operation label.
func DockerOperation(op string) string {
	if mapped, ok := dockerOperations[op]; ok {
		return mapped
	}
	return OpOther
}

// SetCallObserver installs the observer that receives per-call durations. A nil
// observer disables collection. It may be called while other goroutines use the
// Lifecycle.
func (l *Lifecycle) SetCallObserver(observer DockerCallObserver) {
	l.observerMu.Lock()
	l.observer = observer
	l.observerMu.Unlock()
}

func (l *Lifecycle) callObserver() DockerCallObserver {
	l.observerMu.RLock()
	defer l.observerMu.RUnlock()
	return l.observer
}

// observeCall reports one Engine call to the installed observer. It never
// blocks the Engine path: the observer is expected to be fast and bounded.
func (l *Lifecycle) observeCall(op string, start time.Time, err error) {
	observer := l.callObserver()
	if observer == nil {
		return
	}
	observer.ObserveDockerCall(DockerOperation(op), time.Since(start), err)
}
