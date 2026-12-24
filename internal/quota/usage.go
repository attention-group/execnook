package quota

// Usage is a project snapshot derived from control-plane records.
type Usage struct {
	Sandboxes        int64          `json:"sandboxes"`
	ActiveExecutions int64          `json:"active_executions"`
	QueuedOperations int64          `json:"queued_operations"`
	WorkspaceBytes   int64          `json:"workspace_bytes"`
	ObjectBytes      int64          `json:"object_bytes"`
	Reserved         Reserved       `json:"reserved"`
	PendingReclaim   PendingReclaim `json:"pending_reclaim"`
}

type Reserved struct {
	Sandboxes      int64 `json:"sandboxes"`
	WorkspaceBytes int64 `json:"workspace_bytes"`
	QueueSlots     int64 `json:"queue_slots"`
	ObjectBytes    int64 `json:"object_bytes"`
}

type PendingReclaim struct {
	Sandboxes      int64 `json:"sandboxes"`
	WorkspaceBytes int64 `json:"workspace_bytes"`
	ObjectBytes    int64 `json:"object_bytes"`
}
