package execution

import "time"

// View contains the recorded state and confirmed outcome of an execution.
type View struct {
	ID              string     `json:"id"`
	SandboxID       string     `json:"sandbox_id"`
	Status          string     `json:"status"`
	LogsURL         string     `json:"logs_url"`
	CancelRequested bool       `json:"cancel_requested,omitempty"`
	ExitCode        *int       `json:"exit_code,omitempty"`
	Reason          string     `json:"reason,omitempty"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
	LogStatus       string     `json:"log_status,omitempty"`
}

// Outcome contains the terminal facts observed by the current worker attempt.
type Outcome struct {
	Status     string
	Reason     string
	ExitCode   *int
	LogStatus  string
	FinishedAt time.Time
}
