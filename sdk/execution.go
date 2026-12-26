package sdk

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"time"
)

type ExecutionRequest struct {
	Argv           []string          `json:"argv"`
	CWD            string            `json:"cwd,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	TimeoutSeconds int64             `json:"timeout_seconds,omitempty"`
}

type Execution struct {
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

func (c *Client) SubmitExecution(ctx context.Context, sandboxID, key string, request ExecutionRequest) (Execution, error) {
	if !validID(sandboxID) {
		return Execution{}, errors.New("execnook: invalid sandbox ID")
	}
	var result Execution
	err := c.do(ctx, http.MethodPost, "/sandboxes/"+url.PathEscape(sandboxID)+"/executions", key, request, &result)
	return result, err
}

func (c *Client) GetExecution(ctx context.Context, id string) (Execution, error) {
	if !validID(id) {
		return Execution{}, errors.New("execnook: invalid execution ID")
	}
	var result Execution
	err := c.do(ctx, http.MethodGet, "/executions/"+url.PathEscape(id), "", nil, &result)
	return result, err
}

// CancelExecution requests cancellation. WaitExecution confirms the final state.
func (c *Client) CancelExecution(ctx context.Context, id string) (Execution, error) {
	if !validID(id) {
		return Execution{}, errors.New("execnook: invalid execution ID")
	}
	var result Execution
	err := c.do(ctx, http.MethodPost, "/executions/"+url.PathEscape(id)+"/cancel", "", nil, &result)
	return result, err
}

// WaitExecution resumes by ID without resubmitting. Canceling ctx stops only
// the local wait. A nonzero exit code is an execution result, not an API error.
func (c *Client) WaitExecution(ctx context.Context, id string) (Execution, error) {
	return wait(ctx, c.GetExecution, id, func(e Execution) bool {
		switch e.Status {
		case "queued", "starting", "running":
			return true
		default:
			return false
		}
	})
}
