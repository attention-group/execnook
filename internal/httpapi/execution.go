package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/attention-group/execnook/internal/execution"
)

type Execution struct {
	ID        string `json:"id"`
	SandboxID string `json:"sandbox_id"`
	Status    string `json:"status"`
}

type executionService interface {
	SubmitExecution(ctx context.Context, projectID, sandboxID, key string, request execution.Request) (Execution, error)
}

type executionRoutes struct {
	service executionService
}

func (h executionRoutes) submit(w http.ResponseWriter, r *http.Request) {
	key, err := sandboxIdempotencyKey(r)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	var body struct {
		Argv    json.RawMessage `json:"argv"`
		CWD     json.RawMessage `json:"cwd"`
		Env     json.RawMessage `json:"env"`
		Timeout json.RawMessage `json:"timeout_seconds"`
	}
	if err := decodeJSONBody(w, r, &body); err != nil {
		writeAPIError(w, err)
		return
	}
	var request execution.Request
	var args []json.RawMessage
	if json.Unmarshal(body.Argv, &args) != nil || len(args) == 0 {
		writeExecutionError(w, &execution.InputError{Field: "argv", Message: "Expected a nonempty array of strings."})
		return
	}
	request.Argv = make([]string, len(args))
	for i, value := range args {
		var arg *string
		if json.Unmarshal(value, &arg) != nil || arg == nil {
			writeExecutionError(w, &execution.InputError{Field: fmt.Sprintf("argv[%d]", i), Message: "Expected a string."})
			return
		}
		request.Argv[i] = *arg
	}
	if len(body.CWD) != 0 && (json.Unmarshal(body.CWD, &request.CWD) != nil || request.CWD == "") {
		writeExecutionError(w, &execution.InputError{Field: "cwd", Message: "Expected a nonempty string."})
		return
	}
	if len(body.Timeout) != 0 && (json.Unmarshal(body.Timeout, &request.TimeoutSeconds) != nil || request.TimeoutSeconds < 1) {
		writeExecutionError(w, &execution.InputError{Field: "timeout_seconds", Message: "Expected a positive integer."})
		return
	}
	if len(body.Env) != 0 {
		var env map[string]*string
		if json.Unmarshal(body.Env, &env) != nil || env == nil {
			writeExecutionError(w, &execution.InputError{Field: "env", Message: "Expected an object with string values."})
			return
		}
		request.Env = make(map[string]string, len(env))
		for key, value := range env {
			if value == nil {
				writeExecutionError(w, &execution.InputError{Field: "env", Message: "Expected string values."})
				return
			}
			request.Env[key] = *value
		}
	}
	result, err := h.service.SubmitExecution(r.Context(), r.PathValue("projectID"), r.PathValue("id"), key, request)
	if err != nil {
		writeExecutionError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, result)
}

func writeExecutionError(w http.ResponseWriter, err error) {
	var input *execution.InputError
	if errors.As(err, &input) {
		err = &apiError{http.StatusBadRequest, "invalid_request", input.Error()}
	}
	writeAPIError(w, err)
}
