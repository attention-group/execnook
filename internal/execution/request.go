package execution

import (
	"fmt"
	"path"
	"regexp"
	"strings"
	"unicode/utf8"
)

type Request struct {
	Argv           []string          `json:"argv"`
	CWD            string            `json:"cwd"`
	Env            map[string]string `json:"env,omitempty"`
	TimeoutSeconds int64             `json:"timeout_seconds,omitempty"`
}

type InputError struct {
	Field, Message string
}

func (e *InputError) Error() string { return e.Field + ": " + e.Message }

var envKey = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// Normalize checks the portable request shape before loading template policy.
func (r *Request) Normalize() error {
	if len(r.Argv) == 0 || r.Argv[0] == "" {
		return &InputError{"argv[0]", "An executable is required."}
	}
	for i, arg := range r.Argv {
		if !validText(arg) {
			return &InputError{fmt.Sprintf("argv[%d]", i), "The argument must be UTF-8 without NUL bytes."}
		}
	}
	if !validText(r.CWD) || path.IsAbs(r.CWD) || strings.ContainsRune(r.CWD, '\\') {
		return &InputError{"cwd", "Use a workspace-relative POSIX path."}
	}
	for _, part := range strings.Split(r.CWD, "/") {
		if part == ".." {
			return &InputError{"cwd", "Parent traversal is forbidden."}
		}
	}
	r.CWD = path.Clean(r.CWD)
	for key, value := range r.Env {
		if !envKey.MatchString(key) {
			return &InputError{"env", "Use valid environment variable names."}
		}
		if !validText(value) {
			return &InputError{"env." + key, "The value must be UTF-8 without NUL bytes."}
		}
	}
	if r.TimeoutSeconds < 0 {
		return &InputError{"timeout_seconds", "The timeout must be positive."}
	}
	return nil
}

func validText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}
