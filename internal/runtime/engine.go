package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"
)

// maxInfoBody bounds how much of the /info response is read. Docker returns a
// few kilobytes here; anything larger is a broken endpoint, not a real engine.
const maxInfoBody = 1 << 20

// socketDialTimeout bounds the reachability probe of the unix socket.
const socketDialTimeout = 3 * time.Second

// engineInfo is the subset of the Docker Engine /info response the runtime
// baseline depends on.
type engineInfo struct {
	ID             string                   `json:"ID"`
	ServerVersion  string                   `json:"ServerVersion"`
	OSType         string                   `json:"OSType"`
	Architecture   string                   `json:"Architecture"`
	KernelVersion  string                   `json:"KernelVersion"`
	DefaultRuntime string                   `json:"DefaultRuntime"`
	Runtimes       map[string]engineRuntime `json:"Runtimes"`
}

type engineRuntime struct {
	Path string   `json:"path"`
	Args []string `json:"runtimeArgs"`
}

// runtimeNames lists the registered runtimes in a stable order.
func (i *engineInfo) runtimeNames() []string {
	names := make([]string, 0, len(i.Runtimes))
	for name := range i.Runtimes {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func (i *engineInfo) hasRuntime(name string) bool {
	_, ok := i.Runtimes[name]
	return ok
}

// checkSocket resolves the Docker endpoint and proves it is a reachable local
// unix socket. It returns the endpoint it inspected even when it is unusable so
// the report names the exact path an operator has to look at.
func checkSocket(configured string) (string, Check) {
	path, err := resolveSocket(configured)
	check := Check{Name: CheckSocket, Status: StatusOK}
	if err != nil {
		check.Status = StatusFailed
		check.Detail = err.Error()
		check.Remedy = remedySocket
		return path, check
	}
	check.Detail = path + " is a reachable unix socket"

	info, err := os.Stat(path)
	if err != nil {
		check.Status = StatusFailed
		check.Detail = "cannot stat " + path + ": " + statReason(err)
		check.Remedy = remedySocket
		return path, check
	}
	if info.Mode()&os.ModeSocket == 0 {
		check.Status = StatusFailed
		check.Detail = path + " exists but is not a unix socket (" + info.Mode().String() + ")"
		check.Remedy = remedySocket
		return path, check
	}
	conn, err := net.DialTimeout("unix", path, socketDialTimeout)
	if err != nil {
		check.Status = StatusFailed
		check.Detail = path + " is a socket but cannot be opened: " + err.Error()
		check.Remedy = remedySocket
		return path, check
	}
	_ = conn.Close()
	return path, check
}

// resolveSocket decides which endpoint to probe. Worker nodes must reach their
// local engine over a unix socket, so remote DOCKER_HOST values are rejected
// instead of silently probed over TCP.
func resolveSocket(configured string) (string, error) {
	if configured != "" {
		return configured, nil
	}
	raw := os.Getenv("DOCKER_HOST")
	if raw == "" {
		return DefaultSocketPath, nil
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return raw, fmt.Errorf("DOCKER_HOST %q is not a valid endpoint: %v", raw, err)
	}
	if parsed.Scheme != "unix" {
		return raw, fmt.Errorf("DOCKER_HOST %q uses scheme %q; a worker node must use its local unix socket, not a remote engine", raw, parsed.Scheme)
	}
	path := parsed.Path
	if path == "" {
		return raw, fmt.Errorf("DOCKER_HOST %q names no socket path", raw)
	}
	return path, nil
}

// statReason turns the common stat failures into an operator-facing sentence.
func statReason(err error) string {
	if os.IsNotExist(err) {
		return "no such file (is Docker Engine running?)"
	}
	if os.IsPermission(err) {
		return "permission denied (the worker user cannot traverse the socket directory)"
	}
	return err.Error()
}

// probeEngine queries /info once and translates the answer into a check.
func probeEngine(ctx context.Context, client *http.Client, timeout time.Duration) (*engineInfo, Check) {
	check := Check{Name: CheckEngine, Status: StatusOK}

	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://docker/info", nil)
	if err != nil {
		check.Status = StatusFailed
		check.Detail = "cannot build the engine request: " + err.Error()
		check.Remedy = remedyEngine
		return nil, check
	}
	resp, err := client.Do(req)
	if err != nil {
		check.Status = StatusFailed
		check.Detail = "engine request failed: " + err.Error()
		check.Remedy = remedyEngine
		return nil, check
	}
	defer resp.Body.Close()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxInfoBody))
	if resp.StatusCode != http.StatusOK {
		check.Status = StatusFailed
		check.Detail = fmt.Sprintf("engine returned HTTP %d: %s", resp.StatusCode, snippet(body))
		check.Remedy = remedyEngine
		return nil, check
	}
	if readErr != nil {
		check.Status = StatusFailed
		check.Detail = "cannot read the engine response: " + readErr.Error()
		check.Remedy = remedyEngine
		return nil, check
	}

	info := &engineInfo{}
	if err := json.Unmarshal(body, info); err != nil {
		check.Status = StatusFailed
		check.Detail = "engine response is not valid /info JSON: " + err.Error()
		check.Remedy = remedyEngine
		return nil, check
	}
	check.Detail = "docker " + info.ServerVersion + " answered /info"
	return info, check
}

// snippet shortens an engine error body for one-line diagnostics.
func snippet(body []byte) string {
	text := strings.Join(strings.Fields(string(body)), " ")
	if text == "" {
		return "(empty body)"
	}
	const limit = 200
	if len(text) > limit {
		return text[:limit] + "..."
	}
	return text
}

// newUnixClient builds a client that only talks to the given unix socket.
func newUnixClient(socketPath string, timeout time.Duration) *http.Client {
	dialer := &net.Dialer{Timeout: timeout}
	return &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return dialer.DialContext(ctx, "unix", socketPath)
			},
			DisableKeepAlives: true,
		},
	}
}
