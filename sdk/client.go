// Package sdk provides a project-scoped ExecNook API client.
package sdk

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Client struct {
	base          string
	root, project string
	token         string
	http          *http.Client
}

// NewClient binds requests to one project. A nil client uses a 30-second
// per-request timeout. Use context deadlines for the entire workflow.
func NewClient(baseURL, projectID, token string, client *http.Client) (*Client, error) {
	u, err := url.Parse(baseURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil || u.ForceQuery || u.RawQuery != "" || strings.Contains(baseURL, "#") {
		return nil, errors.New("execnook: invalid API base URL")
	}
	if !validID(projectID) || strings.TrimSpace(token) == "" {
		return nil, errors.New("execnook: project and bearer token required")
	}
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	scoped := *client
	scoped.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	root := strings.TrimRight(baseURL, "/")
	return &Client{root: root, project: projectID, base: root + "/v1/projects/" + url.PathEscape(projectID), token: token, http: &scoped}, nil
}

func validID(id string) bool {
	return strings.TrimSpace(id) != "" && id != "." && id != ".." && !strings.ContainsAny(id, "/\\")
}

// APIError describes a non-success HTTP response.
type APIError struct {
	StatusCode int    `json:"-"`
	Code       string `json:"code"`
	RequestID  string `json:"request_id"`
	Message    string `json:"message"`
}

func (e *APIError) Error() string {
	return fmt.Sprintf("execnook: HTTP %d %s (request %s): %s", e.StatusCode, e.Code, e.RequestID, e.Message)
}

func (c *Client) do(ctx context.Context, method, path, key string, input, output any) error {
	return c.request(ctx, method, c.base+path, key, input, output)
}

func (c *Client) request(ctx context.Context, method, endpoint, key string, input, output any) error {
	var body io.Reader
	if input != nil {
		data, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, body)
	if err != nil {
		return err
	}
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	resp, err := c.send(req, "application/json")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(output)
}

func (c *Client) send(req *http.Request, accept string) (*http.Response, error) {
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", accept)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp, nil
	}
	defer resp.Body.Close()
	problem := &APIError{StatusCode: resp.StatusCode}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(problem); err != nil || problem.Message == "" {
		problem.Message = http.StatusText(resp.StatusCode)
	}
	if problem.RequestID == "" {
		problem.RequestID = resp.Header.Get("X-Request-ID")
	}
	return nil, problem
}

func wait[T any](ctx context.Context, get func(context.Context, string) (T, error), id string, pending func(T) bool) (T, error) {
	for {
		result, err := get(ctx, id)
		if err != nil || !pending(result) {
			return result, err
		}
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
}
