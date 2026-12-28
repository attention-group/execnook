package sdk

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

type CreateRequest struct {
	TemplateVersionID string `json:"template_version_id"`
	ResourceProfile   string `json:"resource_profile,omitempty"`
	TTLSeconds        int64  `json:"ttl_seconds,omitempty"`
}

type Sandbox struct {
	ID                string    `json:"id"`
	TemplateVersionID string    `json:"template_version_id"`
	Status            string    `json:"status"`
	ExpiresAt         time.Time `json:"expires_at"`
	CleanupStatus     string    `json:"cleanup_status"`
	Reason            string    `json:"reason,omitempty"`
}

type SandboxPage struct {
	Items      []Sandbox `json:"items"`
	NextCursor string    `json:"next_cursor,omitempty"`
}

func (c *Client) CreateSandbox(ctx context.Context, key string, request CreateRequest) (Sandbox, error) {
	var result Sandbox
	err := c.do(ctx, http.MethodPost, "/sandboxes", key, request, &result)
	return result, err
}

func (c *Client) ListSandboxes(ctx context.Context, cursor string, limit int) (SandboxPage, error) {
	return listPage[SandboxPage](ctx, c, "/sandboxes", cursor, limit)
}

func listPage[T any](ctx context.Context, c *Client, path, cursor string, limit int) (T, error) {
	query := url.Values{}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	if limit != 0 {
		query.Set("limit", strconv.Itoa(limit))
	}
	var result T
	err := c.do(ctx, http.MethodGet, path+"?"+query.Encode(), "", nil, &result)
	return result, err
}

func (c *Client) GetSandbox(ctx context.Context, id string) (Sandbox, error) {
	if !validID(id) {
		return Sandbox{}, errors.New("execnook: invalid sandbox ID")
	}
	var result Sandbox
	err := c.do(ctx, http.MethodGet, "/sandboxes/"+url.PathEscape(id), "", nil, &result)
	return result, err
}

// WaitSandbox polls until creation finishes. Inspect Status for readiness.
func (c *Client) WaitSandbox(ctx context.Context, id string) (Sandbox, error) {
	return wait(ctx, c.GetSandbox, id, func(s Sandbox) bool { return s.Status == "creating" })
}

func (c *Client) RenewSandbox(ctx context.Context, id, key string, ttlSeconds int64) (Sandbox, error) {
	if !validID(id) {
		return Sandbox{}, errors.New("execnook: invalid sandbox ID")
	}
	var result Sandbox
	err := c.do(ctx, http.MethodPost, "/sandboxes/"+url.PathEscape(id)+"/renew", key, map[string]int64{"ttl_seconds": ttlSeconds}, &result)
	return result, err
}

func (c *Client) DeleteSandbox(ctx context.Context, id string) (Sandbox, error) {
	if !validID(id) {
		return Sandbox{}, errors.New("execnook: invalid sandbox ID")
	}
	var result Sandbox
	err := c.do(ctx, http.MethodDelete, "/sandboxes/"+url.PathEscape(id), "", nil, &result)
	return result, err
}
