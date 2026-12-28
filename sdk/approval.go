package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
)

// TemplateApproval reads the operator view or applies approve, disable or revoke.
// The server checks the bearer credential independently of project membership.
func (c *Client) TemplateApproval(ctx context.Context, version, action, reason string) (json.RawMessage, error) {
	if !validID(version) {
		return nil, errors.New("execnook: invalid template version")
	}
	path := c.root + "/v1/admin/template-versions/" + url.PathEscape(version) + "/approval?project_id=" + url.QueryEscape(c.project)
	method := http.MethodGet
	var body any
	if action != "" {
		method = http.MethodPut
		body = map[string]string{"action": action, "reason": reason}
	}
	var response json.RawMessage
	err := c.request(ctx, method, path, "", body, &response)
	return response, err
}
