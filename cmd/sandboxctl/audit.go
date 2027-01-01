package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"

	"github.com/attention-group/execnook/sdk"
)

func (o options) audit(ctx context.Context, c *sdk.Client, out, diag io.Writer) int {
	encoder := json.NewEncoder(out)
	for {
		page, err := c.ListAuditEvents(ctx, o.cursor, o.limit)
		if err != nil {
			return o.report(diag, err)
		}
		if o.cmd == "audit list" {
			return printResult(out, "json", page, "", "")
		}
		for _, item := range page.Items {
			if err := encoder.Encode(item); err != nil {
				return o.report(diag, err)
			}
		}
		if page.NextCursor == "" {
			return 0
		}
		if page.NextCursor == o.cursor || len(page.Items) == 0 {
			return o.report(diag, errors.New("audit export did not advance"))
		}
		o.cursor = page.NextCursor
	}
}
