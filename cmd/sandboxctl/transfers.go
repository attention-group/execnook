package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/attention-group/execnook/internal/template"
	"github.com/attention-group/execnook/sdk"
)

func (o options) admin(ctx context.Context, c *sdk.Client, out, diag io.Writer) int {
	action := strings.TrimPrefix(o.cmd, "admin ")
	if action == "status" {
		action = ""
	}
	data, err := c.TemplateApproval(ctx, o.id, action, o.reason)
	if err != nil {
		return o.report(diag, err)
	}
	var version template.Version
	if action == "" {
		var a template.Approval
		if err := json.Unmarshal(data, &a); err != nil {
			return o.report(diag, err)
		}
		version = a.Version
	} else if err := json.Unmarshal(data, &version); err != nil {
		return o.report(diag, err)
	}
	return printResult(out, o.format, data, version.ID, version.State)
}

func download(ctx context.Context, c *sdk.Client, id, path string) error {
	if id == "" {
		return errors.New("missing artifact ID")
	}
	dst, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = c.Download(ctx, id, dst)
	if err != nil {
		return errors.Join(err, dst.Truncate(0), dst.Close())
	}
	return dst.Close()
}

func (o options) files(ctx context.Context, c *sdk.Client, out, diag io.Writer) int {
	var op sdk.Operation
	var err error
	switch o.cmd {
	case "artifact get":
		a, err := c.GetArtifact(ctx, o.id)
		if err != nil {
			return o.report(diag, err)
		}
		return printResult(out, o.format, a, a.ID, a.SHA256)
	case "artifact download":
		if err := download(ctx, c, o.id, o.path); err != nil {
			return o.report(diag, err)
		}
		return printResult(out, o.format, map[string]string{"id": o.id, "path": o.path}, o.id, o.path)
	case "files upload":
		src, errOpen := os.Open(o.path)
		if errOpen != nil {
			return o.report(diag, errOpen)
		}
		defer src.Close()
		op, err = c.Upload(ctx, o.id, o.key, sdk.WorkspacePath{Path: o.target, Kind: o.kind}, src)
	case "artifact export":
		op, err = c.Export(ctx, o.id, o.key, sdk.WorkspacePath{Path: o.path, Kind: o.kind})
	case "operation get":
		op, err = c.GetOperation(ctx, o.id)
	case "operation wait":
		op.ID = o.id
		o.wait = true
	}
	if err == nil && (o.wait || o.download != "") {
		if o.format != "json" {
			fmt.Fprintln(diag, "waiting for operation", op.ID)
		}
		op, err = c.WaitOperation(ctx, op.ID)
	}
	if err != nil {
		return o.report(diag, err)
	}
	if o.download != "" && op.Status == "succeeded" {
		if err := download(ctx, c, op.ArtifactID, o.download); err != nil {
			return o.report(diag, err)
		}
	}
	status := op.Status
	if op.ArtifactID != "" {
		status += " " + op.ArtifactID
	}
	if code := printResult(out, o.format, op, op.ID, status); code != 0 {
		return code
	}
	if (o.wait || o.download != "") && op.Status != "succeeded" {
		return platformError
	}
	return 0
}
