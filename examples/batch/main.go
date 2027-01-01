// Command batch prints a verified, sorted list of unique build targets.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/attention-group/execnook/sdk"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: batch TEMPLATE INPUT")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	client, err := sdk.NewClient(os.Getenv("EXECNOOK_API_URL"), os.Getenv("EXECNOOK_PROJECT"),
		os.Getenv("EXECNOOK_PROJECT_TOKEN"), nil)
	if err == nil {
		err = run(ctx, client, os.Args[1], os.Args[2], os.Stdout)
	}
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(parent context.Context, client *sdk.Client, template, input string, output io.Writer) (err error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Minute)
	defer cancel()
	src, err := os.Open(input)
	if err != nil {
		return err
	}
	defer src.Close()

	box, err := client.CreateSandbox(ctx, rand.Text(), sdk.CreateRequest{TemplateVersionID: template, TTLSeconds: 900})
	if err != nil {
		return fmt.Errorf("create: %w", err)
	}
	// Register deletion before even waiting for readiness. A canceled build
	// still needs a live context for the cleanup request.
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
		defer stop()
		if _, e := client.DeleteSandbox(cleanup, box.ID); e != nil {
			err = errors.Join(err, fmt.Errorf("delete sandbox %s: %w", box.ID, e))
		}
	}()
	ready, err := client.WaitSandbox(ctx, box.ID)
	if err != nil {
		return fmt.Errorf("wait for sandbox %s: %w", box.ID, err)
	}
	if ready.Status != "ready" {
		return fmt.Errorf("sandbox %s: %s (%s)", box.ID, ready.Status, ready.Reason)
	}

	upload, err := client.Upload(ctx, box.ID, rand.Text(), sdk.WorkspacePath{Path: "targets.txt", Kind: "file"}, src)
	if err != nil {
		return fmt.Errorf("upload: %w", err)
	}
	if _, err := completed(ctx, client, upload.ID); err != nil {
		return err
	}

	job, err := client.SubmitExecution(ctx, box.ID, rand.Text(), sdk.ExecutionRequest{
		Argv: []string{"/bin/sh", "-ec", "LC_ALL=C sort -u targets.txt > plan.txt"}, TimeoutSeconds: 120,
	})
	if err != nil {
		return fmt.Errorf("submit: %w", err)
	}
	fmt.Fprintln(os.Stderr, "sandbox", box.ID, "execution", job.ID)
	result, err := client.WaitExecution(ctx, job.ID)
	if err != nil {
		return fmt.Errorf("wait for execution %s: %w", job.ID, err)
	}
	if result.Status != "succeeded" || result.ExitCode == nil || *result.ExitCode != 0 {
		return fmt.Errorf("execution %s: %s (%s)", job.ID, result.Status, result.Reason)
	}

	export, err := client.Export(ctx, box.ID, rand.Text(), sdk.WorkspacePath{Path: "plan.txt", Kind: "file"})
	if err != nil {
		return fmt.Errorf("export: %w", err)
	}
	op, err := completed(ctx, client, export.ID)
	if err != nil {
		return err
	}
	// Buffer this small report so a corrupt download cannot reach stdout.
	var report bytes.Buffer
	if err := client.Download(ctx, op.ArtifactID, &report); err != nil {
		return fmt.Errorf("download: %w", err)
	}
	_, err = report.WriteTo(output)
	return err
}

func completed(ctx context.Context, client *sdk.Client, id string) (sdk.Operation, error) {
	op, err := client.WaitOperation(ctx, id)
	if err != nil {
		return op, fmt.Errorf("wait for operation %s: %w", id, err)
	}
	if op.Status != "succeeded" {
		return op, fmt.Errorf("operation %s: %s", id, op.Status)
	}
	return op, nil
}
