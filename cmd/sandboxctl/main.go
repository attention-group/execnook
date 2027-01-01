package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/attention-group/execnook/sdk"
)

const usage = `sandboxctl sandbox create --template VERSION [--ttl 30m] [--wait]
sandboxctl audit list|export [--cursor CURSOR] [--limit N]
sandboxctl sandbox list [--cursor CURSOR] [--limit N]
sandboxctl sandbox get|wait|delete ID
sandboxctl sandbox renew ID --ttl 30m
sandboxctl exec ID [--cwd DIR] [--timeout 5m] [--wait] -- PROGRAM [ARG...]
sandboxctl execution get|wait|cancel ID
sandboxctl files upload ID LOCAL --to PATH [--kind file|archive] [--wait]
sandboxctl operation get|wait ID
sandboxctl artifact export ID PATH [--kind file|archive] [--wait] [--download DEST]
sandboxctl artifact get ID
sandboxctl artifact download ID DEST
sandboxctl admin status|approve|disable|revoke VERSION [--reason TEXT]
Set EXECNOOK_API_URL, EXECNOOK_PROJECT and EXECNOOK_PROJECT_TOKEN.
Admin commands use EXECNOOK_OPERATOR_TOKEN.
Use --project to override the project, --output json|id for scripts.
Use --key for repeatable create, renew, exec, upload or export requests.`

const (
	platformError = 125
	timeoutExit   = 124
	canceledExit  = 130
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

type options struct {
	path, target, kind, download, reason                 string
	cmd, id, key, template, cwd, cursor, project, format string
	ttl, timeout                                         time.Duration
	wait                                                 bool
	limit                                                int
	argv                                                 []string
}

func run(ctx context.Context, args []string, out, diag io.Writer) int {
	var o options
	if err := o.parse(args, diag); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(out, usage)
			return 0
		}
		return o.report(diag, err)
	}
	token := os.Getenv("EXECNOOK_PROJECT_TOKEN")
	if strings.HasPrefix(o.cmd, "admin ") {
		token = os.Getenv("EXECNOOK_OPERATOR_TOKEN")
	}
	client, err := sdk.NewClient(os.Getenv("EXECNOOK_API_URL"), o.project, token, nil)
	if err != nil {
		return o.report(diag, err)
	}
	switch o.cmd {
	case "files upload", "operation get", "operation wait", "artifact get", "artifact download", "artifact export":
		return o.files(ctx, client, out, diag)
	case "admin status", "admin approve", "admin disable", "admin revoke":
		return o.admin(ctx, client, out, diag)
	case "audit list", "audit export":
		return o.audit(ctx, client, out, diag)
	case "sandbox list":
		return o.list(ctx, client, out, diag)
	case "exec", "execution get", "execution cancel", "execution wait":
		return o.execute(ctx, client, out, diag)
	default:
		return o.sandbox(ctx, client, out, diag)
	}
}

func (o *options) parse(args []string, diag io.Writer) error {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		return flag.ErrHelp
	}
	if len(args) == 0 {
		return errors.New(usage)
	}
	o.cmd = args[0]
	args = args[1:]
	switch o.cmd {
	case "audit", "sandbox", "execution", "admin", "artifact", "files", "operation":
		if len(args) == 0 {
			return errors.New(usage)
		}
		o.cmd += " " + args[0]
		args = args[1:]
	}

	switch o.cmd {
	case "sandbox create", "sandbox list", "audit list", "audit export":
	case "files upload", "artifact export", "artifact download", "artifact get", "operation get", "operation wait", "admin status", "admin approve", "admin disable", "admin revoke",
		"sandbox get", "sandbox wait", "sandbox renew", "sandbox delete", "execution get", "execution wait", "execution cancel", "exec":
		if len(args) == 0 || strings.HasPrefix(args[0], "-") {
			return errors.New(usage)
		}
		o.id, args = args[0], args[1:]
	default:
		return errors.New(usage)
	}
	switch o.cmd {
	case "files upload", "artifact export", "artifact download":
		if len(args) == 0 || args[0] == "" || strings.HasPrefix(args[0], "-") {
			return errors.New(usage)
		}
		o.path, args = args[0], args[1:]
	case "exec":
		sep := 0
		for sep < len(args) && args[sep] != "--" {
			sep++
		}
		if sep+1 >= len(args) || args[sep+1] == "" {
			return errors.New(usage)
		}
		args, o.argv = args[:sep], args[sep+1:]
	}
	fs := flag.NewFlagSet(o.cmd, flag.ContinueOnError)
	fs.SetOutput(diag)
	fs.StringVar(&o.project, "project", os.Getenv("EXECNOOK_PROJECT"), "project ID")
	fs.StringVar(&o.format, "output", "text", "text, json or id")
	if o.cmd == "sandbox create" || o.cmd == "sandbox renew" || o.cmd == "exec" || o.cmd == "files upload" || o.cmd == "artifact export" {
		fs.StringVar(&o.key, "key", "", "idempotency key")
	}
	if o.cmd == "sandbox create" || o.cmd == "sandbox renew" {
		fs.DurationVar(&o.ttl, "ttl", 0, "sandbox lifetime")
	}
	switch o.cmd {
	case "admin approve", "admin disable", "admin revoke":
		fs.StringVar(&o.reason, "reason", "", "approval reason")
	case "files upload", "artifact export":
		fs.StringVar(&o.kind, "kind", "file", "file or archive")
		fs.BoolVar(&o.wait, "wait", false, "wait for completion")
		if o.cmd == "files upload" {
			fs.StringVar(&o.target, "to", "", "destination path")
		} else {
			fs.StringVar(&o.download, "download", "", "save exported artifact")
		}
	case "sandbox create":
		fs.StringVar(&o.template, "template", "", "template version ID")
		fs.BoolVar(&o.wait, "wait", false, "wait for readiness")
	case "sandbox list", "audit list", "audit export":
		fs.IntVar(&o.limit, "limit", 0, "page size")
		fs.StringVar(&o.cursor, "cursor", "", "page cursor")
	case "exec":
		fs.StringVar(&o.cwd, "cwd", "", "working directory")
		fs.DurationVar(&o.timeout, "timeout", 0, "remote execution timeout")
		fs.BoolVar(&o.wait, "wait", false, "wait for exit")
	}
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || (o.format != "text" && o.format != "id" && o.format != "json") ||
		o.cmd == "sandbox create" && strings.TrimSpace(o.template) == "" || o.cmd == "sandbox renew" && o.ttl == 0 || o.limit < 0 {
		return errors.New(usage)
	}
	if o.cmd == "files upload" && strings.TrimSpace(o.target) == "" || provided(fs, "kind") && o.kind != "file" && o.kind != "archive" || o.cmd == "admin revoke" && strings.TrimSpace(o.reason) == "" || provided(fs, "download") && o.download == "" {
		return errors.New(usage)
	}
	if provided(fs, "output") && (o.cmd == "audit export" || o.cmd == "audit list" && o.format != "json") {
		return errors.New("audit list supports JSON and audit export writes JSON Lines to stdout")
	}
	if fs.Lookup("key") != nil {
		if !provided(fs, "key") {
			o.key = rand.Text()
		}
		if o.key == "" || strings.TrimSpace(o.key) != o.key {
			return errors.New("invalid idempotency key")
		}
	}
	if provided(fs, "ttl") && !wholeSeconds(o.ttl) || provided(fs, "timeout") && !wholeSeconds(o.timeout) {
		return errors.New("durations must use positive whole seconds")
	}
	return nil
}

func wholeSeconds(d time.Duration) bool { return d > 0 && d%time.Second == 0 }

func provided(fs *flag.FlagSet, name string) bool {
	found := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

func (o options) list(ctx context.Context, client *sdk.Client, out, diag io.Writer) int {
	page, err := client.ListSandboxes(ctx, o.cursor, o.limit)
	if err != nil {
		return o.report(diag, err)
	}
	if o.format == "json" {
		return printResult(out, o.format, page, "", "")
	}
	for _, s := range page.Items {
		if code := printResult(out, o.format, s, s.ID, s.Status); code != 0 {
			return code
		}
	}
	return 0
}

func (o options) sandbox(ctx context.Context, client *sdk.Client, out, diag io.Writer) int {
	var err error
	var box sdk.Sandbox
	switch o.cmd {
	case "sandbox create":
		box, err = client.CreateSandbox(ctx, o.key, sdk.CreateRequest{TemplateVersionID: o.template, TTLSeconds: int64(o.ttl / time.Second)})
	case "sandbox get":
		box, err = client.GetSandbox(ctx, o.id)
	case "sandbox renew":
		box, err = client.RenewSandbox(ctx, o.id, o.key, int64(o.ttl/time.Second))
	case "sandbox delete":
		box, err = client.DeleteSandbox(ctx, o.id)
	case "sandbox wait":
		o.wait = true
	}
	if err == nil && o.wait {
		if o.cmd == "sandbox create" {
			o.id = box.ID
		}
		if o.format != "json" {
			fmt.Fprintln(diag, "waiting for sandbox", o.id)
		}
		box, err = client.WaitSandbox(ctx, o.id)
	}
	if err != nil {
		return o.report(diag, err)
	}
	if code := printResult(out, o.format, box, box.ID, box.Status); code != 0 {
		return code
	}
	if o.wait && box.Status != "ready" {
		return platformError
	}
	return 0
}

func (o options) execute(ctx context.Context, client *sdk.Client, out, diag io.Writer) int {
	var err error
	var job sdk.Execution
	switch o.cmd {
	case "exec":
		job, err = client.SubmitExecution(ctx, o.id, o.key, sdk.ExecutionRequest{Argv: o.argv, CWD: o.cwd, TimeoutSeconds: int64(o.timeout / time.Second)})
	case "execution get":
		job, err = client.GetExecution(ctx, o.id)
	case "execution cancel":
		job, err = client.CancelExecution(ctx, o.id)
	case "execution wait":
		o.wait = true
	}
	if err == nil && o.wait {
		if o.cmd == "exec" {
			o.id = job.ID
		}
		if o.format != "json" {
			fmt.Fprintln(diag, "waiting for execution", o.id)
		}
		job, err = client.WaitExecution(ctx, o.id)
	}
	if err != nil {
		return o.report(diag, err)
	}
	if code := printResult(out, o.format, job, job.ID, job.Status); code != 0 {
		return code
	}
	if !o.wait {
		return 0
	}
	return exitCode(job)
}

func exitCode(job sdk.Execution) int {
	switch job.Status {
	case "succeeded":
		return 0
	case "timed_out":
		return timeoutExit
	case "canceled":
		return canceledExit
	case "failed":
		if job.Reason == "user_exit" && job.ExitCode != nil && *job.ExitCode > 0 && *job.ExitCode <= 255 {
			return *job.ExitCode
		}
	}
	return platformError
}

func (o options) report(diag io.Writer, err error) int {
	var problem *sdk.APIError
	if o.format == "json" && errors.As(err, &problem) && problem.Code != "" && problem.RequestID != "" && problem.Message != "" {
		if encodeErr := json.NewEncoder(diag).Encode(problem); encodeErr != nil {
			fmt.Fprintln(diag, encodeErr)
		}
		return platformError
	}
	fmt.Fprintln(diag, err)
	if errors.Is(err, context.Canceled) {
		return canceledExit
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return timeoutExit
	}
	return platformError
}

func printResult(w io.Writer, format string, result any, id, status string) int {
	var err error
	switch format {
	case "json":
		err = json.NewEncoder(w).Encode(result)
	case "id":
		_, err = fmt.Fprintln(w, id)
	default:
		_, err = fmt.Fprintln(w, id, status)
	}
	if err != nil {
		return platformError
	}
	return 0
}
