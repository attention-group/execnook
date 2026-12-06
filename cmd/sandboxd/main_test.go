package main

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestAPIHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"api", "-h"}, &stdout, &stderr); code != 0 {
		t.Fatalf("api help exited with %d: %s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "-listen") {
		t.Fatalf("api help did not include the listen option: %s", stderr.String())
	}
}

func TestAPICommandServesProbesAndStops(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	reader, writer := io.Pipe()
	defer reader.Close()
	done := make(chan int, 1)
	go func() {
		defer writer.Close()
		done <- runAPI(ctx, []string{"-listen", "127.0.0.1:0"}, writer, io.Discard)
	}()

	line, err := bufio.NewReader(reader).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	address, ok := strings.CutPrefix(strings.TrimSpace(line), "ExecNook API listening on ")
	if !ok {
		t.Fatalf("unexpected startup message: %q", line)
	}

	for _, probe := range []struct {
		path   string
		status int
		body   string
	}{
		{"/healthz", http.StatusOK, "ok\n"},
		{"/readyz", http.StatusServiceUnavailable, "not ready\n"},
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, address+probe.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != probe.status || string(body) != probe.body {
			t.Errorf("%s = %d %q; want %d %q", probe.path, res.StatusCode, body, probe.status, probe.body)
		}
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Errorf("API exited with %d after cancellation", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("API did not stop after cancellation")
	}
}
