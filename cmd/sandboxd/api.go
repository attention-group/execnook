package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/attention-group/execnook/internal/objectstore"
)

func runAPI(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("sandboxd api", flag.ContinueOnError)
	flags.SetOutput(stderr)
	listen := flags.String("listen", "127.0.0.1:8080", "HTTP listen address")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 {
		fmt.Fprintln(stderr, "sandboxd api does not accept positional arguments")
		return 2
	}

	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		fmt.Fprintf(stderr, "API listen failed: %v\n", err)
		return 1
	}
	defer listener.Close()

	handler := httpapi.NewHandler()
	if dsn := os.Getenv("EXECNOOK_POSTGRES_DSN"); dsn != "" {
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			fmt.Fprintln(stderr, "API PostgreSQL configuration is invalid")
			return 1
		}
		defer db.Close()
		var uploads *objectstore.Client
		if endpoint := os.Getenv("EXECNOOK_S3_ENDPOINT"); endpoint != "" {
			uploads, err = newWorkspaceObjectStore(endpoint)
			if err != nil {
				fmt.Fprintln(stderr, "API S3 configuration is invalid")
				return 1
			}
		}
		var oidc *identity.OIDCVerifier
		issuer := os.Getenv("EXECNOOK_OIDC_ISSUER")
		audience := os.Getenv("EXECNOOK_OIDC_AUDIENCE")
		keyFile := os.Getenv("EXECNOOK_OIDC_PUBLIC_KEY_FILE")
		if issuer != "" || audience != "" || keyFile != "" {
			key, readErr := os.ReadFile(keyFile)
			oidc, err = identity.NewOIDCVerifier(issuer, audience, key)
			if readErr != nil || err != nil {
				fmt.Fprintln(stderr, "API OIDC configuration is invalid")
				return 1
			}
		}
		handler = httpapi.NewControlPlaneHandler(sandboxDBService{db: db, uploads: uploads, oidc: oidc}, workerDBService{db: db})
		sweepCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go sweepManagedSandboxes(sweepCtx, db, log.New(stderr, "", log.LstdFlags))
	}
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
	}
	defer server.Close()

	result := make(chan error, 1)
	go func() { result <- server.Serve(listener) }()
	fmt.Fprintf(stdout, "ExecNook API listening on http://%s\n", listener.Addr())

	select {
	case err = <-result:
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err = server.Shutdown(shutdownCtx)
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(stderr, "API server failed: %v\n", err)
		return 1
	}
	return 0
}
