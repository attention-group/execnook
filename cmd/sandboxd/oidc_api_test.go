package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"database/sql"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/artifact"
	"github.com/attention-group/execnook/internal/httpapi"
	"github.com/attention-group/execnook/internal/identity"
	"github.com/golang-jwt/jwt/v5"
)

const oidcIssuer = "https://login.example.org"

func oidcFixture(t *testing.T) (*identity.OIDCVerifier, *rsa.PrivateKey) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	public := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	verifier, err := identity.NewOIDCVerifier(oidcIssuer, "execnook", public)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := identity.NewOIDCVerifier(oidcIssuer, "", public); err == nil {
		t.Fatal("accepted partial OIDC configuration")
	}
	return verifier, key
}

func userToken(t *testing.T, key *rsa.PrivateKey, changes jwt.MapClaims) string {
	t.Helper()
	claims := jwt.MapClaims{
		"iss": oidcIssuer, "sub": "alice", "aud": "execnook",
		"exp": time.Now().Add(time.Minute).Unix(), "scope": "usage:read artifacts:read",
	}
	for k, v := range changes {
		claims[k] = v
	}
	raw, err := jwt.NewWithClaims(jwt.SigningMethodRS256, claims).SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestOIDCVerification(t *testing.T) {
	verifier, key := oidcFixture(t)
	if _, err := verifier.Verify(userToken(t, key, nil)); err != nil {
		t.Fatal(err)
	}
	_, other := oidcFixture(t)
	if _, err := verifier.Verify(userToken(t, other, nil)); err == nil {
		t.Fatal("accepted untrusted signature")
	}
	for name, change := range map[string]jwt.MapClaims{
		"issuer":           {"iss": oidcIssuer + "/other"},
		"non-string scope": {"scope": []string{"usage:read"}},
		"audience":         {"aud": "other"},
		"missing subject":  {"sub": ""},
		"expired":          {"exp": time.Now().Add(-time.Minute).Unix()},
		"missing expiry":   {"exp": nil},
		"future":           {"nbf": time.Now().Add(time.Hour).Unix()},
		"future issuance":  {"iat": time.Now().Add(time.Hour).Unix()},
	} {
		if _, err := verifier.Verify(userToken(t, key, change)); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}

func TestOIDCWithPostgres(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set EXECNOOK_TEST_POSTGRES_DSN to a disposable migrated PostgreSQL database")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	project := fmt.Sprintf("oidc-%d", time.Now().UnixNano())
	other := project + "-other"
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO projects(id,name) VALUES ($1,'local'),($2,'other')`, project, other)
	exec(`INSERT INTO project_members VALUES ($1,'local-user','member'),($2,'local-user','owner')`, project, other)
	exec(`INSERT INTO project_oidc_members (project_id, issuer, subject, principal_id)
        VALUES ($1,$2,'alice','local-user'),($3,$4,'alice','local-user')`, project, oidcIssuer, other, oidcIssuer+"/other")
	verifier, key := oidcFixture(t)
	svc := sandboxDBService{db: db, oidc: verifier}
	handler := httpapi.NewSandboxHandler(svc)
	get := func(projectID, bearer string, want int) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/v1/projects/"+projectID+"/usage", nil).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer "+bearer)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != want {
			t.Fatalf("usage status = %d, want %d: %s", w.Code, want, w.Body.String())
		}
	}
	token := userToken(t, key, nil)
	get(project, token, 200)
	get(project, userToken(t, key, jwt.MapClaims{"aud": []string{"another", "execnook"}}), 200)
	if err := svc.Authorize(ctx, project, userToken(t, key, jwt.MapClaims{"scope": "execute"})); err != nil {
		t.Fatalf("execute with scope: %v", err)
	}
	disabled := sandboxDBService{db: db}
	if err := disabled.AuthorizeUsage(ctx, project, token); err != httpapi.ErrUnauthenticated {
		t.Fatalf("disabled OIDC: %v", err)
	}
	get(project, userToken(t, key, jwt.MapClaims{"scope": nil}), 403)
	if err := svc.DownloadArtifact(ctx, other, token, other, artifact.Metadata{}, io.Discard); err != httpapi.ErrUnauthenticated {
		t.Fatalf("cross-project download: %v", err)
	}
	get(project, userToken(t, key, jwt.MapClaims{"iss": oidcIssuer + "/other"}), 401)
	get(project, userToken(t, key, jwt.MapClaims{"aud": "unrelated"}), 401)
	get(other, token, 401)
	get(project, userToken(t, key, jwt.MapClaims{"sub": "local-user"}), 401)
	get(project, userToken(t, key, jwt.MapClaims{"scope": "execute usage:readmore"}), 403)
	get(project, userToken(t, key, jwt.MapClaims{"exp": 1}), 401)
	if err := svc.Authorize(ctx, project, token); err != httpapi.ErrPermissionDenied {
		t.Fatalf("execute: %v", err)
	}
	metadata := artifact.Metadata{ID: "a", SourceSandboxID: "s", SourceOperationID: "op"}
	if err := svc.DownloadArtifact(ctx, project, token, project, metadata, io.Discard); err != httpapi.ErrServiceUnavailable {
		t.Fatalf("missing store: %v", err)
	}
	var kind, id string
	err = db.QueryRowContext(ctx, `
        SELECT actor_kind, actor_id FROM file_audit_events WHERE project_id=$1 AND request_id=$1
    `, project).Scan(&kind, &id)
	if err != nil || kind != "user" || id != "local-user" {
		t.Fatalf("download actor: %q %q %v", kind, id, err)
	}
	exec(`DELETE FROM project_members WHERE project_id=$1`, project)
	exec(`INSERT INTO project_members VALUES ($1,'local-user','admin')`, project)
	get(project, token, 401)
}
