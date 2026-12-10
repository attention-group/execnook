package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/attention-group/execnook/internal/identity"
)

func TestProjectServiceTokenPostgres(t *testing.T) {
	dsn := os.Getenv("EXECNOOK_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("EXECNOOK_TEST_POSTGRES_DSN is unset")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO projects (id, name) VALUES ('tokens-a', 'A'), ('tokens-b', 'B');
		INSERT INTO project_members (project_id, principal_id, role)
		VALUES ('tokens-a', 'admin', 'admin'), ('tokens-a', 'member', 'member'),
		       ('tokens-b', 'other', 'owner')
	`); err != nil {
		t.Fatal(err)
	}
	scopes := []identity.ServiceTokenScope{identity.ServiceTokenArtifactsRead}
	expiry := time.Now().Add(time.Hour)
	tokenID, token, err := IssueProjectServiceToken(ctx, tx, "tokens-a", "admin", scopes, expiry)
	if err != nil || tokenID <= 0 || token == "" {
		t.Fatalf("issue token: id=%d err=%v", tokenID, err)
	}

	var digest []byte
	if err := tx.QueryRowContext(ctx, `
		SELECT digest FROM project_service_tokens WHERE id = $1
	`, tokenID).Scan(&digest); err != nil {
		t.Fatal(err)
	}
	expected := sha256.Sum256([]byte(token))
	if string(digest) != string(expected[:]) {
		t.Fatal("storage must contain only the expected token digest")
	}

	assertAccess := func(project, credential string, scope identity.ServiceTokenScope, wantAccess bool) {
		t.Helper()
		id, err := AuthenticateProjectServiceToken(ctx, tx, project, credential, scope)
		if wantAccess {
			if err != nil || id != tokenID {
				t.Fatalf("authorize %s/%s: id=%d err=%v", project, scope, id, err)
			}
			return
		}
		if id != 0 || !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("deny %s/%s: id=%d err=%v", project, scope, id, err)
		}
	}
	assertAccess("tokens-a", token, identity.ServiceTokenArtifactsRead, true)
	assertAccess("tokens-a", token, identity.ServiceTokenExecute, false)
	assertAccess("tokens-b", token, identity.ServiceTokenArtifactsRead, false)
	assertAccess("tokens-a", "unrecognized", identity.ServiceTokenArtifactsRead, false)
	if err := RevokeProjectServiceToken(ctx, tx, "tokens-a", "member", tokenID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("member revocation: %v", err)
	}
	if err := RevokeProjectServiceToken(ctx, tx, "tokens-b", "other", tokenID); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("cross-project revocation: %v", err)
	}
	if err := RevokeProjectServiceToken(ctx, tx, "tokens-a", "admin", tokenID); err != nil {
		t.Fatal(err)
	}
	assertAccess("tokens-a", token, identity.ServiceTokenArtifactsRead, false)

	_, expiring, err := IssueProjectServiceToken(ctx, tx, "tokens-a", "admin", scopes, expiry)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE project_service_tokens SET expires_at = clock_timestamp()
		WHERE id <> $1 AND project_id = 'tokens-a'
	`, tokenID); err != nil {
		t.Fatal(err)
	}
	assertAccess("tokens-a", expiring, identity.ServiceTokenArtifactsRead, false)

	for _, attempt := range []struct {
		principal string
		scopes    []identity.ServiceTokenScope
		expiry    time.Time
	}{
		{"member", scopes, expiry},
		{"other", scopes, expiry},
		{"admin", nil, expiry},
		{"admin", []identity.ServiceTokenScope{"unknown"}, expiry},
		{"admin", scopes, time.Now().Add(-time.Hour)},
	} {
		id, secret, err := IssueProjectServiceToken(ctx, tx, "tokens-a", attempt.principal, attempt.scopes, attempt.expiry)
		if id != 0 || secret != "" || err == nil {
			t.Fatalf("invalid issuance must return no credential: id=%d err=%v", id, err)
		}
	}
}
