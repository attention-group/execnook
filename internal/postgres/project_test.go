package postgres

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
)

func TestProjectMemberRolePostgres(t *testing.T) {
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
	if _, err := tx.ExecContext(ctx, `INSERT INTO projects (id, name) VALUES ('roles-a', 'A'), ('roles-b', 'B')`); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		project, principal, role string
		manage                   bool
	}{
		{"roles-a", "alex", "owner", true},
		{"roles-b", "alex", "member", false},
		{"roles-a", "bea", "admin", true},
	} {
		if _, err := tx.ExecContext(ctx, `INSERT INTO project_members (project_id, principal_id, role) VALUES ($1, $2, $3)`, tc.project, tc.principal, tc.role); err != nil {
			t.Fatal(err)
		}
		role, err := LookupProjectRole(ctx, tx, tc.project, tc.principal)
		if err != nil || string(role) != tc.role || role.CanManageMembers() != tc.manage {
			t.Fatalf("%s/%s: role=%q, err=%v", tc.project, tc.principal, role, err)
		}
	}
	for _, project := range []string{"roles-b", "missing"} {
		role, err := LookupProjectRole(ctx, tx, project, "bea")
		if role != "" || !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("%s: role=%q, err=%v", project, role, err)
		}
	}
}
