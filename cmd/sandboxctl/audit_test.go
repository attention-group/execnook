package main

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
)

func TestAuditExport(t *testing.T) {
	check := cli(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/projects/ci/audit-events" || r.Header.Get("Authorization") != "Bearer test-token" || r.URL.Query().Get("limit") != "1" {
			http.Error(w, "denied", 403)
			return
		}
		switch r.URL.Query().Get("cursor") {
		case "":
			fmt.Fprint(w, `{"items":[{"id":"file:9"}],"next_cursor":"next"}`)
		case "next":
			fmt.Fprint(w, `{"items":[{"id":"template:1"}]}`)
		default:
			http.Error(w, "bad page", 400)
		}
	}))
	got := check(0, "audit", "export", "--limit", "1")
	if strings.Count(got, "\n") != 2 || !strings.HasPrefix(got, `{"id":"file:9"`) || !strings.Contains(got, "\n"+`{"id":"template:1"`) {
		t.Fatal(got)
	}
	if s := check(0, "audit", "list", "--limit", "1"); !strings.Contains(s, `"next_cursor":"next"`) {
		t.Fatal(s)
	}
	check(125, "audit", "export", "--project", "other")
	check(125, "audit", "export", "--cursor", "expired", "--limit", "1")
}
