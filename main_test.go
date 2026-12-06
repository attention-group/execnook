package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReadinessWithoutBusinessDependencies(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	response := httptest.NewRecorder()
	newHandler().ServeHTTP(response, request)

	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz returned status %d, want %d", response.Code, http.StatusServiceUnavailable)
	}
	if got := response.Body.String(); got != "not ready\n" {
		t.Errorf("GET /readyz returned %q, want %q", got, "not ready\n")
	}
}
