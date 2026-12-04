package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestHealthCheck(t *testing.T) {
	request := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	response := httptest.NewRecorder()
	newHandler().ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("GET /healthz returned status %d, want %d", response.Code, http.StatusOK)
	}
	if got := response.Body.String(); got != "ok\n" {
		t.Errorf("GET /healthz returned %q, want %q", got, "ok\n")
	}
}
