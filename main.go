package main

import (
	"log"
	"net/http"

	"github.com/attention-group/execnook/internal/httpapi"
)

func main() {
	const address = "127.0.0.1:8080"
	log.Printf("Listening on http://%s", address)
	log.Fatal(http.ListenAndServe(address, newHandler()))
}

func newHandler() http.Handler {
	return httpapi.NewHandler()
}
