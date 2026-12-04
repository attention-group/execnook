package main

import (
	"log"
	"net/http"
)

func main() {
	const address = "127.0.0.1:8080"
	log.Printf("Listening on http://%s", address)
	log.Fatal(http.ListenAndServe(address, newHandler()))
}

func newHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	return mux
}
