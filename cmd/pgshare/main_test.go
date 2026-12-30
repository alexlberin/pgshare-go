package main

import (
	"log/slog"
	"net/http"
	"testing"
)

func TestRunHelpAndInvalidConfig(t *testing.T) {
	if code := run([]string{"-help"}, nil); code != 0 {
		t.Fatalf("expected exit 0 for -help, got %d", code)
	}
	if code := run([]string{"-pool-size=0"}, nil); code != 2 {
		t.Fatalf("expected exit 2 for invalid config, got %d", code)
	}
}

func TestStartPprofServer(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.DiscardHandler)
	stop, addr, err := startPprofServer(t.Context(), "127.0.0.1:0", logger)
	if err != nil {
		t.Fatalf("startPprofServer failed: %v", err)
	}
	defer stop()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+"/debug/pprof/", http.NoBody)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET /debug/pprof/: %v", err)
	}
	if closeErr := resp.Body.Close(); closeErr != nil {
		t.Errorf("close body: %v", closeErr)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}
}
