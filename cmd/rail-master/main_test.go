package main

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

func TestParseMasterFlags(t *testing.T) {
	cfg, err := parseMasterFlags(nil)
	if err != nil {
		t.Fatalf("parseMasterFlags(default): %v", err)
	}
	if cfg.HTTPListenAddr != "" {
		t.Fatalf("default HTTPListenAddr = %q, want empty (disabled)", cfg.HTTPListenAddr)
	}
	if cfg.Strategy != domain.StrategyBinPack {
		t.Fatalf("default Strategy = %q, want BinPack", cfg.Strategy)
	}

	cfg, err = parseMasterFlags([]string{"-http-listen", "127.0.0.1:0", "-strategy", "Spread"})
	if err != nil {
		t.Fatalf("parseMasterFlags(custom): %v", err)
	}
	if cfg.HTTPListenAddr != "127.0.0.1:0" || cfg.Strategy != domain.StrategySpread {
		t.Fatalf("unexpected cfg: %+v", cfg)
	}

	if _, err := parseMasterFlags([]string{"-strategy", "unknown"}); err == nil {
		t.Fatalf("expected error for invalid strategy")
	}
}

func TestServeHTTPGracefulShutdown(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := lis.Addr().String()

	sseConnected := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ok", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /sse", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		close(sseConnected)
		<-r.Context().Done()
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveHTTP(ctx, lis, mux, 3*time.Second)
	}()

	resp, err := http.Get("http://" + addr + "/ok")
	if err != nil {
		t.Fatalf("GET /ok: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /ok status = %d, want 200", resp.StatusCode)
	}

	sseResp, err := http.Get("http://" + addr + "/sse")
	if err != nil {
		t.Fatalf("GET /sse: %v", err)
	}
	defer sseResp.Body.Close()

	select {
	case <-sseConnected:
	case <-time.After(2 * time.Second):
		t.Fatalf("SSE handler did not start in time")
	}

	// 取消父上下文时应经由 BaseContext 立即取消在途 SSE，而非死等到 shutdownTimeout 超时。
	shutdownStart := time.Now()
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serveHTTP returned error on shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("serveHTTP did not shut down promptly with active SSE stream")
	}
	if elapsed := time.Since(shutdownStart); elapsed > time.Second {
		t.Fatalf("graceful shutdown took %s, expected < 1s", elapsed)
	}
}
