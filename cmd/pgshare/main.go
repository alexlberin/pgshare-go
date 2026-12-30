package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"syscall"
	"time"

	"pgshare/internal/config"
	"pgshare/internal/pool"
	"pgshare/internal/server"
)

func main() {
	os.Exit(run(os.Args[1:], os.Getenv))
}

func run(args []string, getenv func(string) string) int {
	cfg, err := config.Load(args, getenv, os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		if _, writeErr := fmt.Fprintf(os.Stderr, "pgshare: %v\n", err); writeErr != nil {
			return 2
		}
		return 2
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: cfg.SlogLevel(),
	}))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if cfg.PprofAddr != "" {
		stopPprof, _, pprofErr := startPprofServer(ctx, cfg.PprofAddr, logger)
		if pprofErr != nil {
			logger.LogAttrs(ctx, slog.LevelError, "failed to start pprof server", slog.String("addr", cfg.PprofAddr), slog.Any("error", pprofErr))
			return 1
		}
		defer stopPprof()
	}

	backendPool, err := pool.New(ctx, &pool.Options{
		Addr:        cfg.PostgresAddr,
		User:        cfg.PostgresUser,
		Database:    cfg.PostgresDB,
		MaxSize:     cfg.PoolSize,
		DialTimeout: cfg.DialTimeout,
		WaitTimeout: cfg.WaitTimeout,
		Logger:      logger,
	})
	if err != nil {
		logger.LogAttrs(ctx, slog.LevelError, "failed to initialize connection pool", slog.Any("error", err))
		return 1
	}
	defer func() {
		if closeErr := backendPool.Close(); closeErr != nil {
			logger.Warn("pool close failed", slog.Any("error", closeErr))
		}
	}()

	srv := server.New(&cfg, backendPool, logger)
	if err = srv.ListenAndServe(ctx); err != nil {
		logger.LogAttrs(ctx, slog.LevelError, "server exited with error", slog.Any("error", err))
		return 1
	}
	return 0
}

func startPprofServer(ctx context.Context, addr string, logger *slog.Logger) (stop func(), boundAddr string, err error) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)

	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, "", fmt.Errorf("listen on %s: %w", addr, err)
	}

	httpSrv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		if serveErr := httpSrv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.LogAttrs(ctx, slog.LevelWarn, "pprof server exited with error", slog.Any("error", serveErr))
		}
	}()

	logger.LogAttrs(ctx, slog.LevelInfo, "pprof server listening", slog.String("addr", ln.Addr().String()))
	stop = func() {
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		if shutdownErr := httpSrv.Shutdown(shutdownCtx); shutdownErr != nil {
			logger.Warn("pprof server shutdown failed", slog.Any("error", shutdownErr))
		}
		<-done
	}
	return stop, ln.Addr().String(), nil
}
