package config_test

import (
	"bytes"
	"errors"
	"flag"
	"log/slog"
	"testing"
	"time"

	"pgshare/internal/config"
)

func mapEnv(values map[string]string) func(string) string {
	return func(key string) string {
		return values[key]
	}
}

func TestLoadDefaults(t *testing.T) {
	t.Parallel()
	var stderr bytes.Buffer
	cfg, err := config.Load(nil, nil, &stderr)
	if err != nil {
		t.Fatalf("Load returned unexpected error: %v", err)
	}

	want := config.Default()
	if cfg != want {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
	if stderr.Len() != 0 {
		t.Fatalf("expected empty stderr, got %q", stderr.String())
	}
}

func TestLoadEnvOverrides(t *testing.T) {
	t.Parallel()
	env := map[string]string{
		"PGSHARE_LISTEN_ADDR":      "127.0.0.1:7432",
		"PGSHARE_POSTGRES_ADDR":    "10.0.0.2:5433",
		"PGSHARE_POSTGRES_USER":    "appuser",
		"PGSHARE_POSTGRES_DB":      "appdb",
		"PGSHARE_POOL_SIZE":        "12",
		"PGSHARE_DIAL_TIMEOUT":     "2s",
		"PGSHARE_WAIT_TIMEOUT":     "3s",
		"PGSHARE_SHUTDOWN_TIMEOUT": "15s",
		"PGSHARE_PPROF_ADDR":       "127.0.0.1:6060",
		"PGSHARE_LOG_LEVEL":        "DEBUG",
	}

	var stderr bytes.Buffer
	cfg, err := config.Load(nil, mapEnv(env), &stderr)
	if err != nil {
		t.Fatalf("Load returned unexpected error: %v", err)
	}

	want := config.Config{
		ListenAddr:      "127.0.0.1:7432",
		PostgresAddr:    "10.0.0.2:5433",
		PostgresUser:    "appuser",
		PostgresDB:      "appdb",
		PoolSize:        12,
		DialTimeout:     2 * time.Second,
		WaitTimeout:     3 * time.Second,
		ShutdownTimeout: 15 * time.Second,
		PprofAddr:       "127.0.0.1:6060",
		LogLevel:        "debug",
	}
	if cfg != want {
		t.Fatalf("got %+v, want %+v", cfg, want)
	}
}

func TestLoadFlagsOverrideEnv(t *testing.T) {
	t.Parallel()
	env := map[string]string{
		"PGSHARE_LISTEN_ADDR": "127.0.0.1:7432",
		"PGSHARE_POOL_SIZE":   "12",
		"PGSHARE_LOG_LEVEL":   "error",
	}
	args := []string{
		"-listen-addr=:8432",
		"-pool-size=4",
		"-log-level=Warn",
	}

	var stderr bytes.Buffer
	cfg, err := config.Load(args, mapEnv(env), &stderr)
	if err != nil {
		t.Fatalf("Load returned unexpected error: %v", err)
	}
	if cfg.ListenAddr != ":8432" || cfg.PoolSize != 4 || cfg.LogLevel != "warn" {
		t.Fatalf("flags did not override env: %+v", cfg)
	}
}

func TestLoadErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		env     map[string]string
		args    []string
		wantErr error
	}{
		{
			name:    "help flag",
			args:    []string{"-help"},
			wantErr: flag.ErrHelp,
		},
		{
			name:    "unknown flag",
			args:    []string{"-does-not-exist"},
			wantErr: config.ErrInvalidConfig,
		},
		{
			name:    "unexpected positional arg",
			args:    []string{"extra"},
			wantErr: config.ErrInvalidConfig,
		},
		{
			name:    "bad pool size env",
			env:     map[string]string{"PGSHARE_POOL_SIZE": "many"},
			wantErr: config.ErrInvalidConfig,
		},
		{
			name:    "bad dial timeout env",
			env:     map[string]string{"PGSHARE_DIAL_TIMEOUT": "soon"},
			wantErr: config.ErrInvalidConfig,
		},
		{
			name:    "bad wait timeout env",
			env:     map[string]string{"PGSHARE_WAIT_TIMEOUT": "abc"},
			wantErr: config.ErrInvalidConfig,
		},
		{
			name:    "bad shutdown timeout env",
			env:     map[string]string{"PGSHARE_SHUTDOWN_TIMEOUT": "never"},
			wantErr: config.ErrInvalidConfig,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var stderr bytes.Buffer
			_, err := config.Load(tc.args, mapEnv(tc.env), &stderr)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		mutate  func(*config.Config)
		wantErr bool
	}{
		{
			name:    "defaults valid",
			mutate:  func(*config.Config) {},
			wantErr: false,
		},
		{
			name:    "ephemeral listen port valid",
			mutate:  func(c *config.Config) { c.ListenAddr = "127.0.0.1:0" },
			wantErr: false,
		},
		{
			name:    "pprof addr valid",
			mutate:  func(c *config.Config) { c.PprofAddr = "127.0.0.1:6060" },
			wantErr: false,
		},
		{
			name:    "invalid listen addr",
			mutate:  func(c *config.Config) { c.ListenAddr = "6432" },
			wantErr: true,
		},
		{
			name:    "listen port out of range",
			mutate:  func(c *config.Config) { c.ListenAddr = ":70000" },
			wantErr: true,
		},
		{
			name:    "listen port non-numeric",
			mutate:  func(c *config.Config) { c.ListenAddr = ":http" },
			wantErr: true,
		},
		{
			name:    "postgres addr missing host",
			mutate:  func(c *config.Config) { c.PostgresAddr = ":5432" },
			wantErr: true,
		},
		{
			name:    "postgres addr port zero",
			mutate:  func(c *config.Config) { c.PostgresAddr = "127.0.0.1:0" },
			wantErr: true,
		},
		{
			name:    "empty postgres user",
			mutate:  func(c *config.Config) { c.PostgresUser = "   " },
			wantErr: true,
		},
		{
			name:    "nul byte in postgres db",
			mutate:  func(c *config.Config) { c.PostgresDB = "bad\x00db" },
			wantErr: true,
		},
		{
			name:    "pool size zero",
			mutate:  func(c *config.Config) { c.PoolSize = 0 },
			wantErr: true,
		},
		{
			name:    "pool size above max",
			mutate:  func(c *config.Config) { c.PoolSize = config.MaxPoolSize + 1 },
			wantErr: true,
		},
		{
			name:    "dial timeout zero",
			mutate:  func(c *config.Config) { c.DialTimeout = 0 },
			wantErr: true,
		},
		{
			name:    "wait timeout negative",
			mutate:  func(c *config.Config) { c.WaitTimeout = -time.Second },
			wantErr: true,
		},
		{
			name:    "shutdown timeout zero",
			mutate:  func(c *config.Config) { c.ShutdownTimeout = 0 },
			wantErr: true,
		},
		{
			name:    "invalid pprof addr",
			mutate:  func(c *config.Config) { c.PprofAddr = "bad" },
			wantErr: true,
		},
		{
			name:    "invalid log level",
			mutate:  func(c *config.Config) { c.LogLevel = "trace" },
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := config.Default()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if tc.wantErr && !errors.Is(err, config.ErrInvalidConfig) {
				t.Fatalf("got err %v, want %v", err, config.ErrInvalidConfig)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestSlogLevel(t *testing.T) {
	t.Parallel()
	tests := []struct {
		level string
		want  slog.Level
	}{
		{level: "debug", want: slog.LevelDebug},
		{level: "DEBUG", want: slog.LevelDebug},
		{level: "info", want: slog.LevelInfo},
		{level: "warn", want: slog.LevelWarn},
		{level: "error", want: slog.LevelError},
		{level: "unknown", want: slog.LevelInfo},
	}

	for _, tc := range tests {
		cfg := config.Default()
		cfg.LogLevel = tc.level
		if got := cfg.SlogLevel(); got != tc.want {
			t.Errorf("SlogLevel(%q) = %v, want %v", tc.level, got, tc.want)
		}
	}
}
