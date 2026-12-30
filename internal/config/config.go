// Package config loads and validates pgshare runtime settings from defaults,
// environment variables, and command-line flags.
package config

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"
)

// Default values and hard limits for runtime settings.
const (
	DefaultListenAddr      = ":6432"
	DefaultPostgresAddr    = "127.0.0.1:5432"
	DefaultPostgresUser    = "postgres"
	DefaultPostgresDB      = "postgres"
	DefaultPoolSize        = 5
	MaxPoolSize            = 10000
	DefaultDialTimeout     = 5 * time.Second
	DefaultWaitTimeout     = 5 * time.Second
	DefaultShutdownTimeout = 10 * time.Second
	DefaultPprofAddr       = ""
	DefaultLogLevel        = "info"
)

// ErrInvalidConfig indicates that one or more configuration values are invalid.
var ErrInvalidConfig = errors.New("invalid configuration")

// Config holds all runtime settings for pgshare.
type Config struct {
	ListenAddr      string
	PostgresAddr    string
	PostgresUser    string
	PostgresDB      string
	PoolSize        int
	DialTimeout     time.Duration
	WaitTimeout     time.Duration
	ShutdownTimeout time.Duration
	PprofAddr       string
	LogLevel        string
}

// Default returns a Config populated with sensible local defaults.
func Default() Config {
	return Config{
		ListenAddr:      DefaultListenAddr,
		PostgresAddr:    DefaultPostgresAddr,
		PostgresUser:    DefaultPostgresUser,
		PostgresDB:      DefaultPostgresDB,
		PoolSize:        DefaultPoolSize,
		DialTimeout:     DefaultDialTimeout,
		WaitTimeout:     DefaultWaitTimeout,
		ShutdownTimeout: DefaultShutdownTimeout,
		PprofAddr:       DefaultPprofAddr,
		LogLevel:        DefaultLogLevel,
	}
}

// Load builds a Config from defaults, then PGSHARE_* environment variables,
// then command-line flags (flags take precedence over environment variables).
func Load(args []string, getenv func(string) string, stderr io.Writer) (Config, error) {
	cfg := Default()
	if err := applyEnv(&cfg, getenv); err != nil {
		return Config{}, err
	}

	fs := flag.NewFlagSet("pgshare", flag.ContinueOnError)
	fs.SetOutput(stderr)

	fs.StringVar(&cfg.ListenAddr, "listen-addr", cfg.ListenAddr, "TCP address to listen on for client connections")
	fs.StringVar(&cfg.PostgresAddr, "postgres-addr", cfg.PostgresAddr, "PostgreSQL server host:port address")
	fs.StringVar(&cfg.PostgresUser, "postgres-user", cfg.PostgresUser, "PostgreSQL user name for pooled connections")
	fs.StringVar(&cfg.PostgresDB, "postgres-db", cfg.PostgresDB, "PostgreSQL database name for pooled connections")
	fs.IntVar(&cfg.PoolSize, "pool-size", cfg.PoolSize, "maximum number of backend PostgreSQL connections")
	fs.DurationVar(&cfg.DialTimeout, "dial-timeout", cfg.DialTimeout, "timeout for dialing PostgreSQL")
	fs.DurationVar(&cfg.WaitTimeout, "wait-timeout", cfg.WaitTimeout, "timeout for waiting to borrow a pooled connection")
	fs.DurationVar(&cfg.ShutdownTimeout, "shutdown-timeout", cfg.ShutdownTimeout, "maximum time to drain active connections on shutdown")
	fs.StringVar(&cfg.PprofAddr, "pprof-addr", cfg.PprofAddr, "optional HTTP address for /debug/pprof/ (disabled when empty)")
	fs.StringVar(&cfg.LogLevel, "log-level", cfg.LogLevel, "log level (debug, info, warn, error)")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return Config{}, flag.ErrHelp
		}
		return Config{}, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	if fs.NArg() > 0 {
		return Config{}, fmt.Errorf("%w: unexpected positional arguments: %v", ErrInvalidConfig, fs.Args())
	}

	cfg.LogLevel = strings.ToLower(strings.TrimSpace(cfg.LogLevel))
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}

	return cfg, nil
}

// Validate checks every field of Config for safety and basic correctness.
func (c *Config) Validate() error {
	if err := validateHostPort(c.ListenAddr, false, 0); err != nil {
		return fmt.Errorf("%w: listen-addr %q: %w", ErrInvalidConfig, c.ListenAddr, err)
	}
	if err := validateHostPort(c.PostgresAddr, true, 1); err != nil {
		return fmt.Errorf("%w: postgres-addr %q: %w", ErrInvalidConfig, c.PostgresAddr, err)
	}
	if err := validatePostgresIdent("postgres-user", c.PostgresUser); err != nil {
		return err
	}
	if err := validatePostgresIdent("postgres-db", c.PostgresDB); err != nil {
		return err
	}
	if c.PoolSize < 1 {
		return fmt.Errorf("%w: pool-size must be >= 1, got %d", ErrInvalidConfig, c.PoolSize)
	}
	if c.PoolSize > MaxPoolSize {
		return fmt.Errorf("%w: pool-size must be <= %d, got %d", ErrInvalidConfig, MaxPoolSize, c.PoolSize)
	}
	if c.DialTimeout <= 0 {
		return fmt.Errorf("%w: dial-timeout must be > 0, got %s", ErrInvalidConfig, c.DialTimeout)
	}
	if c.WaitTimeout <= 0 {
		return fmt.Errorf("%w: wait-timeout must be > 0, got %s", ErrInvalidConfig, c.WaitTimeout)
	}
	if c.ShutdownTimeout <= 0 {
		return fmt.Errorf("%w: shutdown-timeout must be > 0, got %s", ErrInvalidConfig, c.ShutdownTimeout)
	}
	if c.PprofAddr != "" {
		if err := validateHostPort(c.PprofAddr, false, 0); err != nil {
			return fmt.Errorf("%w: pprof-addr %q: %w", ErrInvalidConfig, c.PprofAddr, err)
		}
	}

	switch strings.ToLower(strings.TrimSpace(c.LogLevel)) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("%w: log-level must be debug, info, warn, or error, got %q", ErrInvalidConfig, c.LogLevel)
	}

	return nil
}

// SlogLevel converts LogLevel into the matching slog.Level.
func (c *Config) SlogLevel() slog.Level {
	switch strings.ToLower(strings.TrimSpace(c.LogLevel)) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// applyEnv overrides defaults with non-empty PGSHARE_* environment values.
func applyEnv(cfg *Config, getenv func(string) string) error {
	if getenv == nil {
		return nil
	}

	setString(getenv, "PGSHARE_LISTEN_ADDR", &cfg.ListenAddr)
	setString(getenv, "PGSHARE_POSTGRES_ADDR", &cfg.PostgresAddr)
	setString(getenv, "PGSHARE_POSTGRES_USER", &cfg.PostgresUser)
	setString(getenv, "PGSHARE_POSTGRES_DB", &cfg.PostgresDB)
	setString(getenv, "PGSHARE_PPROF_ADDR", &cfg.PprofAddr)
	setString(getenv, "PGSHARE_LOG_LEVEL", &cfg.LogLevel)

	if err := setInt(getenv, "PGSHARE_POOL_SIZE", &cfg.PoolSize); err != nil {
		return err
	}
	if err := setDuration(getenv, "PGSHARE_DIAL_TIMEOUT", &cfg.DialTimeout); err != nil {
		return err
	}
	if err := setDuration(getenv, "PGSHARE_WAIT_TIMEOUT", &cfg.WaitTimeout); err != nil {
		return err
	}
	return setDuration(getenv, "PGSHARE_SHUTDOWN_TIMEOUT", &cfg.ShutdownTimeout)
}

func setString(getenv func(string) string, key string, dst *string) {
	if val := getenv(key); val != "" {
		*dst = val
	}
}

func setInt(getenv func(string) string, key string, dst *int) error {
	val := getenv(key)
	if val == "" {
		return nil
	}
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil {
		return fmt.Errorf("%w: %s %q is not a valid integer: %w", ErrInvalidConfig, key, val, err)
	}
	*dst = n
	return nil
}

func setDuration(getenv func(string) string, key string, dst *time.Duration) error {
	val := getenv(key)
	if val == "" {
		return nil
	}
	d, err := time.ParseDuration(strings.TrimSpace(val))
	if err != nil {
		return fmt.Errorf("%w: %s %q is not a valid duration: %w", ErrInvalidConfig, key, val, err)
	}
	*dst = d
	return nil
}

func validateHostPort(addr string, requireHost bool, minPort int) error {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("expected host:port: %w", err)
	}
	if requireHost && strings.TrimSpace(host) == "" {
		return errors.New("host must not be empty")
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return fmt.Errorf("port %q must be numeric: %w", portStr, err)
	}
	if port < minPort || port > 65535 {
		return fmt.Errorf("port %d must be between %d and 65535", port, minPort)
	}
	return nil
}

func validatePostgresIdent(name, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%w: %s must not be empty", ErrInvalidConfig, name)
	}
	if strings.ContainsRune(value, 0) {
		return fmt.Errorf("%w: %s must not contain NUL byte", ErrInvalidConfig, name)
	}
	return nil
}
