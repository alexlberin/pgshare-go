// Package server accepts client TCP connections, greets clients locally in
// pooled mode, and multiplexes Simple Query transactions across a shared pool
// of real PostgreSQL backend connections.
package server

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"pgshare/internal/config"
	"pgshare/internal/pgwire"
	"pgshare/internal/pool"
)

const (
	numClientShards = 64
	shardMask       = numClientShards - 1
)

// ErrShutdownTimeout is returned when active connections do not finish before ShutdownTimeout.
var ErrShutdownTimeout = errors.New("shutdown timeout exceeded")

// Stats holds a point-in-time snapshot of live server counters.
type Stats struct {
	ActiveClients  int64
	ActiveBackends int64
	TotalQueries   int64
	PoolTimeouts   int64
}

type clientState struct {
	conn    net.Conn
	shard   int
	backend atomic.Pointer[pgwire.Conn]
	idle    atomic.Bool
	tracked bool // guarded by owning clientShard.mu
}

// clientShard isolates connect/disconnect map locking across 64 cache lines.
type clientShard struct {
	mu      sync.Mutex
	clients map[*clientState]struct{}
	_       [48]byte
}

// keyGen batches crypto/rand reads to reduce syscalls during client greetings.
type keyGen struct {
	mu  sync.Mutex
	buf [4096]byte
	off int
}

func (g *keyGen) nextUint32() (uint32, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.off == 0 || g.off+4 > len(g.buf) {
		if _, err := rand.Read(g.buf[:]); err != nil {
			return 0, fmt.Errorf("read random bytes: %w", err)
		}
		g.off = 0
	}
	v := binary.BigEndian.Uint32(g.buf[g.off : g.off+4])
	g.off += 4
	return v, nil
}

// Server accepts client TCP connections and shares a pool of PostgreSQL backends.
type Server struct {
	cfg             config.Config
	pool            *pool.Pool
	logger          *slog.Logger
	paramStatusRaw  []byte
	keys            keyGen
	nextClientPID   atomic.Uint32
	nextClientShard atomic.Uint64
	activeClients   atomic.Int64
	activeBackends  atomic.Int64
	totalQueries    atomic.Int64
	poolTimeouts    atomic.Int64
	draining        atomic.Bool
	closing         atomic.Bool
	shards          [numClientShards]clientShard
}

// New creates a Server using cfg, p, and logger. If cfg is nil, config.Default is used.
// If logger is nil, slog.Default is used.
func New(cfg *config.Config, p *pool.Pool, logger *slog.Logger) *Server {
	var c config.Config
	if cfg != nil {
		c = *cfg
	} else {
		c = config.Default()
	}
	if logger == nil {
		logger = slog.Default()
	}
	var paramRaw []byte
	if p != nil {
		paramRaw = encodeParamPackets(p.SavedParams())
	}
	s := &Server{
		cfg:            c,
		pool:           p,
		logger:         logger,
		paramStatusRaw: paramRaw,
	}
	for i := range s.shards {
		s.shards[i].clients = make(map[*clientState]struct{})
	}
	return s
}

// Stats returns a snapshot of the server's live atomic counters.
func (s *Server) Stats() Stats {
	return Stats{
		ActiveClients:  s.activeClients.Load(),
		ActiveBackends: s.activeBackends.Load(),
		TotalQueries:   s.totalQueries.Load(),
		PoolTimeouts:   s.poolTimeouts.Load(),
	}
}

// ListenAndServe opens a TCP listener on cfg.ListenAddr and serves until ctx is canceled.
func (s *Server) ListenAndServe(ctx context.Context) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", s.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", s.cfg.ListenAddr, err)
	}
	return s.Serve(ctx, ln)
}

// Serve accepts connections on ln until ctx is canceled or ln is closed,
// unblocks idle clients, waits up to cfg.ShutdownTimeout for active
// transactions to reach 'I', and closes the pool cleanly.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	s.logger.LogAttrs(
		ctx,
		slog.LevelInfo,
		"server listening",
		slog.String("addr", ln.Addr().String()),
		slog.String("postgres_addr", s.cfg.PostgresAddr),
		slog.Int("pool_size", s.cfg.PoolSize),
	)

	serveDone := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			s.closeListener(ln)
		case <-serveDone:
		}
	}()

	drainCtx, cancelDrain := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelDrain()

	var clientWG sync.WaitGroup
	var acceptErr error
	for {
		clientConn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				break
			}
			acceptErr = fmt.Errorf("accept connection: %w", err)
			break
		}
		if tc, ok := clientConn.(*net.TCPConn); ok {
			if ndErr := tc.SetNoDelay(true); ndErr != nil {
				s.logger.LogAttrs(ctx, slog.LevelDebug, "set tcp nodelay failed", slog.Any("error", ndErr))
			}
			if kaErr := tc.SetKeepAlive(true); kaErr != nil {
				s.logger.LogAttrs(ctx, slog.LevelDebug, "set tcp keepalive failed", slog.Any("error", kaErr))
			}
		}

		clientWG.Go(func() {
			s.handleClient(drainCtx, clientConn)
		})
	}

	close(serveDone)
	<-watcherDone
	s.closeListener(ln)
	s.startDrain()

	drainErr := s.drain(&clientWG, cancelDrain)
	if s.pool != nil {
		if closeErr := s.pool.Close(); closeErr != nil {
			s.logger.Warn("pool close failed", slog.Any("error", closeErr))
		}
	}
	if acceptErr != nil {
		return acceptErr
	}
	return drainErr
}

func (s *Server) drain(clientWG *sync.WaitGroup, cancelDrain context.CancelFunc) error {
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		clientWG.Wait()
	}()

	timer := time.NewTimer(s.cfg.ShutdownTimeout)
	defer timer.Stop()

	select {
	case <-drained:
		stats := s.Stats()
		s.logger.Info(
			"server shutdown complete",
			slog.Int64("active_clients", stats.ActiveClients),
			slog.Int64("active_backends", stats.ActiveBackends),
			slog.Int64("total_queries", stats.TotalQueries),
			slog.Int64("pool_timeouts", stats.PoolTimeouts),
		)
		return nil
	case <-timer.C:
		s.logger.Warn(
			"shutdown timeout expired; closing active connections",
			slog.Duration("timeout", s.cfg.ShutdownTimeout),
		)
		cancelDrain()
		s.closeAllConns()
		<-drained
		return fmt.Errorf("%w: active connections forced closed after %s", ErrShutdownTimeout, s.cfg.ShutdownTimeout)
	}
}

// Tracking and drain state use 64 shards and Dekker-ordered atomics.
func (s *Server) trackClient(conn net.Conn) (*clientState, bool) {
	shardIdx := int(s.nextClientShard.Add(1) & shardMask)
	sh := &s.shards[shardIdx]
	sh.mu.Lock()
	if s.draining.Load() || s.closing.Load() {
		sh.mu.Unlock()
		s.closeConn(conn, "client")
		return nil, false
	}
	st := &clientState{conn: conn, shard: shardIdx, tracked: true}
	st.idle.Store(true)
	sh.clients[st] = struct{}{}
	s.activeClients.Add(1)
	sh.mu.Unlock()
	return st, true
}

func (s *Server) untrackClient(st *clientState) {
	sh := &s.shards[st.shard]
	sh.mu.Lock()
	if st.tracked {
		st.tracked = false
		s.activeClients.Add(-1)
	}
	delete(sh.clients, st)
	sh.mu.Unlock()
}

func (s *Server) markClientIdle(st *clientState) bool {
	st.idle.Store(true)
	if s.draining.Load() || s.closing.Load() {
		st.idle.Store(false)
		return false
	}
	return true
}

func (s *Server) markClientActive(st *clientState) {
	st.idle.Store(false)
}

func (s *Server) setClientBackend(st *clientState, backend *pgwire.Conn) {
	st.backend.Store(backend)
	if backend != nil && s.closing.Load() {
		if b := st.backend.Swap(nil); b != nil {
			if err := b.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				s.logger.Debug("close backend during shutdown failed", slog.Any("error", err))
			}
		}
	}
}

func (s *Server) isDraining() bool {
	return s.draining.Load() || s.closing.Load()
}

func (s *Server) startDrain() {
	s.draining.Store(true)
	idleConns := make([]net.Conn, 0, max(int(s.activeClients.Load()), 0))
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for st := range sh.clients {
			if st.idle.Load() {
				idleConns = append(idleConns, st.conn)
			}
		}
		sh.mu.Unlock()
	}

	now := time.Now()
	for _, conn := range idleConns {
		if err := conn.SetReadDeadline(now); err != nil && !errors.Is(err, net.ErrClosed) {
			s.logger.Debug("set idle drain deadline failed", slog.Any("error", err))
		}
	}
}

func (s *Server) closeAllConns() {
	s.closing.Store(true)
	toClose := make([]net.Conn, 0, max(int(s.activeClients.Load()), 0))
	backends := make([]*pgwire.Conn, 0, max(int(s.activeBackends.Load()), 0))
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for st := range sh.clients {
			toClose = append(toClose, st.conn)
			if b := st.backend.Swap(nil); b != nil {
				backends = append(backends, b)
			}
		}
		clear(sh.clients)
		sh.mu.Unlock()
	}

	for _, conn := range toClose {
		s.closeConn(conn, "active")
	}
	for _, b := range backends {
		if err := b.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			s.logger.Debug("close active backend failed", slog.Any("error", err))
		}
	}
}

func (s *Server) closeConn(conn net.Conn, role string) {
	if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		s.logger.Debug("close connection failed", slog.String("role", role), slog.Any("error", err))
	}
}

func (s *Server) closeListener(ln net.Listener) {
	if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		s.logger.Debug("close listener failed", slog.Any("error", err))
	}
}

func encodeParamPackets(params []pgwire.Packet) []byte {
	total := 0
	for _, pkt := range params {
		if len(pkt.Payload) > pgwire.MaxPacketSize-4 {
			continue
		}
		total += 5 + len(pkt.Payload)
	}
	if total == 0 {
		return nil
	}
	raw := make([]byte, 0, total)
	var hdr [5]byte
	for _, pkt := range params {
		payloadLen := len(pkt.Payload)
		if payloadLen < 0 || payloadLen > pgwire.MaxPacketSize-4 {
			continue
		}
		hdr[0] = pkt.Type
		binary.BigEndian.PutUint32(hdr[1:5], uint32(4+payloadLen))
		raw = append(raw, hdr[:]...)
		raw = append(raw, pkt.Payload...)
	}
	return raw
}
