package pool_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"pgshare/internal/pgwire"
	"pgshare/internal/pool"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

type fakeDialer struct {
	authCode    uint32
	rejectMsg   string
	readyStatus byte
	failDial    atomic.Bool
	dialErr     error
	totalDialed atomic.Int64
	active      atomic.Int64
	maxActive   atomic.Int64
	terminated  atomic.Int64
	params      [][2]string
	mu          sync.Mutex
	serverConns []net.Conn
}

func newFakeDialer() *fakeDialer {
	return &fakeDialer{
		readyStatus: pgwire.TxIdle,
		params: [][2]string{
			{"server_version", "16.4"},
			{"client_encoding", "UTF8"},
		},
	}
}

func (f *fakeDialer) dial(_ context.Context, _ string) (net.Conn, error) {
	if f.failDial.Load() {
		if f.dialErr != nil {
			return nil, f.dialErr
		}
		return nil, errors.New("dial refused")
	}

	clientSide, serverSide := net.Pipe()
	f.totalDialed.Add(1)
	cur := f.active.Add(1)
	for {
		prev := f.maxActive.Load()
		if cur <= prev || f.maxActive.CompareAndSwap(prev, cur) {
			break
		}
	}

	f.mu.Lock()
	f.serverConns = append(f.serverConns, serverSide)
	f.mu.Unlock()

	go f.serveBackend(serverSide)
	return clientSide, nil
}

func (f *fakeDialer) serveBackend(raw net.Conn) {
	defer func() {
		f.active.Add(-1)
		if err := raw.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			quietLogger().Debug("close fake backend failed", slog.Any("error", err))
		}
	}()

	c := pgwire.NewConn(raw)
	if _, err := c.ReadStartup(); err != nil {
		return
	}

	if f.rejectMsg != "" {
		if err := c.WriteError("FATAL", "28P01", f.rejectMsg); err != nil {
			return
		}
		if err := c.Flush(); err != nil {
			return
		}
		return
	}

	var auth [4]byte
	binary.BigEndian.PutUint32(auth[:], f.authCode)
	if err := c.WritePacket(pgwire.MsgAuth, auth[:]); err != nil {
		return
	}
	if f.authCode != 0 {
		if err := c.Flush(); err != nil {
			return
		}
		return
	}

	for _, kv := range f.params {
		var payload bytes.Buffer
		payload.WriteString(kv[0])
		payload.WriteByte(0)
		payload.WriteString(kv[1])
		payload.WriteByte(0)
		if err := c.WritePacket(pgwire.MsgParameterStatus, payload.Bytes()); err != nil {
			return
		}
	}
	if err := c.WriteBackendKeyData(100, 200); err != nil {
		return
	}
	if err := c.WriteReadyForQuery(f.readyStatus); err != nil {
		return
	}
	if err := c.Flush(); err != nil {
		return
	}

	for {
		pkt, err := c.ReadPacket()
		if err != nil {
			return
		}
		if pkt.Type == pgwire.MsgTerminate {
			f.terminated.Add(1)
			return
		}
	}
}

func (f *fakeDialer) closeAll() {
	f.mu.Lock()
	conns := append([]net.Conn(nil), f.serverConns...)
	f.serverConns = nil
	f.mu.Unlock()
	for _, c := range conns {
		if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			quietLogger().Debug("close test conn failed", slog.Any("error", err))
		}
	}
}

func mustClosePool(t *testing.T, p *pool.Pool) {
	t.Helper()
	if err := p.Close(); err != nil {
		t.Errorf("pool close failed: %v", err)
	}
}

func TestPoolWarmUpAndValidation(t *testing.T) {
	t.Parallel()
	fd := newFakeDialer()
	defer fd.closeAll()

	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     3,
		DialTimeout: time.Second,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New failed: %v", err)
	}
	defer mustClosePool(t, p)

	if fd.totalDialed.Load() != 1 {
		t.Fatalf("expected 1 warm-up dial, got %d", fd.totalDialed.Load())
	}
	params := p.SavedParams()
	if len(params) != 2 {
		t.Fatalf("expected 2 saved ParameterStatus packets, got %d", len(params))
	}
	// Mutating returned slice must not affect pool state.
	params[0].Payload[0] = 'X'
	if p.SavedParams()[0].Payload[0] == 'X' {
		t.Fatal("SavedParams did not clone payload")
	}

	// Bad credentials fail fast on warm-up.
	rejectDialer := newFakeDialer()
	rejectDialer.rejectMsg = "password authentication failed"
	defer rejectDialer.closeAll()
	if _, err = pool.New(t.Context(), &pool.Options{
		Addr:     "fake:5432",
		User:     "bad",
		Database: "postgres",
		MaxSize:  2,
		Dial:     rejectDialer.dial,
		Logger:   quietLogger(),
	}); err == nil {
		t.Fatal("expected error for rejected startup")
	}

	// Non-zero auth method fails fast.
	scramDialer := newFakeDialer()
	scramDialer.authCode = 10
	defer scramDialer.closeAll()
	if _, err = pool.New(t.Context(), &pool.Options{
		Addr:     "fake:5432",
		User:     "postgres",
		Database: "postgres",
		MaxSize:  2,
		Dial:     scramDialer.dial,
		Logger:   quietLogger(),
	}); !errors.Is(err, pgwire.ErrProtocol) {
		t.Fatalf("expected ErrProtocol for unsupported auth method, got %v", err)
	}

	// Non-idle ReadyForQuery fails fast.
	badReady := newFakeDialer()
	badReady.readyStatus = pgwire.TxActive
	defer badReady.closeAll()
	if _, err = pool.New(t.Context(), &pool.Options{
		Addr:     "fake:5432",
		User:     "postgres",
		Database: "postgres",
		MaxSize:  2,
		Dial:     badReady.dial,
		Logger:   quietLogger(),
	}); !errors.Is(err, pgwire.ErrProtocol) {
		t.Fatalf("expected ErrProtocol for non-idle ReadyForQuery, got %v", err)
	}

	// Option validation cases.
	if _, err = pool.New(t.Context(), nil); err == nil {
		t.Fatal("expected error for nil options")
	}
	if _, err = pool.New(t.Context(), &pool.Options{Addr: "a", User: "u", Database: "d", MaxSize: 0}); err == nil {
		t.Fatal("expected error for MaxSize=0")
	}
	if _, err = pool.New(t.Context(), &pool.Options{Addr: "a", User: "u", Database: "d", MaxSize: 10001}); err == nil {
		t.Fatal("expected error for MaxSize>10000")
	}
	if _, err = pool.New(t.Context(), &pool.Options{User: "u", Database: "d", MaxSize: 1}); err == nil {
		t.Fatal("expected error for empty Addr")
	}
	if _, err = pool.New(t.Context(), &pool.Options{Addr: "a", Database: "d", MaxSize: 1}); err == nil {
		t.Fatal("expected error for empty User")
	}
	if _, err = pool.New(t.Context(), &pool.Options{Addr: "a", User: "u", MaxSize: 1}); err == nil {
		t.Fatal("expected error for empty Database")
	}
}

func TestPoolFixedCapacityUnderConcurrency(t *testing.T) {
	t.Parallel()
	fd := newFakeDialer()
	defer fd.closeAll()

	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     5,
		DialTimeout: time.Second,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New failed: %v", err)
	}
	defer mustClosePool(t, p)

	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			for range 5 {
				conn, borrowErr := p.Borrow(t.Context())
				if borrowErr != nil {
					t.Errorf("Borrow failed: %v", borrowErr)
					return
				}
				time.Sleep(time.Millisecond)
				p.Return(conn)
			}
		})
	}
	wg.Wait()

	if got := fd.maxActive.Load(); got > 5 {
		t.Fatalf("pool exceeded capacity: maxActive=%d, want <= 5", got)
	}
	if got := fd.totalDialed.Load(); got > 5 {
		t.Fatalf("pool dialed more than MaxSize: totalDialed=%d, want <= 5", got)
	}
}

func TestPoolDiscardAndDialFailureReleaseSlots(t *testing.T) {
	t.Parallel()
	fd := newFakeDialer()
	defer fd.closeAll()

	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     2,
		DialTimeout: time.Second,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New failed: %v", err)
	}
	defer mustClosePool(t, p)

	// Repeatedly discard connections and confirm capacity stays at 2.
	for i := range 5 {
		c1, borrowErr := p.Borrow(t.Context())
		if borrowErr != nil {
			t.Fatalf("iter %d borrow c1: %v", i, borrowErr)
		}
		c2, borrowErr := p.Borrow(t.Context())
		if borrowErr != nil {
			t.Fatalf("iter %d borrow c2: %v", i, borrowErr)
		}
		p.Discard(c1)
		p.Discard(c2)
	}

	// Verify dial failure releases its slot.
	fd.failDial.Store(true)
	if _, err = p.Borrow(t.Context()); err == nil {
		t.Fatal("expected dial error")
	}
	fd.failDial.Store(false)

	c1, err := p.Borrow(t.Context())
	if err != nil {
		t.Fatalf("expected recovery borrow c1: %v", err)
	}
	c2, err := p.Borrow(t.Context())
	if err != nil {
		t.Fatalf("expected recovery borrow c2: %v", err)
	}
	p.Return(c1)
	p.Return(c2)
}

func TestPoolTimeoutSynctest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fd := newFakeDialer()
		defer fd.closeAll()

		p, err := pool.New(t.Context(), &pool.Options{
			Addr:        "fake:5432",
			User:        "postgres",
			Database:    "postgres",
			MaxSize:     1,
			DialTimeout: time.Second,
			Dial:        fd.dial,
			Logger:      quietLogger(),
		})
		if err != nil {
			t.Fatalf("pool.New failed: %v", err)
		}
		defer mustClosePool(t, p)

		held, err := p.Borrow(t.Context())
		if err != nil {
			t.Fatalf("initial borrow: %v", err)
		}

		// Timeout after fake 5s returns ErrPoolTimeout instantly.
		timeoutCtx, cancelTimeout := context.WithTimeout(t.Context(), 5*time.Second)
		start := time.Now()
		_, err = p.Borrow(timeoutCtx)
		cancelTimeout()
		if !errors.Is(err, pool.ErrPoolTimeout) {
			t.Fatalf("got err %v, want %v", err, pool.ErrPoolTimeout)
		}
		if elapsed := time.Since(start); elapsed != 5*time.Second {
			t.Fatalf("got elapsed %v, want 5s", elapsed)
		}

		// Waiter wakes immediately when held connection is returned at t=2s.
		gotCh := make(chan *pgwire.Conn, 1)
		errCh := make(chan error, 1)
		go func() {
			c, borrowErr := p.Borrow(t.Context())
			if borrowErr != nil {
				errCh <- borrowErr
				return
			}
			gotCh <- c
		}()
		time.Sleep(2 * time.Second)
		p.Return(held)

		select {
		case c := <-gotCh:
			p.Discard(c)
		case borrowErr := <-errCh:
			t.Fatalf("waiter failed after Return: %v", borrowErr)
		}

		// Waiter wakes when discarded slot allows dialing a replacement.
		c2, err := p.Borrow(t.Context())
		if err != nil {
			t.Fatalf("replacement borrow after Discard: %v", err)
		}
		p.Return(c2)
	})
}

func TestPoolCloseUnblocksWaitersSynctest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fd := newFakeDialer()
		defer fd.closeAll()

		p, err := pool.New(t.Context(), &pool.Options{
			Addr:        "fake:5432",
			User:        "postgres",
			Database:    "postgres",
			MaxSize:     1,
			DialTimeout: time.Second,
			Dial:        fd.dial,
			Logger:      quietLogger(),
		})
		if err != nil {
			t.Fatalf("pool.New failed: %v", err)
		}

		held, err := p.Borrow(t.Context())
		if err != nil {
			t.Fatalf("borrow held: %v", err)
		}

		errCh := make(chan error, 1)
		go func() {
			_, borrowErr := p.Borrow(t.Context())
			errCh <- borrowErr
		}()

		synctest.Wait()
		if err = p.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		if err = p.Close(); err != nil {
			t.Fatalf("second Close failed: %v", err)
		}

		if got := <-errCh; !errors.Is(got, pool.ErrPoolClosed) {
			t.Fatalf("waiter got %v, want %v", got, pool.ErrPoolClosed)
		}

		// Late Return on a closed pool terminates the connection safely.
		p.Return(held)

		if _, err = p.Borrow(t.Context()); !errors.Is(err, pool.ErrPoolClosed) {
			t.Fatalf("borrow after Close got %v, want %v", err, pool.ErrPoolClosed)
		}
		p.Return(nil)
		p.Discard(nil)
	})
}

func TestPoolDefaultDialerAndEdgeCases(t *testing.T) {
	t.Parallel()
	// Default TCP dialer against a closed port fails cleanly.
	var lc net.ListenConfig
	closedLn, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	closedAddr := closedLn.Addr().String()
	if closeErr := closedLn.Close(); closeErr != nil {
		t.Fatalf("close listener: %v", closeErr)
	}
	if _, err = pool.New(t.Context(), &pool.Options{
		Addr:        closedAddr,
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     1,
		DialTimeout: 300 * time.Millisecond,
		Logger:      quietLogger(),
	}); err == nil {
		t.Fatal("expected dial error against closed TCP port")
	}

	// Default TCP dialer succeeds against a loopback Postgres handshake stub.
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() {
		if closeErr := ln.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			t.Errorf("close ln: %v", closeErr)
		}
	}()
	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		defer func() {
			if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
				t.Errorf("close stub conn: %v", closeErr)
			}
		}()
		c := pgwire.NewConn(conn)
		if _, readErr := c.ReadStartup(); readErr != nil {
			return
		}
		if writeErr := c.WriteAuthOK(); writeErr != nil {
			return
		}
		// Include NoticeResponse ('N') to verify it is ignored during handshake.
		if writeErr := c.WritePacket('N', []byte("Mnotice\x00\x00")); writeErr != nil {
			return
		}
		if writeErr := c.WriteReadyForQuery(pgwire.TxIdle); writeErr != nil {
			return
		}
		if flushErr := c.Flush(); flushErr != nil {
			return
		}
		if _, readErr := c.ReadPacket(); readErr != nil {
			return
		}
	}()

	tcpPool, err := pool.New(t.Context(), &pool.Options{
		Addr:        ln.Addr().String(),
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     1,
		DialTimeout: time.Second,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("default TCP dialer pool.New failed: %v", err)
	}
	mustClosePool(t, tcpPool)

	// Handshake edge cases: short auth packet, unexpected packet type, and abrupt EOF.
	for _, tc := range []struct {
		name    string
		msgType byte
		payload []byte
		sendEOF bool
		wantErr error
	}{
		{name: "short auth", msgType: pgwire.MsgAuth, payload: []byte{0, 0}, wantErr: pgwire.ErrProtocol},
		{name: "unexpected type", msgType: 'X', payload: nil, wantErr: pgwire.ErrProtocol},
		{name: "abrupt eof", sendEOF: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dial := func(_ context.Context, _ string) (net.Conn, error) {
				cs, ss := net.Pipe()
				go func() {
					defer func() {
						if closeErr := ss.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
							t.Errorf("close pipe: %v", closeErr)
						}
					}()
					c := pgwire.NewConn(ss)
					if _, readErr := c.ReadStartup(); readErr != nil {
						return
					}
					if tc.sendEOF {
						return
					}
					if writeErr := c.WritePacket(tc.msgType, tc.payload); writeErr != nil {
						return
					}
					if flushErr := c.Flush(); flushErr != nil {
						return
					}
				}()
				return cs, nil
			}
			_, initErr := pool.New(t.Context(), &pool.Options{
				Addr:     "pipe:5432",
				User:     "postgres",
				Database: "postgres",
				MaxSize:  1,
				Dial:     dial,
				Logger:   quietLogger(),
			})
			if initErr == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if tc.wantErr != nil && !errors.Is(initErr, tc.wantErr) {
				t.Fatalf("expected %v for %s, got %v", tc.wantErr, tc.name, initErr)
			}
		})
	}
}

func TestPoolBorrowCanceledAndSlotWakeSynctest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fd := newFakeDialer()
		defer fd.closeAll()

		p, err := pool.New(t.Context(), &pool.Options{
			Addr:        "fake:5432",
			User:        "postgres",
			Database:    "postgres",
			MaxSize:     1,
			DialTimeout: time.Second,
			Dial:        fd.dial,
			Logger:      quietLogger(),
		})
		if err != nil {
			t.Fatalf("pool.New failed: %v", err)
		}
		defer mustClosePool(t, p)

		held, err := p.Borrow(t.Context())
		if err != nil {
			t.Fatalf("borrow held: %v", err)
		}

		// Canceled context returns context.Canceled (not ErrPoolTimeout).
		cancelCtx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err = p.Borrow(cancelCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}

		// Blocked waiter wakes via freed slot when held connection is discarded.
		gotCh := make(chan *pgwire.Conn, 1)
		errCh := make(chan error, 1)
		go func() {
			c, borrowErr := p.Borrow(t.Context())
			if borrowErr != nil {
				errCh <- borrowErr
				return
			}
			gotCh <- c
		}()

		synctest.Wait()
		p.Discard(held)

		select {
		case c := <-gotCh:
			p.Return(c)
		case borrowErr := <-errCh:
			t.Fatalf("waiter failed after Discard: %v", borrowErr)
		}
	})
}

func TestPoolHandshakeTimeoutSynctest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		stop := make(chan struct{})
		done := make(chan struct{})
		silentDial := func(_ context.Context, _ string) (net.Conn, error) {
			cs, ss := net.Pipe()
			go func() {
				defer close(done)
				defer func() {
					if closeErr := ss.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
						t.Errorf("close silent pipe: %v", closeErr)
					}
				}()
				c := pgwire.NewConn(ss)
				if _, err := c.ReadStartup(); err != nil {
					return
				}
				// Stay silent until test releases us.
				<-stop
			}()
			return cs, nil
		}

		start := time.Now()
		_, err := pool.New(t.Context(), &pool.Options{
			Addr:        "silent:5432",
			User:        "postgres",
			Database:    "postgres",
			MaxSize:     1,
			DialTimeout: 2 * time.Second,
			Dial:        silentDial,
			Logger:      quietLogger(),
		})
		close(stop)
		<-done
		if err == nil {
			t.Fatal("expected handshake timeout error")
		}
		if elapsed := time.Since(start); elapsed != 2*time.Second {
			t.Fatalf("expected fake elapsed 2s, got %v", elapsed)
		}
	})
}

func TestPoolBorrowAlreadyCanceledFastPath(t *testing.T) {
	t.Parallel()
	fd := newFakeDialer()
	defer fd.closeAll()

	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     1,
		DialTimeout: time.Second,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New failed: %v", err)
	}
	defer mustClosePool(t, p)

	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = p.Borrow(canceledCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on fast path, got %v", err)
	}

	expiredCtx, cancelExpired := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancelExpired()
	if _, err = p.Borrow(expiredCtx); !errors.Is(err, pool.ErrPoolTimeout) {
		t.Fatalf("expected ErrPoolTimeout on fast path, got %v", err)
	}

	// Idle connection must still be intact and borrowable.
	c, err := p.Borrow(t.Context())
	if err != nil {
		t.Fatalf("expected intact idle conn: %v", err)
	}
	p.Return(c)
}

func TestPoolDoubleReturnAndDiscardSafe(t *testing.T) {
	t.Parallel()
	fd := newFakeDialer()
	defer fd.closeAll()

	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     1,
		DialTimeout: time.Second,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New failed: %v", err)
	}
	defer mustClosePool(t, p)

	c1, err := p.Borrow(t.Context())
	if err != nil {
		t.Fatalf("borrow c1: %v", err)
	}
	// Double return and discard-after-return must be safe no-ops.
	p.Return(c1)
	p.Return(c1)
	p.Discard(c1)

	// Foreign connection must be ignored safely.
	cs, ss := net.Pipe()
	defer func() {
		if closeErr := cs.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			t.Errorf("close cs: %v", closeErr)
		}
		if closeErr := ss.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			t.Errorf("close ss: %v", closeErr)
		}
	}()
	foreign := pgwire.NewConn(cs)
	p.Return(foreign)
	p.Discard(foreign)

	// Pool capacity remains exactly 1.
	c2, err := p.Borrow(t.Context())
	if err != nil {
		t.Fatalf("borrow c2: %v", err)
	}
	timeoutCtx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if _, err = p.Borrow(timeoutCtx); !errors.Is(err, pool.ErrPoolTimeout) {
		t.Fatalf("expected capacity 1 enforced, got %v", err)
	}
	// Double discard must be safe no-op.
	p.Discard(c2)
	p.Discard(c2)
	p.Return(c2)
}

func BenchmarkPoolBorrowReturn(b *testing.B) {
	fd := newFakeDialer()
	defer fd.closeAll()

	p, err := pool.New(b.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     1,
		DialTimeout: time.Second,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if closeErr := p.Close(); closeErr != nil {
			b.Errorf("pool close: %v", closeErr)
		}
	}()

	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		conn, borrowErr := p.Borrow(ctx)
		if borrowErr != nil {
			b.Fatal(borrowErr)
		}
		p.Return(conn)
	}
}

func TestPoolWaitTimeoutOptionSynctest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fd := newFakeDialer()
		defer fd.closeAll()

		p, err := pool.New(t.Context(), &pool.Options{
			Addr:        "fake:5432",
			User:        "postgres",
			Database:    "postgres",
			MaxSize:     1,
			DialTimeout: time.Second,
			WaitTimeout: 3 * time.Second,
			Dial:        fd.dial,
			Logger:      quietLogger(),
		})
		if err != nil {
			t.Fatalf("pool.New failed: %v", err)
		}
		defer mustClosePool(t, p)

		held, err := p.Borrow(t.Context())
		if err != nil {
			t.Fatalf("borrow held: %v", err)
		}
		defer p.Return(held)

		start := time.Now()
		if _, err = p.Borrow(t.Context()); !errors.Is(err, pool.ErrPoolTimeout) {
			t.Fatalf("got err %v, want %v", err, pool.ErrPoolTimeout)
		}
		if elapsed := time.Since(start); elapsed != 3*time.Second {
			t.Fatalf("got elapsed %v, want 3s", elapsed)
		}
	})
}

func TestPoolCloseAbortsInFlightDialSynctest(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var dialCount atomic.Int64
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		done := make(chan struct{})

		dial := func(_ context.Context, _ string) (net.Conn, error) {
			cs, ss := net.Pipe()
			n := dialCount.Add(1)
			go func() {
				defer func() {
					if n > 1 {
						close(done)
					}
					if closeErr := ss.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
						t.Errorf("close pipe: %v", closeErr)
					}
				}()
				c := pgwire.NewConn(ss)
				if _, err := c.ReadStartup(); err != nil {
					return
				}
				if n == 1 {
					if err := c.WriteAuthOK(); err != nil {
						return
					}
					if err := c.WriteReadyForQuery(pgwire.TxIdle); err != nil {
						return
					}
					if err := c.Flush(); err != nil {
						return
					}
					if _, err := c.ReadPacket(); err != nil {
						return
					}
					return
				}
				// Second backend stalls during handshake until released.
				started <- struct{}{}
				<-release
			}()
			return cs, nil
		}

		p, err := pool.New(t.Context(), &pool.Options{
			Addr:        "hang:5432",
			User:        "postgres",
			Database:    "postgres",
			MaxSize:     2,
			DialTimeout: 30 * time.Second,
			Dial:        dial,
			Logger:      quietLogger(),
		})
		if err != nil {
			t.Fatalf("pool.New failed: %v", err)
		}

		held, err := p.Borrow(t.Context())
		if err != nil {
			t.Fatalf("borrow warm conn: %v", err)
		}

		errCh := make(chan error, 1)
		go func() {
			_, borrowErr := p.Borrow(t.Context())
			errCh <- borrowErr
		}()

		<-started
		start := time.Now()
		if err = p.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		if got := <-errCh; !errors.Is(got, pool.ErrPoolClosed) {
			t.Fatalf("in-flight dial got %v, want %v", got, pool.ErrPoolClosed)
		}
		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Fatalf("Close waited %v instead of aborting dial immediately", elapsed)
		}
		p.Return(held)
		close(release)
		<-done
	})
}

func TestPoolDirtyIdleConnDiscarded(t *testing.T) {
	t.Parallel()
	var dialCount atomic.Int64
	extraSent := make(chan struct{})
	dial := func(_ context.Context, _ string) (net.Conn, error) {
		cs, ss := net.Pipe()
		n := dialCount.Add(1)
		go func() {
			defer func() {
				if closeErr := ss.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
					t.Errorf("close pipe: %v", closeErr)
				}
			}()
			c := pgwire.NewConn(ss)
			if _, err := c.ReadStartup(); err != nil {
				return
			}
			if err := c.WriteAuthOK(); err != nil {
				return
			}
			if err := c.WriteReadyForQuery(pgwire.TxIdle); err != nil {
				return
			}
			if n == 1 {
				// Append unexpected extra packet so bufio.Reader keeps buffered bytes.
				if err := c.WriteReadyForQuery(pgwire.TxIdle); err != nil {
					return
				}
			}
			if err := c.Flush(); err != nil {
				return
			}
			if n == 1 {
				close(extraSent)
			}
			if _, err := c.ReadPacket(); err != nil {
				return
			}
		}()
		return cs, nil
	}

	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "dirty:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     1,
		DialTimeout: time.Second,
		Dial:        dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New failed: %v", err)
	}
	defer mustClosePool(t, p)

	<-extraSent
	// Borrow must discard the dirty idle backend and dial a clean replacement.
	conn, err := p.Borrow(t.Context())
	if err != nil {
		t.Fatalf("borrow replacement failed: %v", err)
	}
	if conn.Buffered() != 0 {
		t.Fatalf("expected clean replacement conn, got %d buffered bytes", conn.Buffered())
	}
	if dialCount.Load() < 2 {
		t.Fatalf("expected dirty idle conn replacement, dialCount=%d", dialCount.Load())
	}
	p.Return(conn)
}

func TestPoolLargeMaxSizeMapOwnership(t *testing.T) {
	t.Parallel()
	fd := newFakeDialer()
	defer fd.closeAll()

	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     40,
		DialTimeout: time.Second,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New failed: %v", err)
	}
	defer mustClosePool(t, p)

	conns := make([]*pgwire.Conn, 0, 10)
	for range 10 {
		c, borrowErr := p.Borrow(t.Context())
		if borrowErr != nil {
			t.Fatalf("borrow: %v", borrowErr)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		p.Return(c)
		// Double return and discard-after-return stay safe on map path.
		p.Return(c)
		p.Discard(c)
	}
}

func TestPoolHighConcurrencyParallel(t *testing.T) {
	t.Parallel()
	fd := newFakeDialer()
	defer fd.closeAll()

	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     5,
		DialTimeout: time.Second,
		WaitTimeout: 5 * time.Second,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New failed: %v", err)
	}
	defer mustClosePool(t, p)

	var wg sync.WaitGroup
	var inFlight, maxInFlight, discards atomic.Int64
	for g := range 100 {
		wg.Go(func() {
			for i := range 50 {
				conn, borrowErr := p.Borrow(t.Context())
				if borrowErr != nil {
					t.Errorf("borrow failed (g=%d, i=%d): %v", g, i, borrowErr)
					return
				}
				cur := inFlight.Add(1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}
				if i%17 == 0 && g%5 == 0 {
					discards.Add(1)
					inFlight.Add(-1)
					p.Discard(conn)
				} else {
					inFlight.Add(-1)
					p.Return(conn)
				}
			}
		})
	}
	wg.Wait()

	if got := maxInFlight.Load(); got > 5 {
		t.Fatalf("pool handed out more than MaxSize concurrently: maxInFlight=%d", got)
	}
	if got, wantMax := fd.totalDialed.Load(), 5+discards.Load(); got > wantMax {
		t.Fatalf("pool dialed more backends than capacity+discards: totalDialed=%d, max=%d", got, wantMax)
	}
}

func BenchmarkPoolBorrowReturnParallel(b *testing.B) {
	fd := newFakeDialer()
	defer fd.closeAll()

	p, err := pool.New(b.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     8,
		DialTimeout: time.Second,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if closeErr := p.Close(); closeErr != nil {
			b.Errorf("pool close: %v", closeErr)
		}
	}()

	ctx := b.Context()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			conn, borrowErr := p.Borrow(ctx)
			if borrowErr != nil {
				b.Error(borrowErr)
				return
			}
			p.Return(conn)
		}
	})
}

func TestPoolFiftyFiveThousandConcurrentBorrowers(t *testing.T) {
	t.Parallel()
	fd := newFakeDialer()
	defer fd.closeAll()

	const maxBackends = 16
	const numBorrowers = 55000
	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     maxBackends,
		DialTimeout: 5 * time.Second,
		WaitTimeout: 30 * time.Second,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New failed: %v", err)
	}
	defer mustClosePool(t, p)

	var wg sync.WaitGroup
	var inFlight, maxInFlight, discards atomic.Int64
	for g := range numBorrowers {
		wg.Go(func() {
			conn, borrowErr := p.Borrow(t.Context())
			if borrowErr != nil {
				t.Errorf("borrower %d failed: %v", g, borrowErr)
				return
			}
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			if g%2500 == 0 {
				discards.Add(1)
				inFlight.Add(-1)
				p.Discard(conn)
				return
			}
			inFlight.Add(-1)
			p.Return(conn)
		})
	}
	wg.Wait()

	if got := maxInFlight.Load(); got > maxBackends {
		t.Fatalf("exceeded MaxSize under 55k load: maxInFlight=%d", got)
	}
	if got, wantMax := fd.totalDialed.Load(), int64(maxBackends)+discards.Load(); got > wantMax {
		t.Fatalf("dialed more than capacity+discards: totalDialed=%d, max=%d", got, wantMax)
	}
}

func TestPoolMassTimeoutStormO1(t *testing.T) {
	t.Parallel()
	fd := newFakeDialer()
	defer fd.closeAll()

	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     4,
		DialTimeout: time.Second,
		WaitTimeout: 20 * time.Millisecond,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New failed: %v", err)
	}
	defer mustClosePool(t, p)

	held := make([]*pgwire.Conn, 4)
	for i := range held {
		held[i], err = p.Borrow(t.Context())
		if err != nil {
			t.Fatalf("borrow slot %d: %v", i, err)
		}
	}

	const numWaiters = 5000
	start := time.Now()
	var wg sync.WaitGroup
	var timeouts atomic.Int64
	for range numWaiters {
		wg.Go(func() {
			if _, borrowErr := p.Borrow(t.Context()); errors.Is(borrowErr, pool.ErrPoolTimeout) {
				timeouts.Add(1)
			} else {
				t.Errorf("expected ErrPoolTimeout, got %v", borrowErr)
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	if timeouts.Load() != numWaiters {
		t.Fatalf("expected %d timeouts, got %d", numWaiters, timeouts.Load())
	}
	if elapsed > 3*time.Second {
		t.Fatalf("5,000-waiter timeout storm took too long: %s", elapsed)
	}

	for _, c := range held {
		p.Return(c)
	}
	// Pool must remain completely healthy after the timeout storm.
	c, err := p.Borrow(t.Context())
	if err != nil {
		t.Fatalf("recovery borrow after storm: %v", err)
	}
	p.Return(c)
}

func TestPoolDirtyReturnAndClosedReturn(t *testing.T) {
	t.Parallel()
	var dialCount atomic.Int64
	extraSent := make(chan struct{}, 1)
	dial := func(_ context.Context, _ string) (net.Conn, error) {
		cs, ss := net.Pipe()
		n := dialCount.Add(1)
		go func() {
			defer func() {
				if closeErr := ss.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
					t.Errorf("close pipe: %v", closeErr)
				}
			}()
			c := pgwire.NewConn(ss)
			if _, err := c.ReadStartup(); err != nil {
				return
			}
			if err := c.WriteAuthOK(); err != nil {
				return
			}
			if err := c.WriteReadyForQuery(pgwire.TxIdle); err != nil {
				return
			}
			if err := c.Flush(); err != nil {
				return
			}
			if n == 1 {
				// Wait for caller to borrow, then send two extra packets to dirty bufio.Reader.
				<-extraSent
				if err := c.WriteReadyForQuery(pgwire.TxIdle); err != nil {
					return
				}
				if err := c.WriteReadyForQuery(pgwire.TxIdle); err != nil {
					return
				}
				if err := c.Flush(); err != nil {
					return
				}
			}
			if _, err := c.ReadPacket(); err != nil {
				return
			}
		}()
		return cs, nil
	}

	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "dirty-ret:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     1,
		DialTimeout: time.Second,
		Dial:        dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New failed: %v", err)
	}

	conn, err := p.Borrow(t.Context())
	if err != nil {
		t.Fatalf("borrow 1: %v", err)
	}
	extraSent <- struct{}{}
	// Read one packet so the second stays buffered inside conn's bufio.Reader.
	if _, err = conn.ReadPacket(); err != nil {
		t.Fatalf("read first extra packet: %v", err)
	}
	if conn.Buffered() == 0 {
		t.Fatal("expected second extra packet buffered")
	}
	p.Return(conn)

	// Next borrow must dial a clean replacement.
	clean, err := p.Borrow(t.Context())
	if err != nil {
		t.Fatalf("borrow clean replacement: %v", err)
	}
	if dialCount.Load() < 2 {
		t.Fatalf("expected dirty return replacement, dialCount=%d", dialCount.Load())
	}
	// Closing pool while clean is borrowed, then returning clean terminates it safely.
	mustClosePool(t, p)
	p.Return(clean)
}

func TestPoolReturnDiscardCloseABARaceStress(t *testing.T) {
	t.Parallel()
	for iter := range 100 {
		fd := newFakeDialer()
		p, err := pool.New(t.Context(), &pool.Options{
			Addr:        "aba:5432",
			User:        "postgres",
			Database:    "postgres",
			MaxSize:     2,
			DialTimeout: time.Second,
			WaitTimeout: 50 * time.Millisecond,
			Dial:        fd.dial,
			Logger:      quietLogger(),
		})
		if err != nil {
			fd.closeAll()
			t.Fatalf("iter %d pool.New: %v", iter, err)
		}

		var wg sync.WaitGroup
		for g := range 16 {
			wg.Go(func() {
				for i := range 20 {
					c, borrowErr := p.Borrow(t.Context())
					if borrowErr != nil {
						return
					}
					if (g+i)%3 == 0 {
						p.Discard(c)
					} else {
						p.Return(c)
					}
				}
			})
		}
		wg.Go(func() {
			time.Sleep(time.Millisecond)
			if closeErr := p.Close(); closeErr != nil {
				t.Errorf("iter %d Close: %v", iter, closeErr)
			}
		})
		wg.Wait()
		mustClosePool(t, p)
		fd.closeAll()
	}
}

func BenchmarkPoolBorrowWaitTimeoutFastPath(b *testing.B) {
	fd := newFakeDialer()
	defer fd.closeAll()

	p, err := pool.New(b.Context(), &pool.Options{
		Addr:        "fake:5432",
		User:        "postgres",
		Database:    "postgres",
		MaxSize:     8,
		DialTimeout: time.Second,
		WaitTimeout: 5 * time.Second,
		Dial:        fd.dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if closeErr := p.Close(); closeErr != nil {
			b.Errorf("pool close: %v", closeErr)
		}
	}()

	ctx := b.Context()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			conn, borrowErr := p.Borrow(ctx)
			if borrowErr != nil {
				b.Error(borrowErr)
				return
			}
			p.Return(conn)
		}
	})
}
