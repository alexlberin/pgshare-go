package server_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"pgshare/internal/config"
	"pgshare/internal/pgwire"
	"pgshare/internal/pool"
	"pgshare/internal/server"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func startListener(t *testing.T) net.Listener {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return ln
}

func newTestPool(t *testing.T, cfg *config.Config) *pool.Pool {
	t.Helper()
	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        cfg.PostgresAddr,
		User:        cfg.PostgresUser,
		Database:    cfg.PostgresDB,
		MaxSize:     cfg.PoolSize,
		DialTimeout: cfg.DialTimeout,
		WaitTimeout: cfg.WaitTimeout,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New: %v", err)
	}
	return p
}

func startPooledServerWithLogger(t *testing.T, cfg *config.Config, logger *slog.Logger) (srv *server.Server, addr string, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	p := newTestPool(t, cfg)
	ln := startListener(t)
	ctx, stop := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	srv = server.New(cfg, p, logger)
	go func() {
		errCh <- srv.Serve(ctx, ln)
	}()
	return srv, ln.Addr().String(), stop, errCh
}

func startPooledServer(t *testing.T, cfg *config.Config) (addr string, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	_, addr, cancel, done = startPooledServerWithLogger(t, cfg, quietLogger())
	return addr, cancel, done
}

func mustClose(t *testing.T, c io.Closer) {
	t.Helper()
	if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Errorf("close failed: %v", err)
	}
}

func dialAndGreet(t *testing.T, addr, db string) (raw net.Conn, c *pgwire.Conn, params map[string]string, pid uint32) {
	t.Helper()
	dialer := net.Dialer{Timeout: 2 * time.Second}
	var err error
	raw, err = dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	c = pgwire.NewConn(raw)
	if err = c.WriteStartup("postgres", db); err != nil {
		mustClose(t, raw)
		t.Fatalf("WriteStartup: %v", err)
	}
	if err = c.Flush(); err != nil {
		mustClose(t, raw)
		t.Fatalf("Flush startup: %v", err)
	}

	params = make(map[string]string)
	for {
		pkt, readErr := c.ReadPacket()
		if readErr != nil {
			mustClose(t, raw)
			t.Fatalf("read greeting packet: %v", readErr)
		}
		switch pkt.Type {
		case pgwire.MsgAuth:
		case pgwire.MsgParameterStatus:
			parts := bytes.Split(pkt.Payload, []byte{0})
			if len(parts) >= 2 {
				params[string(parts[0])] = string(parts[1])
			}
		case pgwire.MsgBackendKeyData:
			pid = binary.BigEndian.Uint32(pkt.Payload[0:4])
		case pgwire.MsgReadyForQuery:
			status, ok := pgwire.ReadyStatus(pkt.Payload)
			if !ok || status != pgwire.TxIdle {
				mustClose(t, raw)
				t.Fatalf("expected ReadyForQuery 'I', got %q", pkt.Payload)
			}
			return raw, c, params, pid
		case pgwire.MsgErrorResponse:
			mustClose(t, raw)
			t.Fatalf("unexpected greeting error: %s", pgwire.ErrorMessage(pkt.Payload))
		}
	}
}

func runQuery(t *testing.T, c *pgwire.Conn, sql string) (value string, txStatus byte, errCode string) {
	t.Helper()
	if err := c.WritePacket(pgwire.MsgQuery, append([]byte(sql), 0)); err != nil {
		t.Fatalf("write query %q: %v", sql, err)
	}
	if err := c.Flush(); err != nil {
		t.Fatalf("flush query %q: %v", sql, err)
	}

	for {
		pkt, err := c.ReadPacket()
		if err != nil {
			t.Fatalf("read reply for %q: %v", sql, err)
		}
		switch pkt.Type {
		case pgwire.MsgDataRow:
			if len(pkt.Payload) >= 6 {
				vLen := binary.BigEndian.Uint32(pkt.Payload[2:6])
				if vLen <= math.MaxInt32 && len(pkt.Payload) >= 6+int(vLen) {
					value = string(pkt.Payload[6 : 6+int(vLen)])
				}
			}
		case pgwire.MsgErrorResponse:
			errCode = extractErrorCode(pkt.Payload)
		case pgwire.MsgReadyForQuery:
			status, ok := pgwire.ReadyStatus(pkt.Payload)
			if !ok {
				t.Fatalf("invalid ReadyForQuery status: %q", pkt.Payload)
			}
			return value, status, errCode
		}
	}
}

func extractErrorCode(payload []byte) string {
	pos := 0
	for pos < len(payload) {
		fieldType := payload[pos]
		if fieldType == 0 {
			return ""
		}
		pos++
		end := bytes.IndexByte(payload[pos:], 0)
		if end < 0 {
			return ""
		}
		val := string(payload[pos : pos+end])
		pos += end + 1
		if fieldType == 'C' {
			return val
		}
	}
	return ""
}

func TestFiftyClientsShareFiveBackends(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 5
	cfg.WaitTimeout = 5 * time.Second
	cfg.ShutdownTimeout = 2 * time.Second
	addr, stop, srvDone := startPooledServer(t, &cfg)

	const numClients = 50
	const queriesPerClient = 5
	pids := make([]uint32, numClients)

	var wg sync.WaitGroup
	for i := range numClients {
		wg.Go(func() {
			raw, c, params, pid := dialAndGreet(t, addr, "postgres")
			defer mustClose(t, raw)

			if params["server_version"] != "16.4" {
				t.Errorf("client %d missing saved ParameterStatus: %v", i, params)
				return
			}
			pids[i] = pid

			for range queriesPerClient {
				val, status, errCode := runQuery(t, c, "SELECT 1")
				if errCode != "" || val != "1" || status != pgwire.TxIdle {
					t.Errorf("client %d unexpected query result: val=%q status=%q errCode=%q", i, val, status, errCode)
					return
				}
			}

			if err := c.WritePacket(pgwire.MsgTerminate, nil); err != nil {
				t.Errorf("client %d write Terminate: %v", i, err)
				return
			}
			if err := c.Flush(); err != nil {
				t.Errorf("client %d flush Terminate: %v", i, err)
			}
		})
	}
	wg.Wait()

	seen := make(map[uint32]struct{}, numClients)
	for _, pid := range pids {
		seen[pid] = struct{}{}
	}
	if len(seen) != numClients {
		t.Fatalf("expected %d unique client BackendKeyData PIDs, got %d", numClients, len(seen))
	}
	if got := fp.maxConcurrent.Load(); got > 5 {
		t.Fatalf("max concurrent backends = %d, want <= 5", got)
	}
	if got := fp.totalAccepted.Load(); got > 5 {
		t.Fatalf("total backend connections = %d, want <= 5", got)
	}
	if got := fp.totalQueries.Load(); got != numClients*queriesPerClient {
		t.Fatalf("total queries = %d, want %d", got, numClients*queriesPerClient)
	}
	if got := fp.terminateCount.Load(); got != 0 {
		t.Fatalf("client Terminate leaked to backend %d times", got)
	}

	stop()
	if err := <-srvDone; err != nil {
		t.Fatalf("server shutdown error: %v", err)
	}
}

func TestTransactionPinningAcrossBeginAndCommit(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 2
	addr, stop, srvDone := startPooledServer(t, &cfg)

	rawA, clientA, _, _ := dialAndGreet(t, addr, "postgres")

	// Start transaction and verify backend PID stays pinned across queries and failed state.
	if _, status, _ := runQuery(t, clientA, "BEGIN"); status != pgwire.TxActive {
		t.Fatalf("expected TxActive after BEGIN, got %q", status)
	}
	pid1, status, _ := runQuery(t, clientA, "SELECT pg_backend_pid()")
	if status != pgwire.TxActive || pid1 == "" {
		t.Fatalf("unexpected pid1=%q status=%q", pid1, status)
	}

	// Concurrent clients run freely on the other pooled backend.
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			raw, c, _, _ := dialAndGreet(t, addr, "postgres")
			defer mustClose(t, raw)
			val, st, errCode := runQuery(t, c, "SELECT 1")
			if errCode != "" || val != "1" || st != pgwire.TxIdle {
				t.Errorf("concurrent query failed: val=%q st=%q err=%q", val, st, errCode)
			}
		})
	}
	wg.Wait()

	pid2, status, _ := runQuery(t, clientA, "SELECT pg_backend_pid()")
	if status != pgwire.TxActive || pid2 != pid1 {
		t.Fatalf("transaction lost pinned backend: pid1=%q pid2=%q status=%q", pid1, pid2, status)
	}

	// Error inside transaction puts status into 'E' while keeping backend pinned.
	_, status, errCode := runQuery(t, clientA, "FAIL")
	if errCode != "42601" || status != pgwire.TxFailed {
		t.Fatalf("expected 42601 + TxFailed, got err=%q status=%q", errCode, status)
	}
	pid3, status, _ := runQuery(t, clientA, "SELECT pg_backend_pid()")
	if status != pgwire.TxFailed || pid3 != pid1 {
		t.Fatalf("failed transaction lost pinned backend: pid1=%q pid3=%q status=%q", pid1, pid3, status)
	}

	if _, status, _ = runQuery(t, clientA, "ROLLBACK"); status != pgwire.TxIdle {
		t.Fatalf("expected TxIdle after ROLLBACK, got %q", status)
	}
	if _, status, _ = runQuery(t, clientA, "BEGIN"); status != pgwire.TxActive {
		t.Fatalf("expected TxActive after second BEGIN, got %q", status)
	}
	if _, status, _ = runQuery(t, clientA, "COMMIT"); status != pgwire.TxIdle {
		mustClose(t, rawA)
		t.Fatalf("expected TxIdle after COMMIT, got %q", status)
	}
	mustClose(t, rawA)

	stop()
	if err := <-srvDone; err != nil {
		t.Fatalf("server shutdown error: %v", err)
	}
}

func TestMidTransactionDisconnectDiscardsAndReplacesBackend(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 2
	addr, stop, srvDone := startPooledServer(t, &cfg)

	for range 5 {
		raw, c, _, _ := dialAndGreet(t, addr, "postgres")
		if _, status, _ := runQuery(t, c, "BEGIN"); status != pgwire.TxActive {
			mustClose(t, raw)
			t.Fatalf("expected TxActive, got %q", status)
		}
		// Abrupt disconnect mid-transaction.
		mustClose(t, raw)
		time.Sleep(15 * time.Millisecond)
	}

	// Prove both pool slots are still available simultaneously after discards.
	raw1, c1, _, _ := dialAndGreet(t, addr, "postgres")
	raw2, c2, _, _ := dialAndGreet(t, addr, "postgres")

	if _, status, _ := runQuery(t, c1, "BEGIN"); status != pgwire.TxActive {
		mustClose(t, raw1)
		mustClose(t, raw2)
		t.Fatalf("c1 BEGIN status = %q, want TxActive", status)
	}
	if _, status, _ := runQuery(t, c2, "BEGIN"); status != pgwire.TxActive {
		mustClose(t, raw1)
		mustClose(t, raw2)
		t.Fatalf("c2 BEGIN status = %q, want TxActive", status)
	}
	if _, status, _ := runQuery(t, c1, "COMMIT"); status != pgwire.TxIdle {
		mustClose(t, raw1)
		mustClose(t, raw2)
		t.Fatalf("c1 COMMIT status = %q, want TxIdle", status)
	}
	if _, status, _ := runQuery(t, c2, "COMMIT"); status != pgwire.TxIdle {
		mustClose(t, raw1)
		mustClose(t, raw2)
		t.Fatalf("c2 COMMIT status = %q, want TxIdle", status)
	}
	mustClose(t, raw1)
	mustClose(t, raw2)

	if got := fp.uncleanDisconnects.Load(); got < 5 {
		t.Fatalf("expected at least 5 unclean backend disconnects, got %d", got)
	}

	stop()
	if err := <-srvDone; err != nil {
		t.Fatalf("server shutdown error: %v", err)
	}
}

func TestPoolTimeoutAndUnsupportedPacketKeepClientUsable(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 1
	cfg.WaitTimeout = 80 * time.Millisecond
	addr, stop, srvDone := startPooledServer(t, &cfg)

	rawA, cA, _, _ := dialAndGreet(t, addr, "postgres")
	rawB, cB, _, _ := dialAndGreet(t, addr, "postgres")

	// Client A holds the only backend connection in a transaction.
	if _, status, _ := runQuery(t, cA, "BEGIN"); status != pgwire.TxActive {
		t.Fatalf("cA BEGIN status = %q", status)
	}

	// Client B hits pool timeout -> gets 53300 + ReadyForQuery('I').
	_, status, errCode := runQuery(t, cB, "SELECT 1")
	if errCode != "53300" || status != pgwire.TxIdle {
		t.Fatalf("expected 53300 + TxIdle, got err=%q status=%q", errCode, status)
	}

	// Client B sends unsupported extended query 'P' -> gets 0A000 + ReadyForQuery('I').
	if err := cB.WritePacket('P', []byte("stmt\x00SELECT 1\x00\x00\x00")); err != nil {
		t.Fatalf("cB write Parse: %v", err)
	}
	if err := cB.Flush(); err != nil {
		t.Fatalf("cB flush Parse: %v", err)
	}
	pkt, err := cB.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgErrorResponse || extractErrorCode(pkt.Payload) != "0A000" {
		t.Fatalf("expected 0A000 ErrorResponse for cB, got %+v, err=%v", pkt, err)
	}
	pkt, err = cB.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgReadyForQuery || !bytes.Equal(pkt.Payload, []byte{pgwire.TxIdle}) {
		t.Fatalf("expected ReadyForQuery('I') after cB error, got %+v, err=%v", pkt, err)
	}

	// Client A sends unsupported 'P' mid-tx -> gets 0A000 + ReadyForQuery('T').
	if err = cA.WritePacket('P', []byte("stmt\x00SELECT 1\x00\x00\x00")); err != nil {
		t.Fatalf("cA write Parse: %v", err)
	}
	if err = cA.Flush(); err != nil {
		t.Fatalf("cA flush Parse: %v", err)
	}
	pkt, err = cA.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgErrorResponse || extractErrorCode(pkt.Payload) != "0A000" {
		t.Fatalf("expected 0A000 ErrorResponse for cA, got %+v, err=%v", pkt, err)
	}
	pkt, err = cA.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgReadyForQuery || !bytes.Equal(pkt.Payload, []byte{pgwire.TxActive}) {
		t.Fatalf("expected ReadyForQuery('T') after cA error, got %+v, err=%v", pkt, err)
	}

	// After Client A commits, Client B can run a query cleanly on the same socket.
	if _, status, _ = runQuery(t, cA, "COMMIT"); status != pgwire.TxIdle {
		t.Fatalf("cA COMMIT status = %q", status)
	}
	val, status, errCode := runQuery(t, cB, "SELECT 1")
	mustClose(t, rawA)
	mustClose(t, rawB)
	if errCode != "" || val != "1" || status != pgwire.TxIdle {
		t.Fatalf("expected cB recovery SELECT 1, got val=%q status=%q err=%q", val, status, errCode)
	}

	stop()
	if err = <-srvDone; err != nil {
		t.Fatalf("server shutdown error: %v", err)
	}
}

func TestStartupValidationAndLocalTerminate(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 1
	addr, stop, srvDone := startPooledServer(t, &cfg)

	dialer := net.Dialer{Timeout: 2 * time.Second}

	// Wrong user is rejected locally with FATAL 28000.
	badRaw, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial bad user: %v", err)
	}
	badClient := pgwire.NewConn(badRaw)
	if err = badClient.WriteStartup("wrong", "postgres"); err != nil {
		t.Fatalf("write bad startup: %v", err)
	}
	if err = badClient.Flush(); err != nil {
		t.Fatalf("flush bad startup: %v", err)
	}
	pkt, err := badClient.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgErrorResponse || extractErrorCode(pkt.Payload) != "28000" {
		t.Fatalf("expected 28000 ErrorResponse, got %+v, err=%v", pkt, err)
	}
	mustClose(t, badRaw)

	// Omitted database defaults to user; 10 sequential clients send 'X' without closing the pooled backend.
	for range 10 {
		raw, c, _, _ := dialAndGreet(t, addr, "")
		if val, st, code := runQuery(t, c, "SELECT 1"); code != "" || val != "1" || st != pgwire.TxIdle {
			mustClose(t, raw)
			t.Fatalf("unexpected result: val=%q st=%q code=%q", val, st, code)
		}
		if err = c.WritePacket(pgwire.MsgTerminate, nil); err != nil {
			mustClose(t, raw)
			t.Fatalf("write Terminate: %v", err)
		}
		if err = c.Flush(); err != nil {
			mustClose(t, raw)
			t.Fatalf("flush Terminate: %v", err)
		}
		mustClose(t, raw)
	}

	if got := fp.totalAccepted.Load(); got != 1 {
		t.Fatalf("expected 1 reused backend connection, got %d", got)
	}
	if got := fp.terminateCount.Load(); got != 0 {
		t.Fatalf("expected 0 backend Terminates before shutdown, got %d", got)
	}

	stop()
	if err = <-srvDone; err != nil {
		t.Fatalf("server shutdown error: %v", err)
	}
}

func TestCancelRequestAndSSLReject(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	addr, stop, srvDone := startPooledServer(t, &cfg)

	dialer := net.Dialer{Timeout: 2 * time.Second}

	// CancelRequest closes cleanly.
	cancelRaw, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial cancel: %v", err)
	}
	var cancelPkt [16]byte
	binary.BigEndian.PutUint32(cancelPkt[0:4], 16)
	binary.BigEndian.PutUint32(cancelPkt[4:8], pgwire.CancelRequestCode)
	binary.BigEndian.PutUint32(cancelPkt[8:12], 123)
	binary.BigEndian.PutUint32(cancelPkt[12:16], 456)
	if _, err = cancelRaw.Write(cancelPkt[:]); err != nil {
		t.Fatalf("write CancelRequest: %v", err)
	}
	var one [1]byte
	if err = cancelRaw.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if _, err = cancelRaw.Read(one[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after CancelRequest, got %v", err)
	}
	mustClose(t, cancelRaw)

	// SSLRequest gets 'N', repeated SSLRequest closes cleanly.
	sslRaw, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial ssl: %v", err)
	}
	var sslPkt [8]byte
	binary.BigEndian.PutUint32(sslPkt[0:4], 8)
	binary.BigEndian.PutUint32(sslPkt[4:8], pgwire.SSLRequestCode)
	if _, err = sslRaw.Write(sslPkt[:]); err != nil {
		t.Fatalf("write first SSLRequest: %v", err)
	}
	if _, err = io.ReadFull(sslRaw, one[:]); err != nil || one[0] != 'N' {
		t.Fatalf("expected 'N', got %q, err=%v", one[0], err)
	}
	if _, err = sslRaw.Write(sslPkt[:]); err != nil {
		t.Fatalf("write second SSLRequest: %v", err)
	}
	if err = sslRaw.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if _, err = sslRaw.Read(one[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF after repeated SSLRequest, got %v", err)
	}
	mustClose(t, sslRaw)

	stop()
	if err = <-srvDone; err != nil {
		t.Fatalf("server shutdown error: %v", err)
	}
}

func TestGracefulShutdownDrainAndTimeout(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()
	fp := startFakePostgres(t)
	defer fp.close()

	// Clean drain: idle client disconnects immediately while active tx finishes COMMIT.
	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 2
	cfg.ShutdownTimeout = 3 * time.Second
	srv, addr, stop, srvDone := startPooledServerWithLogger(t, &cfg, quietLogger())

	activeRaw, activeClient, _, _ := dialAndGreet(t, addr, "postgres")
	idleRaw, _, _, _ := dialAndGreet(t, addr, "postgres")
	defer mustClose(t, idleRaw)

	if _, status, _ := runQuery(t, activeClient, "BEGIN"); status != pgwire.TxActive {
		mustClose(t, activeRaw)
		t.Fatalf("expected TxActive, got %q", status)
	}

	// Start drain shutdown.
	stop()

	// Idle client must be unblocked and closed promptly (far earlier than 3s ShutdownTimeout).
	if err := idleRaw.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set idle deadline: %v", err)
	}
	var one [1]byte
	if _, err := idleRaw.Read(one[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("expected idle client EOF during drain, got %v", err)
	}

	// Active transaction continues running queries and finishes COMMIT cleanly.
	if val, st, code := runQuery(t, activeClient, "SELECT 1"); code != "" || val != "1" || st != pgwire.TxActive {
		mustClose(t, activeRaw)
		t.Fatalf("active tx SELECT 1 failed during drain: val=%q st=%q code=%q", val, st, code)
	}
	if _, st, code := runQuery(t, activeClient, "COMMIT"); code != "" || st != pgwire.TxIdle {
		mustClose(t, activeRaw)
		t.Fatalf("active tx COMMIT failed during drain: st=%q code=%q", st, code)
	}
	mustClose(t, activeRaw)

	if err := <-srvDone; err != nil {
		t.Fatalf("expected clean drain, got %v", err)
	}
	stats := srv.Stats()
	if stats.ActiveClients != 0 || stats.ActiveBackends != 0 || stats.TotalQueries < 3 {
		t.Fatalf("unexpected post-drain stats: %+v", stats)
	}

	// Timeout force-close case: active transaction held past ShutdownTimeout.
	cfg.ShutdownTimeout = 100 * time.Millisecond
	_, addr2, stop2, srvDone2 := startPooledServerWithLogger(t, &cfg, quietLogger())
	raw2, c2, _, _ := dialAndGreet(t, addr2, "postgres")
	defer mustClose(t, raw2)
	if _, st, _ := runQuery(t, c2, "BEGIN"); st != pgwire.TxActive {
		t.Fatalf("expected TxActive, got %q", st)
	}

	stop2()
	if err := <-srvDone2; !errors.Is(err, server.ErrShutdownTimeout) {
		t.Fatalf("got err %v, want %v", err, server.ErrShutdownTimeout)
	}
	waitForGoroutines(t, baseGoroutines+2)
}

func TestAtomicMetricsAndQueryDurationLog(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 1
	cfg.WaitTimeout = 60 * time.Millisecond
	srv, addr, stop, srvDone := startPooledServerWithLogger(t, &cfg, logger)

	rawA, cA, _, _ := dialAndGreet(t, addr, "postgres")
	rawB, cB, _, _ := dialAndGreet(t, addr, "postgres")

	if _, st, _ := runQuery(t, cA, "BEGIN"); st != pgwire.TxActive {
		t.Fatalf("cA BEGIN status = %q", st)
	}
	live := srv.Stats()
	if live.ActiveClients != 2 || live.ActiveBackends != 1 || live.TotalQueries != 1 {
		t.Fatalf("unexpected live stats: %+v", live)
	}

	if _, _, code := runQuery(t, cB, "SELECT 1"); code != "53300" {
		t.Fatalf("expected 53300 timeout, got %q", code)
	}
	if _, st, _ := runQuery(t, cA, "COMMIT"); st != pgwire.TxIdle {
		t.Fatalf("cA COMMIT status = %q", st)
	}
	mustClose(t, rawA)
	mustClose(t, rawB)

	stop()
	if err := <-srvDone; err != nil {
		t.Fatalf("shutdown error: %v", err)
	}

	final := srv.Stats()
	if final.ActiveClients != 0 || final.ActiveBackends != 0 || final.TotalQueries != 2 || final.PoolTimeouts != 1 {
		t.Fatalf("unexpected final stats: %+v", final)
	}
	logs := logBuf.String()
	for _, want := range []string{"duration_us=", "active_clients=", "active_backends=", "total_queries=", "pool_timeouts="} {
		if !strings.Contains(logs, want) {
			t.Errorf("expected query log to contain %s, got:\n%s", want, logs)
		}
	}
}

func TestBackendDropMidQuerySelfHeals(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 1
	srv, addr, stop, srvDone := startPooledServerWithLogger(t, &cfg, quietLogger())

	raw1, c1, _, _ := dialAndGreet(t, addr, "postgres")
	if err := c1.WritePacket(pgwire.MsgQuery, []byte("DROP_CONN\x00")); err != nil {
		t.Fatalf("write DROP_CONN: %v", err)
	}
	if err := c1.Flush(); err != nil {
		t.Fatalf("flush DROP_CONN: %v", err)
	}
	var pkt pgwire.Packet
	var err error
	pkt, err = c1.ReadPacket()
	mustClose(t, raw1)
	if err != nil || pkt.Type != pgwire.MsgErrorResponse || extractErrorCode(pkt.Payload) != "08006" {
		t.Fatalf("expected 08006 ErrorResponse after backend drop, got %+v, err=%v", pkt, err)
	}

	// Next client gets a healthy replacement connection.
	raw2, c2, _, _ := dialAndGreet(t, addr, "postgres")
	val, st, code := runQuery(t, c2, "SELECT 1")
	mustClose(t, raw2)
	if code != "" || val != "1" || st != pgwire.TxIdle {
		t.Fatalf("expected recovery query after backend drop, got val=%q st=%q code=%q", val, st, code)
	}

	stop()
	if err := <-srvDone; err != nil {
		t.Fatalf("shutdown error: %v", err)
	}
	if stats := srv.Stats(); stats.ActiveBackends != 0 || stats.ActiveClients != 0 {
		t.Fatalf("expected zero active counts after shutdown, got %+v", stats)
	}
}

func TestListenAndServeAndInvalidAddress(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.ListenAddr = "127.0.0.1:0"
	cfg.PostgresAddr = fp.addr()
	cfg.ShutdownTimeout = 500 * time.Millisecond
	p := newTestPool(t, &cfg)

	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	srv := server.New(&cfg, p, nil)
	go func() {
		errCh <- srv.ListenAndServe(ctx)
	}()

	time.Sleep(30 * time.Millisecond)
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("ListenAndServe unexpected error: %v", err)
	}

	badCfg := config.Default()
	badCfg.ListenAddr = "invalid-without-port"
	if err := server.New(&badCfg, nil, quietLogger()).ListenAndServe(t.Context()); err == nil {
		t.Fatal("expected error for invalid listen address")
	}
	if defSrv := server.New(nil, nil, quietLogger()); defSrv == nil {
		t.Fatal("expected non-nil server with nil cfg")
	}
}

func TestInvalidClientPacket(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	addr, stop, srvDone := startPooledServer(t, &cfg)

	raw, c, _, _ := dialAndGreet(t, addr, "postgres")
	defer mustClose(t, raw)

	// Send packet claiming length < 4 -> server replies FATAL 08P01 and closes.
	if _, err := raw.Write([]byte{'Q', 0, 0, 0, 2}); err != nil {
		t.Fatalf("write bad packet: %v", err)
	}
	pkt, err := c.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgErrorResponse || !strings.Contains(pgwire.ErrorMessage(pkt.Payload), "08P01") {
		t.Fatalf("expected 08P01 ErrorResponse, got %+v, err=%v", pkt, err)
	}

	stop()
	if err = <-srvDone; err != nil {
		t.Fatalf("server shutdown error: %v", err)
	}
}

func TestBorrowErrorWhenBackendDown(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 2
	cfg.DialTimeout = 300 * time.Millisecond
	_, addr, stop, srvDone := startPooledServerWithLogger(t, &cfg, quietLogger())

	rawA, cA, _, _ := dialAndGreet(t, addr, "postgres")
	rawB, cB, _, _ := dialAndGreet(t, addr, "postgres")

	// Client A holds backend #1; stop accepting new connections so scaling to #2 fails.
	if _, st, _ := runQuery(t, cA, "BEGIN"); st != pgwire.TxActive {
		t.Fatalf("cA BEGIN status = %q", st)
	}
	fp.stopAccepting()

	_, st, code := runQuery(t, cB, "SELECT 1")
	if code != "08006" || st != pgwire.TxIdle {
		t.Fatalf("expected 08006 + TxIdle on scale-up dial failure, got code=%q st=%q", code, st)
	}

	if _, st, _ = runQuery(t, cA, "COMMIT"); st != pgwire.TxIdle {
		t.Fatalf("cA COMMIT status = %q", st)
	}
	mustClose(t, rawA)
	mustClose(t, rawB)

	stop()
	if err := <-srvDone; err != nil {
		t.Fatalf("shutdown error: %v", err)
	}
}

func TestStartupErrorsAndBadDatabase(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	addr, stop, srvDone := startPooledServer(t, &cfg)

	dialer := net.Dialer{Timeout: 2 * time.Second}

	// Valid user, wrong database -> FATAL 28000.
	rawDB, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial bad db: %v", err)
	}
	cDB := pgwire.NewConn(rawDB)
	if err = cDB.WriteStartup("postgres", "wrongdb"); err != nil {
		t.Fatalf("write bad db startup: %v", err)
	}
	if err = cDB.Flush(); err != nil {
		t.Fatalf("flush bad db startup: %v", err)
	}
	pkt, err := cDB.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgErrorResponse || extractErrorCode(pkt.Payload) != "28000" {
		t.Fatalf("expected 28000 ErrorResponse, got %+v, err=%v", pkt, err)
	}
	mustClose(t, rawDB)

	// Malformed startup packet closes cleanly.
	rawBad, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial malformed startup: %v", err)
	}
	if _, err = rawBad.Write([]byte{0, 0, 0, 3, 0, 0, 0, 0}); err != nil {
		t.Fatalf("write malformed startup: %v", err)
	}
	var one [1]byte
	if err = rawBad.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if _, err = rawBad.Read(one[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF on malformed startup, got %v", err)
	}
	mustClose(t, rawBad)

	// Immediate EOF before startup closes cleanly.
	rawEOF, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial eof: %v", err)
	}
	mustClose(t, rawEOF)

	stop()
	if err = <-srvDone; err != nil {
		t.Fatalf("shutdown error: %v", err)
	}
}

func TestBackendInvalidReadyStatusDiscards(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 1
	srv, addr, stop, srvDone := startPooledServerWithLogger(t, &cfg, quietLogger())

	raw1, c1, _, _ := dialAndGreet(t, addr, "postgres")
	if err := c1.WritePacket(pgwire.MsgQuery, []byte("BAD_READY\x00")); err != nil {
		t.Fatalf("write BAD_READY: %v", err)
	}
	if err := c1.Flush(); err != nil {
		t.Fatalf("flush BAD_READY: %v", err)
	}
	pkt, err := c1.ReadPacket()
	mustClose(t, raw1)
	if err != nil || pkt.Type != pgwire.MsgErrorResponse || extractErrorCode(pkt.Payload) != "08P01" {
		t.Fatalf("expected FATAL 08P01 ErrorResponse before corrupted ReadyForQuery, got %+v, err=%v", pkt, err)
	}

	// Wait briefly for server to discard backend, then verify next client works.
	deadline := time.Now().Add(time.Second)
	for srv.Stats().ActiveBackends != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	raw2, c2, _, _ := dialAndGreet(t, addr, "postgres")
	val, st, code := runQuery(t, c2, "SELECT 1")
	mustClose(t, raw2)
	if code != "" || val != "1" || st != pgwire.TxIdle {
		t.Fatalf("expected recovery SELECT 1, got val=%q st=%q code=%q", val, st, code)
	}

	stop()
	if err = <-srvDone; err != nil {
		t.Fatalf("shutdown error: %v", err)
	}
}

func TestShutdownTimeoutUnblocksMidQueryBackend(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 1
	cfg.ShutdownTimeout = 100 * time.Millisecond
	srv, addr, stop, srvDone := startPooledServerWithLogger(t, &cfg, quietLogger())

	raw, c, _, _ := dialAndGreet(t, addr, "postgres")
	defer mustClose(t, raw)

	// Start a query that blocks inside backend.ReadPacket().
	if err := c.WritePacket(pgwire.MsgQuery, []byte("SLOW_QUERY\x00")); err != nil {
		t.Fatalf("write SLOW_QUERY: %v", err)
	}
	if err := c.Flush(); err != nil {
		t.Fatalf("flush SLOW_QUERY: %v", err)
	}

	deadline := time.Now().Add(time.Second)
	for srv.Stats().ActiveBackends == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if srv.Stats().ActiveBackends != 1 {
		t.Fatalf("expected 1 active backend before shutdown, got %d", srv.Stats().ActiveBackends)
	}

	start := time.Now()
	stop()
	select {
	case err := <-srvDone:
		if !errors.Is(err, server.ErrShutdownTimeout) {
			t.Fatalf("got err %v, want %v", err, server.ErrShutdownTimeout)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Serve deadlocked waiting for mid-query backend.ReadPacket()")
	}
	if time.Since(start) > time.Second {
		t.Fatalf("shutdown took too long: %s", time.Since(start))
	}
	if stats := srv.Stats(); stats.ActiveBackends != 0 || stats.ActiveClients != 0 {
		t.Fatalf("expected zero active counts after forced shutdown, got %+v", stats)
	}
	waitForGoroutines(t, baseGoroutines+2)
}

func TestCopyResponseFailsFastAndSelfHeals(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 1
	srv, addr, stop, srvDone := startPooledServerWithLogger(t, &cfg, quietLogger())

	raw1, c1, _, _ := dialAndGreet(t, addr, "postgres")
	if err := c1.WritePacket(pgwire.MsgQuery, []byte("COPY_IN\x00")); err != nil {
		t.Fatalf("write COPY_IN: %v", err)
	}
	if err := c1.Flush(); err != nil {
		t.Fatalf("flush COPY_IN: %v", err)
	}
	pkt, err := c1.ReadPacket()
	mustClose(t, raw1)
	if err != nil || pkt.Type != pgwire.MsgErrorResponse || extractErrorCode(pkt.Payload) != "0A000" {
		t.Fatalf("expected 0A000 ErrorResponse on COPY_IN, got %+v, err=%v", pkt, err)
	}

	// Next client gets a healthy replacement backend.
	raw2, c2, _, _ := dialAndGreet(t, addr, "postgres")
	val, st, code := runQuery(t, c2, "SELECT 1")
	mustClose(t, raw2)
	if code != "" || val != "1" || st != pgwire.TxIdle {
		t.Fatalf("expected recovery SELECT 1 after COPY_IN, got val=%q st=%q code=%q", val, st, code)
	}

	stop()
	if err = <-srvDone; err != nil {
		t.Fatalf("shutdown error: %v", err)
	}
	if stats := srv.Stats(); stats.ActiveBackends != 0 || stats.ActiveClients != 0 {
		t.Fatalf("expected zero active counts after shutdown, got %+v", stats)
	}
}

func TestStartupHandshakeTimeoutSlowloris(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.DialTimeout = 100 * time.Millisecond
	_, addr, stop, srvDone := startPooledServerWithLogger(t, &cfg, quietLogger())

	dialer := net.Dialer{Timeout: 2 * time.Second}
	raw, err := dialer.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial slowloris: %v", err)
	}
	defer mustClose(t, raw)

	// Send zero bytes; server must close socket promptly after DialTimeout.
	if err = raw.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	var one [1]byte
	if _, err = raw.Read(one[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF on slowloris startup timeout, got %v", err)
	}

	stop()
	if err = <-srvDone; err != nil {
		t.Fatalf("shutdown error: %v", err)
	}
	waitForGoroutines(t, baseGoroutines+2)
}

func waitForGoroutines(t *testing.T, maxCount int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= maxCount {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("goroutine count did not return to <= %d (got %d)", maxCount, runtime.NumGoroutine())
}

func TestHighConcurrency200ClientsOn10Backends(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 10
	cfg.WaitTimeout = 10 * time.Second
	cfg.ShutdownTimeout = 5 * time.Second
	srv, addr, stop, srvDone := startPooledServerWithLogger(t, &cfg, quietLogger())

	const numClients = 200
	const queriesPerClient = 20
	var wg sync.WaitGroup
	for i := range numClients {
		wg.Go(func() {
			raw, c, _, _ := dialAndGreet(t, addr, "postgres")
			defer mustClose(t, raw)

			for range queriesPerClient {
				val, status, errCode := runQuery(t, c, "SELECT 1")
				if errCode != "" || val != "1" || status != pgwire.TxIdle {
					t.Errorf("client %d unexpected query result: val=%q status=%q errCode=%q", i, val, status, errCode)
					return
				}
			}
			if err := c.WritePacket(pgwire.MsgTerminate, nil); err != nil {
				t.Errorf("client %d write Terminate: %v", i, err)
				return
			}
			if err := c.Flush(); err != nil {
				t.Errorf("client %d flush Terminate: %v", i, err)
			}
		})
	}
	wg.Wait()

	if got := fp.maxConcurrent.Load(); got > 10 {
		t.Fatalf("max concurrent backends = %d, want <= 10", got)
	}
	if got := fp.totalQueries.Load(); got != numClients*queriesPerClient {
		t.Fatalf("total queries = %d, want %d", got, numClients*queriesPerClient)
	}
	if got := fp.terminateCount.Load(); got != 0 {
		t.Fatalf("client Terminate leaked to backend %d times", got)
	}

	stop()
	if err := <-srvDone; err != nil {
		t.Fatalf("shutdown error: %v", err)
	}
	if stats := srv.Stats(); stats.ActiveClients != 0 || stats.ActiveBackends != 0 || stats.TotalQueries != numClients*queriesPerClient {
		t.Fatalf("unexpected final stats: %+v", stats)
	}
}

func closeQuiet(c io.Closer) {
	if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		quietLogger().Debug("bench close failed", slog.Any("error", err))
	}
}

func startBenchFakePostgres(b *testing.B) (addr string, closeFn func()) {
	b.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(b.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("fake postgres listen: %v", err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	conns := make(map[net.Conn]struct{})
	wg.Go(func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			mu.Lock()
			conns[conn] = struct{}{}
			mu.Unlock()
			wg.Go(func() {
				defer func() {
					mu.Lock()
					delete(conns, conn)
					mu.Unlock()
					closeQuiet(conn)
				}()
				c := pgwire.NewConn(conn)
				defer c.Release()
				if _, readErr := c.ReadStartup(); readErr != nil {
					return
				}
				if wErr := c.WriteAuthOK(); wErr != nil {
					return
				}
				if wErr := c.WriteBackendKeyData(1, 2); wErr != nil {
					return
				}
				if wErr := c.WriteReadyForQuery(pgwire.TxIdle); wErr != nil {
					return
				}
				if fErr := c.Flush(); fErr != nil {
					return
				}
				for {
					pkt, readErr := c.ReadPacketReuse()
					if readErr != nil || pkt.Type == pgwire.MsgTerminate {
						return
					}
					if pkt.Type == pgwire.MsgQuery {
						if wErr := writeSingleValue(c, "?column?", "1", "SELECT 1\x00", pgwire.TxIdle); wErr != nil {
							return
						}
						if fErr := c.Flush(); fErr != nil {
							return
						}
					}
				}
			})
		}
	})
	return ln.Addr().String(), func() {
		closeQuiet(ln)
		mu.Lock()
		for c := range conns {
			closeQuiet(c)
		}
		clear(conns)
		mu.Unlock()
		wg.Wait()
	}
}

func startBenchServer(b *testing.B, poolSize int) (addr string, stopFn func()) {
	b.Helper()
	pgAddr, closePG := startBenchFakePostgres(b)
	cfg := config.Default()
	cfg.PostgresAddr = pgAddr
	cfg.PoolSize = poolSize
	cfg.WaitTimeout = 5 * time.Second
	cfg.ShutdownTimeout = 2 * time.Second
	p, err := pool.New(b.Context(), &pool.Options{
		Addr:        cfg.PostgresAddr,
		User:        cfg.PostgresUser,
		Database:    cfg.PostgresDB,
		MaxSize:     cfg.PoolSize,
		DialTimeout: cfg.DialTimeout,
		WaitTimeout: cfg.WaitTimeout,
		Logger:      quietLogger(),
	})
	if err != nil {
		closePG()
		b.Fatalf("pool.New: %v", err)
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(b.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		closeQuiet(p)
		closePG()
		b.Fatalf("listen: %v", err)
	}
	ctx, cancel := context.WithCancel(b.Context())
	done := make(chan error, 1)
	srv := server.New(&cfg, p, quietLogger())
	go func() { done <- srv.Serve(ctx, ln) }()
	return ln.Addr().String(), func() {
		cancel()
		if srvErr := <-done; srvErr != nil {
			b.Errorf("server shutdown: %v", srvErr)
		}
		closePG()
	}
}

func dialBenchClient(b *testing.B, addr string) (raw net.Conn, client *pgwire.Conn) {
	b.Helper()
	dialer := net.Dialer{Timeout: 2 * time.Second}
	var err error
	raw, err = dialer.DialContext(b.Context(), "tcp", addr)
	if err != nil {
		b.Fatalf("dial %s: %v", addr, err)
	}
	client = pgwire.NewConn(raw)
	if err = client.WriteStartup("postgres", "postgres"); err != nil {
		b.Fatalf("WriteStartup: %v", err)
	}
	if err = client.Flush(); err != nil {
		b.Fatalf("Flush: %v", err)
	}
	for {
		pkt, readErr := client.ReadPacketReuse()
		if readErr != nil {
			b.Fatalf("read greeting: %v", readErr)
		}
		if pkt.Type == pgwire.MsgReadyForQuery {
			return raw, client
		}
	}
}

func benchQuery(b *testing.B, c *pgwire.Conn, query []byte) {
	if err := c.WritePacket(pgwire.MsgQuery, query); err != nil {
		b.Fatal(err)
	}
	if err := c.Flush(); err != nil {
		b.Fatal(err)
	}
	for {
		pkt, err := c.ReadPacketReuse()
		if err != nil {
			b.Fatal(err)
		}
		if pkt.Type == pgwire.MsgReadyForQuery {
			return
		}
	}
}

func BenchmarkServerSimpleQuery(b *testing.B) {
	addr, stop := startBenchServer(b, 5)
	defer stop()
	raw, c := dialBenchClient(b, addr)
	defer func() {
		closeQuiet(raw)
		c.Release()
	}()
	query := []byte("SELECT 1\x00")
	b.ReportAllocs()
	for b.Loop() {
		benchQuery(b, c, query)
	}
}

func BenchmarkServerParallelQueries(b *testing.B) {
	addr, stop := startBenchServer(b, 8)
	defer stop()
	query := []byte("SELECT 1\x00")
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		raw, c := dialBenchClient(b, addr)
		defer func() {
			closeQuiet(raw)
			c.Release()
		}()
		for pb.Next() {
			benchQuery(b, c, query)
		}
	})
}

type memAddr struct{}

func (memAddr) Network() string { return "mem" }
func (memAddr) String() string  { return "mem:6432" }

type memListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newMemListener() *memListener {
	return &memListener{
		conns:  make(chan net.Conn, 1024),
		closed: make(chan struct{}),
	}
}

func (l *memListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *memListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (*memListener) Addr() net.Addr { return memAddr{} }

func (l *memListener) dial() (net.Conn, error) {
	cs, ss := net.Pipe()
	select {
	case l.conns <- ss:
		return cs, nil
	case <-l.closed:
		closeQuiet(cs)
		closeQuiet(ss)
		return nil, net.ErrClosed
	}
}

func newPipeBackendDialer() (dial func(context.Context, string) (net.Conn, error), stats func() (maxConc, queries, terminates int64), closeAll func()) {
	var active, maxConc, totalQueries, terminateCount atomic.Int64
	var mu sync.Mutex
	var conns []net.Conn
	var wg sync.WaitGroup

	// Pre-encoded SELECT 1 reply for low-overhead backend emulation.
	var reply bytes.Buffer
	rowDesc := []byte{0, 1, '?', 'c', 0}
	dataRow := []byte{0, 1, 0, 0, 0, 1, '1'}
	complete := []byte("SELECT 1\x00")
	ready := []byte{pgwire.TxIdle}
	for _, p := range []struct {
		t byte
		b []byte
	}{
		{pgwire.MsgRowDescription, rowDesc},
		{pgwire.MsgDataRow, dataRow},
		{pgwire.MsgCommandComplete, complete},
		{pgwire.MsgReadyForQuery, ready},
	} {
		var hdr [5]byte
		hdr[0] = p.t
		n := len(p.b)
		if n < 0 || n > pgwire.MaxPacketSize-4 {
			panic("test reply packet too large")
		}
		binary.BigEndian.PutUint32(hdr[1:5], uint32(4+n))
		reply.Write(hdr[:])
		reply.Write(p.b)
	}
	replyBytes := reply.Bytes()

	dial = func(_ context.Context, _ string) (net.Conn, error) {
		cs, ss := net.Pipe()
		cur := active.Add(1)
		for {
			prev := maxConc.Load()
			if cur <= prev || maxConc.CompareAndSwap(prev, cur) {
				break
			}
		}
		mu.Lock()
		conns = append(conns, ss)
		mu.Unlock()
		wg.Go(func() {
			defer func() {
				active.Add(-1)
				closeQuiet(ss)
			}()
			c := pgwire.NewConn(ss)
			defer c.Release()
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
			for {
				pkt, err := c.ReadPacketReuse()
				if err != nil {
					return
				}
				if pkt.Type == pgwire.MsgTerminate {
					terminateCount.Add(1)
					return
				}
				if pkt.Type == pgwire.MsgQuery {
					totalQueries.Add(1)
					if err = c.WriteRaw(replyBytes); err != nil {
						return
					}
					if err = c.Flush(); err != nil {
						return
					}
				}
			}
		})
		return cs, nil
	}
	stats = func() (int64, int64, int64) {
		return maxConc.Load(), totalQueries.Load(), terminateCount.Load()
	}
	closeAll = func() {
		mu.Lock()
		list := append([]net.Conn(nil), conns...)
		conns = nil
		mu.Unlock()
		for _, c := range list {
			closeQuiet(c)
		}
		wg.Wait()
	}
	return dial, stats, closeAll
}

func readUntilReadyRaw(raw net.Conn, buf []byte) error {
	// Parse framed PostgreSQL messages until ReadyForQuery ('Z') using a tiny stack buffer.
	var hdr [5]byte
	for {
		if _, err := io.ReadFull(raw, hdr[:]); err != nil {
			return err
		}
		length := binary.BigEndian.Uint32(hdr[1:5])
		if length < 4 || length > pgwire.MaxPacketSize {
			return pgwire.ErrProtocol
		}
		rem := int(length - 4)
		for rem > 0 {
			n := min(rem, len(buf))
			if _, err := io.ReadFull(raw, buf[:n]); err != nil {
				return err
			}
			rem -= n
		}
		if hdr[0] == pgwire.MsgReadyForQuery {
			return nil
		}
		if hdr[0] == pgwire.MsgErrorResponse {
			return errors.New("unexpected ErrorResponse")
		}
	}
}

func TestFiftyFiveThousandConcurrentClients(t *testing.T) {
	t.Parallel()
	dial, getStats, closeBackends := newPipeBackendDialer()
	defer closeBackends()

	const numClients = 55000
	const queriesPerClient = 2
	const poolSize = 32

	cfg := config.Default()
	cfg.PoolSize = poolSize
	cfg.DialTimeout = 10 * time.Second
	cfg.WaitTimeout = 30 * time.Second
	cfg.ShutdownTimeout = 15 * time.Second

	p, err := pool.New(t.Context(), &pool.Options{
		Addr:        "mem:5432",
		User:        cfg.PostgresUser,
		Database:    cfg.PostgresDB,
		MaxSize:     cfg.PoolSize,
		DialTimeout: cfg.DialTimeout,
		WaitTimeout: cfg.WaitTimeout,
		Dial:        dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		t.Fatalf("pool.New: %v", err)
	}

	ln := newMemListener()
	ctx, cancel := context.WithCancel(t.Context())
	srvDone := make(chan error, 1)
	srv := server.New(&cfg, p, quietLogger())
	go func() { srvDone <- srv.Serve(ctx, ln) }()

	// Pre-encode shared wire frames so test clients avoid per-client buffer overhead.
	startupBody := []byte("user\x00postgres\x00database\x00postgres\x00\x00")
	startupFrame := make([]byte, 8+len(startupBody))
	startupLen := len(startupFrame)
	if startupLen < 0 || startupLen > pgwire.MaxPacketSize {
		panic("startup frame too large")
	}
	binary.BigEndian.PutUint32(startupFrame[0:4], uint32(startupLen))
	binary.BigEndian.PutUint32(startupFrame[4:8], pgwire.ProtocolVersion3)
	copy(startupFrame[8:], startupBody)

	querySQL := []byte("SELECT 1\x00")
	queryFrame := make([]byte, 5+len(querySQL))
	queryFrame[0] = pgwire.MsgQuery
	queryLen := len(querySQL)
	if queryLen < 0 || queryLen > pgwire.MaxPacketSize-4 {
		panic("query frame too large")
	}
	binary.BigEndian.PutUint32(queryFrame[1:5], uint32(4+queryLen))
	copy(queryFrame[5:], querySQL)

	termFrame := []byte{pgwire.MsgTerminate, 0, 0, 0, 4}

	var greetedWG sync.WaitGroup
	greetedWG.Add(numClients)
	startQueries := make(chan struct{})
	var clientWG sync.WaitGroup

	for i := range numClients {
		clientWG.Go(func() {
			raw, dialErr := ln.dial()
			if dialErr != nil {
				greetedWG.Done()
				t.Errorf("client %d dial: %v", i, dialErr)
				return
			}
			defer closeQuiet(raw)
			var scratch [64]byte
			if _, wErr := raw.Write(startupFrame); wErr != nil {
				greetedWG.Done()
				t.Errorf("client %d startup: %v", i, wErr)
				return
			}
			if rErr := readUntilReadyRaw(raw, scratch[:]); rErr != nil {
				greetedWG.Done()
				t.Errorf("client %d greeting: %v", i, rErr)
				return
			}
			greetedWG.Done()
			<-startQueries

			for range queriesPerClient {
				if _, wErr := raw.Write(queryFrame); wErr != nil {
					t.Errorf("client %d write query: %v", i, wErr)
					return
				}
				if rErr := readUntilReadyRaw(raw, scratch[:]); rErr != nil {
					t.Errorf("client %d read reply: %v", i, rErr)
					return
				}
			}
			if _, wErr := raw.Write(termFrame); wErr != nil {
				t.Errorf("client %d write X: %v", i, wErr)
			}
		})
	}

	// Wait until all 55,000 clients are connected and greeted simultaneously.
	greetedWG.Wait()
	if active := srv.Stats().ActiveClients; active != numClients {
		close(startQueries)
		cancel()
		t.Fatalf("expected %d simultaneous active clients, got %d", numClients, active)
	}
	close(startQueries)
	clientWG.Wait()

	maxConc, totalQueries, terminateCount := getStats()
	if maxConc > poolSize {
		t.Fatalf("max concurrent backends = %d, want <= %d", maxConc, poolSize)
	}
	if totalQueries != numClients*queriesPerClient {
		t.Fatalf("total queries = %d, want %d", totalQueries, numClients*queriesPerClient)
	}
	if terminateCount != 0 {
		t.Fatalf("client Terminate leaked %d times", terminateCount)
	}

	cancel()
	if err = <-srvDone; err != nil {
		t.Fatalf("server shutdown error: %v", err)
	}
	if st := srv.Stats(); st.ActiveClients != 0 || st.ActiveBackends != 0 || st.TotalQueries != numClients*queriesPerClient {
		t.Fatalf("unexpected final stats: %+v", st)
	}
}

type nilAddrConn struct {
	net.Conn
}

func (nilAddrConn) RemoteAddr() net.Addr { return nil }

func TestRemoteAddrNilSafeAndInfoLogsAllTxStatuses(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 2
	p := newTestPool(t, &cfg)

	ln := newMemListener()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- server.New(&cfg, p, logger).Serve(ctx, ln) }()

	cs, ss := net.Pipe()
	ln.conns <- nilAddrConn{Conn: ss}
	defer closeQuiet(cs)
	c := pgwire.NewConn(cs)
	defer c.Release()
	if err := c.WriteStartup("postgres", "postgres"); err != nil {
		t.Fatalf("startup: %v", err)
	}
	if err := c.Flush(); err != nil {
		t.Fatalf("flush startup: %v", err)
	}
	for {
		pkt, err := c.ReadPacketReuse()
		if err != nil {
			t.Fatalf("greeting: %v", err)
		}
		if pkt.Type == pgwire.MsgReadyForQuery {
			break
		}
	}
	if _, st, _ := runQuery(t, c, "BEGIN"); st != pgwire.TxActive {
		t.Fatalf("expected T, got %q", st)
	}
	if _, st, _ := runQuery(t, c, "FAIL"); st != pgwire.TxFailed {
		t.Fatalf("expected E, got %q", st)
	}
	if _, st, _ := runQuery(t, c, "ROLLBACK"); st != pgwire.TxIdle {
		t.Fatalf("expected I, got %q", st)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	logs := logBuf.String()
	for _, want := range []string{"client_addr=unknown", "tx_status=T", "tx_status=E", "tx_status=I"} {
		if !strings.Contains(logs, want) {
			t.Errorf("expected log to contain %s, got:\n%s", want, logs)
		}
	}
}

func TestGreetingWriteStallAndBorrowCancelOnShutdown(t *testing.T) {
	t.Parallel()
	fp := startFakePostgres(t)
	defer fp.close()

	cfg := config.Default()
	cfg.PostgresAddr = fp.addr()
	cfg.PoolSize = 1
	cfg.DialTimeout = 80 * time.Millisecond
	cfg.WaitTimeout = 5 * time.Second
	cfg.ShutdownTimeout = 80 * time.Millisecond
	p := newTestPool(t, &cfg)

	ln := newMemListener()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- server.New(&cfg, p, quietLogger()).Serve(ctx, ln) }()

	// Write-stall Slowloris: send valid StartupMessage and never read greeting.
	stallRaw, err := ln.dial()
	if err != nil {
		t.Fatalf("dial stall: %v", err)
	}
	defer closeQuiet(stallRaw)
	stallClient := pgwire.NewConn(stallRaw)
	defer stallClient.Release()
	if err = stallClient.WriteStartup("postgres", "postgres"); err != nil {
		t.Fatalf("write stall startup: %v", err)
	}
	if err = stallClient.Flush(); err != nil {
		t.Fatalf("flush stall startup: %v", err)
	}

	// Hold the only backend in a transaction, then block client B inside borrowForClient.
	rawA, err := ln.dial()
	if err != nil {
		t.Fatalf("dial A: %v", err)
	}
	defer closeQuiet(rawA)
	cA := pgwire.NewConn(rawA)
	defer cA.Release()
	if err = cA.WriteStartup("postgres", "postgres"); err != nil {
		t.Fatalf("A startup: %v", err)
	}
	if err = cA.Flush(); err != nil {
		t.Fatalf("A flush: %v", err)
	}
	for {
		pkt, rErr := cA.ReadPacketReuse()
		if rErr != nil {
			t.Fatalf("A greeting: %v", rErr)
		}
		if pkt.Type == pgwire.MsgReadyForQuery {
			break
		}
	}
	if _, st, _ := runQuery(t, cA, "BEGIN"); st != pgwire.TxActive {
		t.Fatalf("A BEGIN status=%q", st)
	}

	rawB, err := ln.dial()
	if err != nil {
		t.Fatalf("dial B: %v", err)
	}
	defer closeQuiet(rawB)
	cB := pgwire.NewConn(rawB)
	defer cB.Release()
	if err = cB.WriteStartup("postgres", "postgres"); err != nil {
		t.Fatalf("B startup: %v", err)
	}
	if err = cB.Flush(); err != nil {
		t.Fatalf("B flush: %v", err)
	}
	for {
		pkt, rErr := cB.ReadPacketReuse()
		if rErr != nil {
			t.Fatalf("B greeting: %v", rErr)
		}
		if pkt.Type == pgwire.MsgReadyForQuery {
			break
		}
	}
	if err = cB.WritePacket(pgwire.MsgQuery, []byte("SELECT 1\x00")); err != nil {
		t.Fatalf("B write query: %v", err)
	}
	if err = cB.Flush(); err != nil {
		t.Fatalf("B flush query: %v", err)
	}
	// Let greeting write-stall expire and B enter borrowForClient.
	time.Sleep(120 * time.Millisecond)

	cancel()
	if err = <-done; !errors.Is(err, server.ErrShutdownTimeout) {
		t.Fatalf("expected ErrShutdownTimeout, got %v", err)
	}
}

func TestNilPoolReturnsFatalError(t *testing.T) {
	t.Parallel()
	cfg := config.Default()
	ln := newMemListener()
	ctx, cancel := context.WithCancel(t.Context())
	srvDone := make(chan error, 1)
	go func() { srvDone <- server.New(&cfg, nil, quietLogger()).Serve(ctx, ln) }()

	raw, err := ln.dial()
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer closeQuiet(raw)
	c := pgwire.NewConn(raw)
	defer c.Release()
	if err = c.WriteStartup("postgres", "postgres"); err != nil {
		t.Fatalf("WriteStartup: %v", err)
	}
	if err = c.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	for {
		pkt, rErr := c.ReadPacketReuse()
		if rErr != nil {
			t.Fatalf("greeting: %v", rErr)
		}
		if pkt.Type == pgwire.MsgReadyForQuery {
			break
		}
	}
	if err = c.WritePacket(pgwire.MsgQuery, []byte("SELECT 1\x00")); err != nil {
		t.Fatalf("write query: %v", err)
	}
	if err = c.Flush(); err != nil {
		t.Fatalf("flush query: %v", err)
	}
	pkt, err := c.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgErrorResponse || extractErrorCode(pkt.Payload) != "57P01" {
		t.Fatalf("expected FATAL 57P01 for nil pool, got %+v, err=%v", pkt, err)
	}
	cancel()
	if err = <-srvDone; err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func BenchmarkServerPipeParallelQueries(b *testing.B) {
	dial, _, closeBackends := newPipeBackendDialer()
	defer closeBackends()

	cfg := config.Default()
	cfg.PoolSize = 8
	cfg.WaitTimeout = 5 * time.Second
	cfg.ShutdownTimeout = 2 * time.Second
	p, err := pool.New(b.Context(), &pool.Options{
		Addr:        "mem:5432",
		User:        cfg.PostgresUser,
		Database:    cfg.PostgresDB,
		MaxSize:     cfg.PoolSize,
		DialTimeout: cfg.DialTimeout,
		WaitTimeout: cfg.WaitTimeout,
		Dial:        dial,
		Logger:      quietLogger(),
	})
	if err != nil {
		b.Fatal(err)
	}
	ln := newMemListener()
	ctx, cancel := context.WithCancel(b.Context())
	done := make(chan error, 1)
	go func() { done <- server.New(&cfg, p, quietLogger()).Serve(ctx, ln) }()
	defer func() {
		cancel()
		if srvErr := <-done; srvErr != nil {
			b.Errorf("shutdown: %v", srvErr)
		}
	}()

	query := []byte("SELECT 1\x00")
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		raw, dialErr := ln.dial()
		if dialErr != nil {
			b.Error(dialErr)
			return
		}
		c := pgwire.NewConn(raw)
		defer func() {
			closeQuiet(raw)
			c.Release()
		}()
		if wErr := c.WriteStartup("postgres", "postgres"); wErr != nil {
			b.Error(wErr)
			return
		}
		if fErr := c.Flush(); fErr != nil {
			b.Error(fErr)
			return
		}
		for {
			pkt, rErr := c.ReadPacketReuse()
			if rErr != nil {
				b.Error(rErr)
				return
			}
			if pkt.Type == pgwire.MsgReadyForQuery {
				break
			}
		}
		for pb.Next() {
			benchQuery(b, c, query)
		}
	})
}
