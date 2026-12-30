package server_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"pgshare/internal/pgwire"
)

type fakePostgres struct {
	t                  *testing.T
	ln                 net.Listener
	user               string
	database           string
	totalAccepted      atomic.Int64
	currentActive      atomic.Int64
	maxConcurrent      atomic.Int64
	totalQueries       atomic.Int64
	terminateCount     atomic.Int64
	uncleanDisconnects atomic.Int64
	mu                 sync.Mutex
	conns              map[net.Conn]struct{}
	wg                 sync.WaitGroup
}

func startFakePostgres(t *testing.T) *fakePostgres {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fake postgres listen: %v", err)
	}

	fp := &fakePostgres{
		t:        t,
		ln:       ln,
		user:     "postgres",
		database: "postgres",
		conns:    make(map[net.Conn]struct{}),
	}
	fp.wg.Go(fp.acceptLoop)
	return fp
}

func (fp *fakePostgres) addr() string {
	return fp.ln.Addr().String()
}

func (fp *fakePostgres) stopAccepting() {
	if err := fp.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		fp.t.Errorf("fake postgres listener close: %v", err)
	}
}

func (fp *fakePostgres) close() {
	if err := fp.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		fp.t.Errorf("fake postgres listener close: %v", err)
	}
	fp.mu.Lock()
	toClose := make([]net.Conn, 0, len(fp.conns))
	for c := range fp.conns {
		toClose = append(toClose, c)
	}
	clear(fp.conns)
	fp.mu.Unlock()

	for _, c := range toClose {
		if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			fp.t.Errorf("fake postgres conn close: %v", err)
		}
	}
	fp.wg.Wait()
}

func (fp *fakePostgres) acceptLoop() {
	for {
		conn, err := fp.ln.Accept()
		if err != nil {
			return
		}

		fp.mu.Lock()
		fp.conns[conn] = struct{}{}
		fp.mu.Unlock()

		backendID := fp.totalAccepted.Add(1)
		cur := fp.currentActive.Add(1)
		for {
			prev := fp.maxConcurrent.Load()
			if cur <= prev || fp.maxConcurrent.CompareAndSwap(prev, cur) {
				break
			}
		}

		fp.wg.Go(func() {
			defer func() {
				fp.currentActive.Add(-1)
				fp.mu.Lock()
				delete(fp.conns, conn)
				fp.mu.Unlock()
				if closeErr := conn.Close(); closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
					fp.t.Errorf("fake postgres conn close: %v", closeErr)
				}
			}()
			fp.serveConn(conn, backendID)
		})
	}
}

func (fp *fakePostgres) serveConn(raw net.Conn, backendID int64) {
	c := pgwire.NewConn(raw)
	startup, err := c.ReadStartup()
	if err != nil {
		return
	}
	if startup.Kind != pgwire.StartupMessage {
		return
	}

	db := startup.Params["database"]
	if db == "" {
		db = startup.Params["user"]
	}
	if startup.Params["user"] != fp.user || db != fp.database {
		if writeErr := c.WriteError("FATAL", "28P01", "authentication failed"); writeErr != nil {
			return
		}
		if flushErr := c.Flush(); flushErr != nil {
			return
		}
		return
	}

	if err = fp.sendGreeting(c, backendID); err != nil {
		return
	}

	txStatus := pgwire.TxIdle
	for {
		pkt, readErr := c.ReadPacket()
		if readErr != nil {
			if txStatus != pgwire.TxIdle {
				fp.uncleanDisconnects.Add(1)
			}
			return
		}

		switch pkt.Type {
		case pgwire.MsgTerminate:
			fp.terminateCount.Add(1)
			return

		case pgwire.MsgQuery:
			fp.totalQueries.Add(1)
			sqlText := strings.ToUpper(strings.TrimSpace(pgwire.QuerySQL(pkt.Payload)))
			nextStatus, writeErr := fp.handleQuery(c, backendID, sqlText, txStatus)
			if writeErr != nil {
				return
			}
			txStatus = nextStatus

		default:
			if writeErr := c.WriteErrorAndReady("ERROR", "0A000", "unsupported in fake postgres", txStatus); writeErr != nil {
				return
			}
			if flushErr := c.Flush(); flushErr != nil {
				return
			}
		}
	}
}

func (*fakePostgres) sendGreeting(c *pgwire.Conn, backendID int64) error {
	if err := c.WriteAuthOK(); err != nil {
		return err
	}
	params := [][2]string{
		{"server_version", "16.4"},
		{"server_encoding", "UTF8"},
		{"client_encoding", "UTF8"},
		{"TimeZone", "UTC"},
	}
	for _, kv := range params {
		var buf bytes.Buffer
		buf.WriteString(kv[0])
		buf.WriteByte(0)
		buf.WriteString(kv[1])
		buf.WriteByte(0)
		if err := c.WritePacket(pgwire.MsgParameterStatus, buf.Bytes()); err != nil {
			return err
		}
	}
	if backendID < 0 || backendID > math.MaxUint32 {
		return errors.New("backendID overflows uint32")
	}
	if err := c.WriteBackendKeyData(uint32(backendID), 99999); err != nil {
		return err
	}
	if err := c.WriteReadyForQuery(pgwire.TxIdle); err != nil {
		return err
	}
	return c.Flush()
}

func (*fakePostgres) handleQuery(c *pgwire.Conn, backendID int64, sqlText string, txStatus byte) (byte, error) {
	switch sqlText {
	case "BEGIN":
		if err := c.WritePacket(pgwire.MsgCommandComplete, []byte("BEGIN\x00")); err != nil {
			return txStatus, err
		}
		if err := c.WriteReadyForQuery(pgwire.TxActive); err != nil {
			return txStatus, err
		}
		return pgwire.TxActive, c.Flush()

	case "COMMIT":
		if err := c.WritePacket(pgwire.MsgCommandComplete, []byte("COMMIT\x00")); err != nil {
			return txStatus, err
		}
		if err := c.WriteReadyForQuery(pgwire.TxIdle); err != nil {
			return txStatus, err
		}
		return pgwire.TxIdle, c.Flush()

	case "ROLLBACK":
		if err := c.WritePacket(pgwire.MsgCommandComplete, []byte("ROLLBACK\x00")); err != nil {
			return txStatus, err
		}
		if err := c.WriteReadyForQuery(pgwire.TxIdle); err != nil {
			return txStatus, err
		}
		return pgwire.TxIdle, c.Flush()

	case "FAIL":
		next := pgwire.TxIdle
		if txStatus == pgwire.TxActive || txStatus == pgwire.TxFailed {
			next = pgwire.TxFailed
		}
		if err := c.WriteErrorAndReady("ERROR", "42601", "forced failure", next); err != nil {
			return txStatus, err
		}
		return next, c.Flush()

	case "DROP_CONN":
		return txStatus, errors.New("simulated backend drop")

	case "BAD_READY":
		if err := c.WritePacket(pgwire.MsgReadyForQuery, []byte{'?'}); err != nil {
			return txStatus, err
		}
		return txStatus, c.Flush()

	case "COPY_IN":
		if err := c.WritePacket(pgwire.MsgCopyInResponse, []byte{0, 0, 0}); err != nil {
			return txStatus, err
		}
		return txStatus, c.Flush()

	case "SLOW_QUERY":
		// Block until socket closes to simulate a stalled in-flight query.
		for {
			if _, err := c.ReadPacket(); err != nil {
				return txStatus, err
			}
		}

	case "SELECT PG_BACKEND_PID()":
		val := strconv.FormatInt(backendID, 10)
		if err := writeSingleValue(c, "pg_backend_pid", val, "SELECT 1\x00", txStatus); err != nil {
			return txStatus, err
		}
		return txStatus, c.Flush()

	default:
		if err := writeSingleValue(c, "?column?", "1", "SELECT 1\x00", txStatus); err != nil {
			return txStatus, err
		}
		return txStatus, c.Flush()
	}
}

func writeSingleValue(c *pgwire.Conn, col, value, tag string, txStatus byte) error {
	var desc bytes.Buffer
	desc.Write([]byte{0, 1})
	desc.WriteString(col)
	desc.WriteByte(0)
	if err := c.WritePacket(pgwire.MsgRowDescription, desc.Bytes()); err != nil {
		return err
	}

	var row bytes.Buffer
	row.Write([]byte{0, 1})
	var lenBuf [4]byte
	valLen := len(value)
	if valLen < 0 || valLen > math.MaxUint32 {
		return errors.New("value length overflows uint32")
	}
	binary.BigEndian.PutUint32(lenBuf[:], uint32(valLen))
	row.Write(lenBuf[:])
	row.WriteString(value)
	if err := c.WritePacket(pgwire.MsgDataRow, row.Bytes()); err != nil {
		return err
	}

	if err := c.WritePacket(pgwire.MsgCommandComplete, []byte(tag)); err != nil {
		return err
	}
	return c.WriteReadyForQuery(txStatus)
}
