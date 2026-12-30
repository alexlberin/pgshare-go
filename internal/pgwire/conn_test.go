package pgwire_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"pgshare/internal/pgwire"
)

type memConn struct {
	r      *bytes.Reader
	w      bytes.Buffer
	closed bool
}

func newMemConn(data []byte) *memConn {
	return &memConn{r: bytes.NewReader(data)}
}

func (m *memConn) Read(p []byte) (int, error)       { return m.r.Read(p) }
func (m *memConn) Write(p []byte) (int, error)      { return m.w.Write(p) }
func (m *memConn) Close() error                     { m.closed = true; return nil }
func (m *memConn) LocalAddr() net.Addr              { return dummyAddr{} }
func (m *memConn) RemoteAddr() net.Addr             { return dummyAddr{} }
func (m *memConn) SetDeadline(time.Time) error      { return nil }
func (m *memConn) SetReadDeadline(time.Time) error  { return nil }
func (m *memConn) SetWriteDeadline(time.Time) error { return nil }

type dummyAddr struct{}

func (dummyAddr) Network() string { return "mem" }
func (dummyAddr) String() string  { return "mem" }

func checkedUint32(n int) uint32 {
	if n < 0 || n > math.MaxUint32 {
		panic("test slice length overflows uint32")
	}
	return uint32(n)
}

func encodeStartup(code uint32, body []byte) []byte {
	out := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(out[0:4], checkedUint32(len(out)))
	binary.BigEndian.PutUint32(out[4:8], code)
	copy(out[8:], body)
	return out
}

func encodePacket(msgType byte, payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	out[0] = msgType
	binary.BigEndian.PutUint32(out[1:5], checkedUint32(4+len(payload)))
	copy(out[5:], payload)
	return out
}

func TestReadStartup(t *testing.T) {
	t.Parallel()
	cancelBody := make([]byte, 8)
	binary.BigEndian.PutUint32(cancelBody[0:4], 1234)
	binary.BigEndian.PutUint32(cancelBody[4:8], 56789)

	tests := []struct {
		name     string
		raw      []byte
		wantKind pgwire.StartupKind
		wantErr  error
		wantUser string
		wantDB   string
		wantPID  uint32
		wantKey  uint32
	}{
		{
			name:     "valid SSLRequest",
			raw:      encodeStartup(pgwire.SSLRequestCode, nil),
			wantKind: pgwire.StartupSSLRequest,
		},
		{
			name:     "valid CancelRequest",
			raw:      encodeStartup(pgwire.CancelRequestCode, cancelBody),
			wantKind: pgwire.StartupCancelRequest,
			wantPID:  1234,
			wantKey:  56789,
		},
		{
			name:     "valid StartupMessage",
			raw:      encodeStartup(pgwire.ProtocolVersion3, []byte("user\x00postgres\x00database\x00app\x00\x00")),
			wantKind: pgwire.StartupMessage,
			wantUser: "postgres",
			wantDB:   "app",
		},
		{
			name:     "valid StartupMessage empty params",
			raw:      encodeStartup(pgwire.ProtocolVersion3, []byte{0}),
			wantKind: pgwire.StartupMessage,
		},
		{
			name:    "clean EOF",
			raw:     nil,
			wantErr: io.EOF,
		},
		{
			name:    "truncated length",
			raw:     []byte{0, 0, 8},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "length too small",
			raw:     []byte{0, 0, 0, 7, 0, 0, 0, 0},
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "length exceeds 16 MiB",
			raw:     []byte{0x01, 0x00, 0x00, 0x01, 0x00, 0x03, 0x00, 0x00},
			wantErr: pgwire.ErrPacketTooLarge,
		},
		{
			name:    "SSLRequest wrong length",
			raw:     encodeStartup(pgwire.SSLRequestCode, []byte{1}),
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "CancelRequest wrong length",
			raw:     encodeStartup(pgwire.CancelRequestCode, []byte{1, 2, 3, 4}),
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "CancelRequest truncated body",
			raw:     []byte{0, 0, 0, 16, 0x04, 0xd2, 0x16, 0x2e, 1, 2},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "unsupported code",
			raw:     encodeStartup(999999, nil),
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "StartupMessage missing terminating NUL",
			raw:     encodeStartup(pgwire.ProtocolVersion3, []byte("user\x00postgres\x00")),
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "StartupMessage empty body",
			raw:     encodeStartup(pgwire.ProtocolVersion3, nil),
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "StartupMessage unterminated key",
			raw:     encodeStartup(pgwire.ProtocolVersion3, []byte("user")),
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "StartupMessage empty key",
			raw:     encodeStartup(pgwire.ProtocolVersion3, []byte("\x00value\x00\x00")),
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "StartupMessage missing value",
			raw:     encodeStartup(pgwire.ProtocolVersion3, []byte("user\x00")),
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "StartupMessage unterminated value",
			raw:     encodeStartup(pgwire.ProtocolVersion3, []byte("user\x00postgres")),
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "StartupMessage trailing bytes after NUL",
			raw:     encodeStartup(pgwire.ProtocolVersion3, []byte("user\x00pg\x00\x00extra")),
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "StartupMessage truncated large claim",
			raw:     []byte{0x00, 0x20, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 'u', 's'},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name: "StartupMessage exceeds max params",
			raw: func() []byte {
				var b bytes.Buffer
				for i := range 257 {
					b.WriteByte('k')
					b.WriteString(strconv.Itoa(i))
					b.WriteString("\x00v\x00")
				}
				b.WriteByte(0)
				return encodeStartup(pgwire.ProtocolVersion3, b.Bytes())
			}(),
			wantErr: pgwire.ErrProtocol,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := pgwire.NewConn(newMemConn(tc.raw))
			pkt, err := c.ReadStartup()
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got err %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if pkt.Kind != tc.wantKind {
				t.Fatalf("got kind %d, want %d", pkt.Kind, tc.wantKind)
			}
			if !bytes.Equal(pkt.Raw, tc.raw) {
				t.Fatalf("raw mismatch: got %x, want %x", pkt.Raw, tc.raw)
			}
			if tc.wantKind == pgwire.StartupMessage {
				if pkt.Params["user"] != tc.wantUser || pkt.Params["database"] != tc.wantDB {
					t.Fatalf("unexpected params: %v", pkt.Params)
				}
			}
			if tc.wantKind == pgwire.StartupCancelRequest {
				if pkt.ProcessID != tc.wantPID || pkt.SecretKey != tc.wantKey {
					t.Fatalf("got cancel (%d, %d), want (%d, %d)", pkt.ProcessID, pkt.SecretKey, tc.wantPID, tc.wantKey)
				}
			}
		})
	}
}

func TestReadPacket(t *testing.T) {
	t.Parallel()
	largePayload := bytes.Repeat([]byte("A"), 150*1024)

	tests := []struct {
		name        string
		raw         []byte
		wantType    byte
		wantPayload []byte
		wantErr     error
	}{
		{
			name:        "simple query",
			raw:         encodePacket(pgwire.MsgQuery, []byte("SELECT 1\x00")),
			wantType:    pgwire.MsgQuery,
			wantPayload: []byte("SELECT 1\x00"),
		},
		{
			name:        "terminate empty payload",
			raw:         encodePacket(pgwire.MsgTerminate, nil),
			wantType:    pgwire.MsgTerminate,
			wantPayload: nil,
		},
		{
			name:        "large chunked payload over 64 KiB",
			raw:         encodePacket(pgwire.MsgDataRow, largePayload),
			wantType:    pgwire.MsgDataRow,
			wantPayload: largePayload,
		},
		{
			name:    "clean EOF",
			raw:     nil,
			wantErr: io.EOF,
		},
		{
			name:    "partial header EOF",
			raw:     []byte{'Q', 0, 0},
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "length smaller than 4",
			raw:     []byte{'Q', 0, 0, 0, 3},
			wantErr: pgwire.ErrProtocol,
		},
		{
			name:    "length exceeds 16 MiB",
			raw:     []byte{'Q', 0x01, 0x00, 0x00, 0x01},
			wantErr: pgwire.ErrPacketTooLarge,
		},
		{
			name:    "truncated 10 MiB claim",
			raw:     []byte{'Q', 0x00, 0xa0, 0x00, 0x00, 'S'},
			wantErr: io.ErrUnexpectedEOF,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := pgwire.NewConn(newMemConn(tc.raw))
			pkt, err := c.ReadPacket()
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got err %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if pkt.Type != tc.wantType || !bytes.Equal(pkt.Payload, tc.wantPayload) {
				t.Fatalf("got (%q, len=%d), want (%q, len=%d)", pkt.Type, len(pkt.Payload), tc.wantType, len(tc.wantPayload))
			}
		})
	}
}

func TestWriteHelpersAndRoundTrip(t *testing.T) {
	t.Parallel()
	mc := newMemConn(nil)
	c := pgwire.NewConn(mc)

	if err := c.WriteSSLReject(); err != nil {
		t.Fatalf("WriteSSLReject: %v", err)
	}
	if err := c.WriteAuthOK(); err != nil {
		t.Fatalf("WriteAuthOK: %v", err)
	}
	if err := c.WriteBackendKeyData(42, 9999); err != nil {
		t.Fatalf("WriteBackendKeyData: %v", err)
	}
	if err := c.WriteErrorAndReady("ERROR", "53300", "pool exhausted", pgwire.TxIdle); err != nil {
		t.Fatalf("WriteErrorAndReady: %v", err)
	}
	if err := c.WriteStartup("postgres", "appdb"); err != nil {
		t.Fatalf("WriteStartup: %v", err)
	}
	if err := c.WriteStartup(strings.Repeat("u", pgwire.MaxPacketSize), "db"); !errors.Is(err, pgwire.ErrPacketTooLarge) {
		t.Fatalf("expected ErrPacketTooLarge for oversized startup, got %v", err)
	}
	if err := c.WriteError("ERROR", "53300", strings.Repeat("m", pgwire.MaxPacketSize)); !errors.Is(err, pgwire.ErrPacketTooLarge) {
		t.Fatalf("expected ErrPacketTooLarge for oversized error, got %v", err)
	}
	if err := c.WriteStartup("bad\x00user", "db"); !errors.Is(err, pgwire.ErrProtocol) {
		t.Fatalf("expected ErrProtocol for NUL in startup user, got %v", err)
	}
	if err := c.WriteStartup("user", "bad\x00db"); !errors.Is(err, pgwire.ErrProtocol) {
		t.Fatalf("expected ErrProtocol for NUL in startup database, got %v", err)
	}
	if err := c.WriteError("ERROR", "22000", "bad\x00C99999\x00Mfake"); err != nil {
		t.Fatalf("WriteError with embedded NUL: %v", err)
	}
	if err := c.WriteReadyForQuery('X'); !errors.Is(err, pgwire.ErrProtocol) {
		t.Fatalf("expected ErrProtocol for invalid status, got %v", err)
	}
	oversized := make([]byte, pgwire.MaxPacketSize)
	if err := c.WritePacket(pgwire.MsgQuery, oversized); !errors.Is(err, pgwire.ErrPacketTooLarge) {
		t.Fatalf("expected ErrPacketTooLarge, got %v", err)
	}
	if err := c.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	r := pgwire.NewConn(newMemConn(mc.w.Bytes()))
	// Check single 'N' byte from WriteSSLReject via raw buffer inspection first.
	if mc.w.Bytes()[0] != 'N' {
		t.Fatalf("expected leading 'N', got %q", mc.w.Bytes()[0])
	}
	// Parse remaining framed packets.
	framed := pgwire.NewConn(newMemConn(mc.w.Bytes()[1:]))

	pkt, err := framed.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgAuth || !bytes.Equal(pkt.Payload, []byte{0, 0, 0, 0}) {
		t.Fatalf("unexpected AuthOK packet: %+v, err=%v", pkt, err)
	}
	pkt, err = framed.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgBackendKeyData || len(pkt.Payload) != 8 {
		t.Fatalf("unexpected BackendKeyData packet: %+v, err=%v", pkt, err)
	}
	if binary.BigEndian.Uint32(pkt.Payload[0:4]) != 42 || binary.BigEndian.Uint32(pkt.Payload[4:8]) != 9999 {
		t.Fatalf("unexpected BackendKeyData values: %x", pkt.Payload)
	}
	pkt, err = framed.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgErrorResponse || !bytes.Contains(pkt.Payload, []byte("C53300\x00")) || !bytes.Contains(pkt.Payload, []byte("Mpool exhausted\x00")) {
		t.Fatalf("unexpected ErrorResponse: %+v, err=%v", pkt, err)
	}
	if got := pgwire.ErrorMessage(pkt.Payload); got != "ERROR (53300): pool exhausted" {
		t.Fatalf("got ErrorMessage %q, want %q", got, "ERROR (53300): pool exhausted")
	}
	if got := pgwire.ErrorMessage(nil); got != "unknown postgres error" {
		t.Fatalf("got ErrorMessage(nil) %q", got)
	}
	if got := pgwire.ErrorMessage([]byte("C53300\x00Mboom\x00\x00")); got != "(53300): boom" {
		t.Fatalf("got ErrorMessage code+msg %q", got)
	}
	if got := pgwire.ErrorMessage([]byte("Mplain\x00\x00")); got != "plain" {
		t.Fatalf("got ErrorMessage msg-only %q", got)
	}
	pkt, err = framed.ReadPacket()
	if err != nil || pkt.Type != pgwire.MsgReadyForQuery {
		t.Fatalf("expected ReadyForQuery after ErrorResponse, got %+v, err=%v", pkt, err)
	}
	if framed.Buffered() == 0 {
		t.Fatal("expected remaining startup bytes in read buffer")
	}
	startup, err := framed.ReadStartup()
	if err != nil || startup.Kind != pgwire.StartupMessage || startup.Params["user"] != "postgres" || startup.Params["database"] != "appdb" {
		t.Fatalf("unexpected WriteStartup round-trip: %+v, err=%v", startup, err)
	}
	sanitizedErr, err := framed.ReadPacket()
	if err != nil || sanitizedErr.Type != pgwire.MsgErrorResponse {
		t.Fatalf("expected sanitized ErrorResponse, got %+v, err=%v", sanitizedErr, err)
	}
	if bytes.Contains(sanitizedErr.Payload, []byte("\x00C99999\x00")) {
		t.Fatalf("NUL injection was not sanitized: %q", sanitizedErr.Payload)
	}
	if got := pgwire.ErrorMessage(sanitizedErr.Payload); !strings.HasPrefix(got, "ERROR (22000): ") {
		t.Fatalf("unexpected ErrorMessage after sanitization: %q", got)
	}
	status, ok := pgwire.ReadyStatus(pkt.Payload)
	if !ok || status != pgwire.TxIdle {
		t.Fatalf("unexpected ReadyStatus: (%q, %v)", status, ok)
	}
	if _, ok = pgwire.ReadyStatus(nil); ok {
		t.Fatal("expected ReadyStatus(nil) to be false")
	}
	if sql := pgwire.QuerySQL([]byte("SELECT 1\x00")); sql != "SELECT 1" {
		t.Fatalf("got QuerySQL %q, want %q", sql, "SELECT 1")
	}
	if err = r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !mc.closed {
		if err = c.Close(); err != nil {
			t.Fatalf("Close writer: %v", err)
		}
	}
}

func FuzzReadStartup(f *testing.F) {
	f.Add(encodeStartup(pgwire.SSLRequestCode, nil))
	f.Add(encodeStartup(pgwire.CancelRequestCode, []byte{0, 0, 0, 1, 0, 0, 0, 2}))
	f.Add(encodeStartup(pgwire.ProtocolVersion3, []byte("user\x00postgres\x00database\x00postgres\x00\x00")))
	f.Add([]byte{0, 0, 0, 3, 0, 0, 0, 0})
	f.Add([]byte{0x01, 0x00, 0x00, 0x01, 0x00, 0x03, 0x00, 0x00})
	f.Add([]byte{0x00, 0x10, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 'a'})

	f.Fuzz(func(t *testing.T, data []byte) {
		c := pgwire.NewConn(newMemConn(data))
		pkt, err := c.ReadStartup()
		if err != nil {
			return
		}
		if len(pkt.Raw) > pgwire.MaxPacketSize {
			t.Fatalf("startup raw exceeded MaxPacketSize: %d", len(pkt.Raw))
		}
	})
}

func FuzzReadPacket(f *testing.F) {
	f.Add(encodePacket(pgwire.MsgQuery, []byte("SELECT 1\x00")))
	f.Add(encodePacket(pgwire.MsgTerminate, nil))
	f.Add(encodePacket(pgwire.MsgReadyForQuery, []byte{pgwire.TxIdle}))
	f.Add([]byte{'Q', 0, 0, 0, 3})
	f.Add([]byte{'Q', 0x01, 0x00, 0x00, 0x01})
	f.Add([]byte{'Q', 0x00, 0xa0, 0x00, 0x00, 'x'})

	f.Fuzz(func(t *testing.T, data []byte) {
		c := pgwire.NewConn(newMemConn(data))
		pkt, err := c.ReadPacket()
		if err == nil && len(pkt.Payload) > pgwire.MaxPacketSize-4 {
			t.Fatalf("payload exceeded MaxPacketSize-4: %d", len(pkt.Payload))
		}
		c.Release()

		c2 := pgwire.NewConn(newMemConn(data))
		pkt2, err2 := c2.ReadPacketReuse()
		if err2 == nil && len(pkt2.Payload) > pgwire.MaxPacketSize-4 {
			t.Fatalf("reuse payload exceeded MaxPacketSize-4: %d", len(pkt2.Payload))
		}
		c2.Release()
	})
}

type repeatConn struct {
	frame []byte
	off   int
}

func (r *repeatConn) Read(p []byte) (int, error) {
	if len(r.frame) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.frame[r.off:])
	r.off += n
	if r.off == len(r.frame) {
		r.off = 0
	}
	return n, nil
}

func (*repeatConn) Write(p []byte) (int, error)      { return len(p), nil }
func (*repeatConn) Close() error                     { return nil }
func (*repeatConn) LocalAddr() net.Addr              { return dummyAddr{} }
func (*repeatConn) RemoteAddr() net.Addr             { return dummyAddr{} }
func (*repeatConn) SetDeadline(time.Time) error      { return nil }
func (*repeatConn) SetReadDeadline(time.Time) error  { return nil }
func (*repeatConn) SetWriteDeadline(time.Time) error { return nil }

func BenchmarkReadPacket(b *testing.B) {
	frame := encodePacket(pgwire.MsgQuery, []byte("SELECT 1\x00"))
	c := pgwire.NewConn(&repeatConn{frame: frame})
	b.ReportAllocs()
	for b.Loop() {
		if _, err := c.ReadPacket(); err != nil {
			b.Fatal(err)
		}
	}
}

type discardConn struct{}

func (discardConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (discardConn) Write(p []byte) (int, error)      { return len(p), nil }
func (discardConn) Close() error                     { return nil }
func (discardConn) LocalAddr() net.Addr              { return dummyAddr{} }
func (discardConn) RemoteAddr() net.Addr             { return dummyAddr{} }
func (discardConn) SetDeadline(time.Time) error      { return nil }
func (discardConn) SetReadDeadline(time.Time) error  { return nil }
func (discardConn) SetWriteDeadline(time.Time) error { return nil }

func BenchmarkWritePacket(b *testing.B) {
	payload := []byte("SELECT 1\x00")
	c := pgwire.NewConn(discardConn{})
	b.ReportAllocs()
	for b.Loop() {
		if err := c.WritePacket(pgwire.MsgQuery, payload); err != nil {
			b.Fatal(err)
		}
		if err := c.Flush(); err != nil {
			b.Fatal(err)
		}
	}
}

func TestReadPacketReuse(t *testing.T) {
	t.Parallel()
	mediumPayload := bytes.Repeat([]byte("M"), 40*1024)
	largePayload := bytes.Repeat([]byte("L"), 150*1024)

	tests := []struct {
		name        string
		raw         []byte
		wantType    byte
		wantPayload []byte
		wantErr     error
	}{
		{
			name:        "small zero-copy query",
			raw:         encodePacket(pgwire.MsgQuery, []byte("SELECT 1\x00")),
			wantType:    pgwire.MsgQuery,
			wantPayload: []byte("SELECT 1\x00"),
		},
		{
			name:        "empty terminate payload",
			raw:         encodePacket(pgwire.MsgTerminate, nil),
			wantType:    pgwire.MsgTerminate,
			wantPayload: nil,
		},
		{
			name:        "medium 40 KiB payload",
			raw:         encodePacket(pgwire.MsgDataRow, mediumPayload),
			wantType:    pgwire.MsgDataRow,
			wantPayload: mediumPayload,
		},
		{
			name:        "large 150 KiB chunked payload",
			raw:         encodePacket(pgwire.MsgDataRow, largePayload),
			wantType:    pgwire.MsgDataRow,
			wantPayload: largePayload,
		},
		{name: "clean EOF", raw: nil, wantErr: io.EOF},
		{name: "partial header EOF", raw: []byte{'Q', 0, 0}, wantErr: io.ErrUnexpectedEOF},
		{name: "length smaller than 4", raw: []byte{'Q', 0, 0, 0, 3}, wantErr: pgwire.ErrProtocol},
		{name: "length exceeds 16 MiB", raw: []byte{'Q', 0x01, 0x00, 0x00, 0x01}, wantErr: pgwire.ErrPacketTooLarge},
		{name: "truncated small payload", raw: []byte{'Q', 0, 0, 0, 12, 'S', 'E'}, wantErr: io.ErrUnexpectedEOF},
		{name: "truncated large claim", raw: []byte{'Q', 0x00, 0xa0, 0x00, 0x00, 'S'}, wantErr: io.ErrUnexpectedEOF},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := pgwire.NewConn(newMemConn(tc.raw))
			defer c.Release()

			pkt, err := c.ReadPacketReuse()
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got err %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if pkt.Type != tc.wantType || !bytes.Equal(pkt.Payload, tc.wantPayload) {
				t.Fatalf("got (%q, len=%d), want (%q, len=%d)", pkt.Type, len(pkt.Payload), tc.wantType, len(tc.wantPayload))
			}
		})
	}
}

type failWriteConn struct {
	discardConn
}

func (failWriteConn) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func TestCopyPacketToAndWriteRaw(t *testing.T) {
	t.Parallel()
	largePayload := bytes.Repeat([]byte("Z"), 80*1024)

	t.Run("small and ready packets", func(t *testing.T) {
		t.Parallel()
		var stream bytes.Buffer
		stream.Write(encodePacket(pgwire.MsgCommandComplete, []byte("SELECT 1\x00")))
		stream.Write(encodePacket(pgwire.MsgReadyForQuery, []byte{pgwire.TxIdle}))

		src := pgwire.NewConn(newMemConn(stream.Bytes()))
		defer src.Release()
		dstRaw := newMemConn(nil)
		dst := pgwire.NewConn(dstRaw)
		defer dst.Release()

		mt, status, err := src.CopyPacketTo(dst)
		if err != nil || mt != pgwire.MsgCommandComplete || status != 0 {
			t.Fatalf("copy CommandComplete: mt=%q status=%q err=%v", mt, status, err)
		}
		mt, status, err = src.CopyPacketTo(dst)
		if err != nil || mt != pgwire.MsgReadyForQuery || status != pgwire.TxIdle {
			t.Fatalf("copy ReadyForQuery: mt=%q status=%q err=%v", mt, status, err)
		}
		if err = dst.WriteRaw(nil); err != nil {
			t.Fatalf("WriteRaw empty: %v", err)
		}
		if err = dst.WriteRaw([]byte{1, 2}); err != nil {
			t.Fatalf("WriteRaw bytes: %v", err)
		}
		if err = dst.Flush(); err != nil {
			t.Fatalf("flush: %v", err)
		}
		want := append(stream.Bytes(), 1, 2)
		if !bytes.Equal(dstRaw.w.Bytes(), want) {
			t.Fatalf("copied bytes mismatch: got %d bytes, want %d bytes", dstRaw.w.Len(), len(want))
		}
	})

	t.Run("rejects COPY and invalid ReadyForQuery before writing", func(t *testing.T) {
		t.Parallel()
		for _, msgType := range []byte{pgwire.MsgCopyInResponse, pgwire.MsgCopyOutResponse, pgwire.MsgCopyBothResponse} {
			src := pgwire.NewConn(newMemConn(encodePacket(msgType, []byte{0})))
			dstRaw := newMemConn(nil)
			dst := pgwire.NewConn(dstRaw)
			mt, _, err := src.CopyPacketTo(dst)
			if err != nil || mt != msgType {
				t.Fatalf("COPY %q: got mt=%q err=%v", msgType, mt, err)
			}
			if err = dst.Flush(); err != nil || dstRaw.w.Len() != 0 {
				t.Fatalf("COPY %q wrote %d bytes to dst", msgType, dstRaw.w.Len())
			}
			src.Release()
			dst.Release()
		}

		// Invalid small 'Z'.
		src := pgwire.NewConn(newMemConn(encodePacket(pgwire.MsgReadyForQuery, []byte{'?'})))
		dstRaw := newMemConn(nil)
		dst := pgwire.NewConn(dstRaw)
		if _, _, err := src.CopyPacketTo(dst); !errors.Is(err, pgwire.ErrProtocol) {
			t.Fatalf("expected ErrProtocol for invalid ReadyForQuery, got %v", err)
		}
		if err := dst.Flush(); err != nil || dstRaw.w.Len() != 0 {
			t.Fatalf("invalid ReadyForQuery wrote %d bytes", dstRaw.w.Len())
		}
		src.Release()
		dst.Release()

		// Oversized 'Z'.
		src2 := pgwire.NewConn(newMemConn(encodePacket(pgwire.MsgReadyForQuery, make([]byte, 40*1024))))
		dstRaw2 := newMemConn(nil)
		dst2 := pgwire.NewConn(dstRaw2)
		if _, _, err := src2.CopyPacketTo(dst2); !errors.Is(err, pgwire.ErrProtocol) {
			t.Fatalf("expected ErrProtocol for oversized ReadyForQuery, got %v", err)
		}
		if err := dst2.Flush(); err != nil || dstRaw2.w.Len() != 0 {
			t.Fatalf("oversized ReadyForQuery wrote %d bytes", dstRaw2.w.Len())
		}
		src2.Release()
		dst2.Release()
	})

	t.Run("streams large payload and handles errors", func(t *testing.T) {
		t.Parallel()
		raw := encodePacket(pgwire.MsgDataRow, largePayload)
		src := pgwire.NewConn(newMemConn(raw))
		defer src.Release()
		dstRaw := newMemConn(nil)
		dst := pgwire.NewConn(dstRaw)
		defer dst.Release()

		mt, _, err := src.CopyPacketTo(dst)
		if err != nil || mt != pgwire.MsgDataRow {
			t.Fatalf("copy large: mt=%q err=%v", mt, err)
		}
		if err = dst.Flush(); err != nil {
			t.Fatalf("flush large: %v", err)
		}
		if !bytes.Equal(dstRaw.w.Bytes(), raw) {
			t.Fatalf("large copied mismatch: got %d, want %d", dstRaw.w.Len(), len(raw))
		}

		trunc := append([]byte{'D', 0, 2, 0, 0}, make([]byte, 10)...)
		srcTrunc := pgwire.NewConn(newMemConn(trunc))
		defer srcTrunc.Release()
		dstTrunc := pgwire.NewConn(newMemConn(nil))
		defer dstTrunc.Release()
		if _, _, err = srcTrunc.CopyPacketTo(dstTrunc); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatalf("expected ErrUnexpectedEOF for truncated large copy, got %v", err)
		}

		// Write error on flushed large payload.
		srcErr := pgwire.NewConn(newMemConn(raw))
		defer srcErr.Release()
		dstErr := pgwire.NewConn(failWriteConn{})
		defer dstErr.Release()
		if _, _, err = srcErr.CopyPacketTo(dstErr); err == nil {
			t.Fatal("expected write error for failWriteConn")
		}
	})
}

func BenchmarkReadPacketReuse(b *testing.B) {
	frame := encodePacket(pgwire.MsgQuery, []byte("SELECT 1\x00"))
	c := pgwire.NewConn(&repeatConn{frame: frame})
	defer c.Release()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := c.ReadPacketReuse(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCopyPacketTo(b *testing.B) {
	frame := encodePacket(pgwire.MsgQuery, []byte("SELECT 1\x00"))
	src := pgwire.NewConn(&repeatConn{frame: frame})
	dst := pgwire.NewConn(discardConn{})
	defer src.Release()
	defer dst.Release()
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := src.CopyPacketTo(dst); err != nil {
			b.Fatal(err)
		}
		if err := dst.Flush(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCopyPacketLarge64K(b *testing.B) {
	frame := encodePacket(pgwire.MsgDataRow, bytes.Repeat([]byte("A"), 64*1024))
	src := pgwire.NewConn(&repeatConn{frame: frame})
	dst := pgwire.NewConn(discardConn{})
	defer src.Release()
	defer dst.Release()
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := src.CopyPacketTo(dst); err != nil {
			b.Fatal(err)
		}
		if err := dst.Flush(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConnNewRelease(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		c := pgwire.NewConn(discardConn{})
		c.Release()
	}
}

func buildReplyStream(rows int) []byte {
	var b bytes.Buffer
	b.Write(encodePacket(pgwire.MsgRowDescription, []byte{0, 1, '?', 'c', 'o', 'l', 0}))
	row := []byte{0, 1, 0, 0, 0, 8, '1', '2', '3', '4', '5', '6', '7', '8'}
	for range rows {
		b.Write(encodePacket(pgwire.MsgDataRow, row))
	}
	b.Write(encodePacket(pgwire.MsgCommandComplete, []byte("SELECT 1\x00")))
	b.Write(encodePacket(pgwire.MsgReadyForQuery, []byte{pgwire.TxIdle}))
	return b.Bytes()
}

func TestForwardResponse(t *testing.T) {
	t.Parallel()

	t.Run("single row and 100 row multi-batch", func(t *testing.T) {
		t.Parallel()
		for _, rows := range []int{1, 100} {
			stream := buildReplyStream(rows)
			src := pgwire.NewConn(newMemConn(stream))
			dstRaw := newMemConn(nil)
			dst := pgwire.NewConn(dstRaw)

			status, wrote, copyType, err := src.ForwardResponse(dst)
			if err != nil || copyType != 0 || status != pgwire.TxIdle || !wrote {
				t.Fatalf("rows=%d: status=%q wrote=%v copy=%q err=%v", rows, status, wrote, copyType, err)
			}
			if !bytes.Equal(dstRaw.w.Bytes(), stream) {
				t.Fatalf("rows=%d: byte mismatch got=%d want=%d", rows, dstRaw.w.Len(), len(stream))
			}
			src.Release()
			dst.Release()
		}
	})

	t.Run("large 80 KiB spanning frame", func(t *testing.T) {
		t.Parallel()
		var b bytes.Buffer
		b.Write(encodePacket(pgwire.MsgDataRow, bytes.Repeat([]byte("X"), 80*1024)))
		b.Write(encodePacket(pgwire.MsgCommandComplete, []byte("SELECT 1\x00")))
		b.Write(encodePacket(pgwire.MsgReadyForQuery, []byte{pgwire.TxIdle}))
		stream := b.Bytes()

		src := pgwire.NewConn(newMemConn(stream))
		dstRaw := newMemConn(nil)
		dst := pgwire.NewConn(dstRaw)
		status, wrote, copyType, err := src.ForwardResponse(dst)
		if err != nil || copyType != 0 || status != pgwire.TxIdle || !wrote {
			t.Fatalf("large: status=%q wrote=%v copy=%q err=%v", status, wrote, copyType, err)
		}
		if !bytes.Equal(dstRaw.w.Bytes(), stream) {
			t.Fatalf("large mismatch: got=%d want=%d", dstRaw.w.Len(), len(stream))
		}
		src.Release()
		dst.Release()
	})

	t.Run("rejects COPY and invalid ReadyForQuery before write", func(t *testing.T) {
		t.Parallel()
		for _, ct := range []byte{pgwire.MsgCopyInResponse, pgwire.MsgCopyOutResponse, pgwire.MsgCopyBothResponse} {
			src := pgwire.NewConn(newMemConn(encodePacket(ct, []byte{0})))
			dstRaw := newMemConn(nil)
			dst := pgwire.NewConn(dstRaw)
			_, wrote, copyType, err := src.ForwardResponse(dst)
			if err != nil || wrote || copyType != ct || dstRaw.w.Len() != 0 {
				t.Fatalf("COPY %q: wrote=%v copyType=%q len=%d err=%v", ct, wrote, copyType, dstRaw.w.Len(), err)
			}
			src.Release()
			dst.Release()
		}

		// COPY after a valid prefix flushes prefix and rejects COPY.
		var prefix bytes.Buffer
		prefix.Write(encodePacket(pgwire.MsgRowDescription, []byte{0, 0}))
		prefixBytes := append([]byte(nil), prefix.Bytes()...)
		prefix.Write(encodePacket(pgwire.MsgCopyOutResponse, []byte{0}))
		srcP := pgwire.NewConn(newMemConn(prefix.Bytes()))
		dstRawP := newMemConn(nil)
		dstP := pgwire.NewConn(dstRawP)
		_, wrote, copyType, err := srcP.ForwardResponse(dstP)
		if err != nil || !wrote || copyType != pgwire.MsgCopyOutResponse || !bytes.Equal(dstRawP.w.Bytes(), prefixBytes) {
			t.Fatalf("prefix COPY: wrote=%v copyType=%q len=%d err=%v", wrote, copyType, dstRawP.w.Len(), err)
		}
		srcP.Release()
		dstP.Release()

		// Invalid 'Z' rejected before writing.
		srcZ := pgwire.NewConn(newMemConn(encodePacket(pgwire.MsgReadyForQuery, []byte{'?'})))
		dstRawZ := newMemConn(nil)
		dstZ := pgwire.NewConn(dstRawZ)
		if _, _, _, err = srcZ.ForwardResponse(dstZ); !errors.Is(err, pgwire.ErrProtocol) || dstRawZ.w.Len() != 0 {
			t.Fatalf("invalid Z: len=%d err=%v", dstRawZ.w.Len(), err)
		}
		srcZ.Release()
		dstZ.Release()
	})

	t.Run("error response and EOF", func(t *testing.T) {
		t.Parallel()
		var b bytes.Buffer
		b.Write(encodePacket(pgwire.MsgErrorResponse, []byte("SERROR\x00C42601\x00Mbad\x00\x00")))
		b.Write(encodePacket(pgwire.MsgReadyForQuery, []byte{pgwire.TxFailed}))
		src := pgwire.NewConn(newMemConn(b.Bytes()))
		dstRaw := newMemConn(nil)
		dst := pgwire.NewConn(dstRaw)
		status, wrote, _, err := src.ForwardResponse(dst)
		if err != nil || !wrote || status != pgwire.TxFailed {
			t.Fatalf("err+ready: status=%q wrote=%v err=%v", status, wrote, err)
		}
		if _, _, _, err = src.ForwardResponse(dst); !errors.Is(err, io.EOF) {
			t.Fatalf("expected EOF, got %v", err)
		}
		src.Release()
		dst.Release()
	})
}

func BenchmarkForwardResponseSingleRow(b *testing.B) {
	stream := buildReplyStream(1)
	src := pgwire.NewConn(&repeatConn{frame: stream})
	dst := pgwire.NewConn(discardConn{})
	defer src.Release()
	defer dst.Release()
	b.ReportAllocs()
	for b.Loop() {
		if _, _, _, err := src.ForwardResponse(dst); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkForwardResponse100Rows(b *testing.B) {
	stream := buildReplyStream(100)
	src := pgwire.NewConn(&repeatConn{frame: stream})
	dst := pgwire.NewConn(discardConn{})
	defer src.Release()
	defer dst.Release()
	b.ReportAllocs()
	for b.Loop() {
		if _, _, _, err := src.ForwardResponse(dst); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLegacyReadWrite100Rows(b *testing.B) {
	stream := buildReplyStream(100)
	src := pgwire.NewConn(&repeatConn{frame: stream})
	dst := pgwire.NewConn(discardConn{})
	defer src.Release()
	defer dst.Release()
	b.ReportAllocs()
	for b.Loop() {
		for {
			pkt, err := src.ReadPacket()
			if err != nil {
				b.Fatal(err)
			}
			if err = dst.WritePacket(pkt.Type, pkt.Payload); err != nil {
				b.Fatal(err)
			}
			if pkt.Type == pgwire.MsgReadyForQuery {
				if err = dst.Flush(); err != nil {
					b.Fatal(err)
				}
				break
			}
		}
	}
}

type trickleConn struct {
	data []byte
	off  int
	step int
}

func (tc *trickleConn) Read(p []byte) (int, error) {
	if tc.off >= len(tc.data) {
		return 0, io.EOF
	}
	n := min(len(p), tc.step, len(tc.data)-tc.off)
	copy(p[:n], tc.data[tc.off:tc.off+n])
	tc.off += n
	return n, nil
}

func (*trickleConn) Write(p []byte) (int, error)      { return len(p), nil }
func (*trickleConn) Close() error                     { return nil }
func (*trickleConn) LocalAddr() net.Addr              { return dummyAddr{} }
func (*trickleConn) RemoteAddr() net.Addr             { return dummyAddr{} }
func (*trickleConn) SetDeadline(time.Time) error      { return nil }
func (*trickleConn) SetReadDeadline(time.Time) error  { return nil }
func (*trickleConn) SetWriteDeadline(time.Time) error { return nil }

func TestReadPacketReuseAndForwardEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("ReadPacketReuse across split reads and buffered fast path", func(t *testing.T) {
		t.Parallel()
		var stream bytes.Buffer
		stream.Write(encodePacket(pgwire.MsgQuery, []byte("SELECT 1\x00")))
		stream.Write(encodePacket(pgwire.MsgQuery, []byte("SELECT 2\x00")))

		// Single-byte reads force peekPacketHeader + second Peek fallback.
		tc := &trickleConn{data: stream.Bytes(), step: 1}
		c := pgwire.NewConn(tc)
		defer c.Release()
		pkt1, err := c.ReadPacketReuse()
		if err != nil || pkt1.Type != pgwire.MsgQuery || string(pkt1.Payload) != "SELECT 1\x00" {
			t.Fatalf("trickle pkt1: %+v err=%v", pkt1, err)
		}
		pkt2, err := c.ReadPacketReuse()
		if err != nil || pkt2.Type != pgwire.MsgQuery || string(pkt2.Payload) != "SELECT 2\x00" {
			t.Fatalf("trickle pkt2: %+v err=%v", pkt2, err)
		}

		// Pre-buffered invalid frames hit the single-peek validation path.
		for _, tc := range []struct {
			name    string
			raw     []byte
			wantErr error
		}{
			{name: "short in buffered", raw: []byte{'Q', 0, 0, 0, 2}, wantErr: pgwire.ErrProtocol},
			{name: "oversized in buffered", raw: []byte{'Q', 0x01, 0x00, 0x00, 0x01}, wantErr: pgwire.ErrPacketTooLarge},
		} {
			mc := pgwire.NewConn(newMemConn(tc.raw))
			// Trigger buffer fill via Buffered()==0 then ReadPacketReuse.
			if _, err = mc.ReadPacketReuse(); !errors.Is(err, tc.wantErr) {
				t.Fatalf("%s: got %v, want %v", tc.name, err, tc.wantErr)
			}
			mc.Release()
		}

		// Two packets buffered in one read hit the single-peek fast path on pkt2.
		cb := pgwire.NewConn(newMemConn(stream.Bytes()))
		defer cb.Release()
		if _, err = cb.ReadPacketReuse(); err != nil {
			t.Fatalf("fast path pkt1: %v", err)
		}
		if cb.Buffered() == 0 {
			t.Fatal("expected second packet already buffered")
		}
		p2, err := cb.ReadPacketReuse()
		if err != nil || string(p2.Payload) != "SELECT 2\x00" {
			t.Fatalf("fast path pkt2: %+v err=%v", p2, err)
		}
	})

	t.Run("ForwardResponse spanning frames, invalid lengths, and write errors", func(t *testing.T) {
		t.Parallel()
		stream := buildReplyStream(5)
		src := pgwire.NewConn(&trickleConn{data: stream, step: 3})
		dstRaw := newMemConn(nil)
		dst := pgwire.NewConn(dstRaw)
		status, wrote, copyType, err := src.ForwardResponse(dst)
		if err != nil || !wrote || copyType != 0 || status != pgwire.TxIdle || !bytes.Equal(dstRaw.w.Bytes(), stream) {
			t.Fatalf("trickle ForwardResponse: status=%q wrote=%v copy=%q len=%d err=%v", status, wrote, copyType, dstRaw.w.Len(), err)
		}
		src.Release()
		dst.Release()

		// Spanning COPY via CopyPacketTo fallback.
		copyStream := encodePacket(pgwire.MsgCopyInResponse, []byte{0, 0, 0})
		srcC := pgwire.NewConn(&trickleConn{data: copyStream, step: 2})
		dstRawC := newMemConn(nil)
		dstC := pgwire.NewConn(dstRawC)
		_, wrote, copyType, err = srcC.ForwardResponse(dstC)
		if err != nil || wrote || copyType != pgwire.MsgCopyInResponse || dstRawC.w.Len() != 0 {
			t.Fatalf("trickle COPY: wrote=%v copy=%q len=%d err=%v", wrote, copyType, dstRawC.w.Len(), err)
		}
		srcC.Release()
		dstC.Release()

		// Invalid length inside a buffered batch.
		var badLen bytes.Buffer
		badLen.Write(encodePacket(pgwire.MsgCommandComplete, []byte("OK\x00")))
		badLen.Write([]byte{'Z', 0, 0, 0, 2})
		srcB := pgwire.NewConn(newMemConn(badLen.Bytes()))
		dstB := pgwire.NewConn(newMemConn(nil))
		if _, _, _, err = srcB.ForwardResponse(dstB); !errors.Is(err, pgwire.ErrProtocol) {
			t.Fatalf("expected ErrProtocol in batch, got %v", err)
		}
		srcB.Release()
		dstB.Release()

		// Oversized length inside a buffered batch.
		var bigLen bytes.Buffer
		bigLen.Write(encodePacket(pgwire.MsgCommandComplete, []byte("OK\x00")))
		bigLen.Write([]byte{'D', 0x01, 0x00, 0x00, 0x01})
		srcBig := pgwire.NewConn(newMemConn(bigLen.Bytes()))
		dstBig := pgwire.NewConn(newMemConn(nil))
		if _, _, _, err = srcBig.ForwardResponse(dstBig); !errors.Is(err, pgwire.ErrPacketTooLarge) {
			t.Fatalf("expected ErrPacketTooLarge in batch, got %v", err)
		}
		srcBig.Release()
		dstBig.Release()

		// Write error on flush of a large (>2 KiB) batch.
		largeStream := encodePacket(pgwire.MsgDataRow, bytes.Repeat([]byte("Q"), 6*1024))
		srcW := pgwire.NewConn(newMemConn(largeStream))
		dstW := pgwire.NewConn(failWriteConn{})
		if _, _, _, err = srcW.ForwardResponse(dstW); err == nil {
			t.Fatal("expected write error from failWriteConn")
		}
		srcW.Release()
		dstW.Release()

		// Write error on ReadyForQuery batch flush.
		readyStream := buildReplyStream(1)
		srcR := pgwire.NewConn(newMemConn(readyStream))
		dstR := pgwire.NewConn(failWriteConn{})
		if _, _, _, err = srcR.ForwardResponse(dstR); err == nil {
			t.Fatal("expected flush error on ReadyForQuery batch")
		}
		srcR.Release()
		dstR.Release()
	})
}
