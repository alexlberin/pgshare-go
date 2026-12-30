// Package pgwire implements bounded, buffered reading and writing of
// PostgreSQL v3 wire protocol packets over a single net.Conn.
package pgwire

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
)

// MaxPacketSize bounds every incoming and outgoing packet length (including the
// 4-byte length prefix) to 16 MiB before any payload slice is allocated.
const MaxPacketSize = 16 << 20

const (
	// ProtocolVersion3 is the PostgreSQL wire protocol version 3.0 identifier.
	ProtocolVersion3 uint32 = 196608
	// SSLRequestCode asks the server whether TLS is supported.
	SSLRequestCode uint32 = 80877103
	// CancelRequestCode asks the server to cancel an in-flight backend query.
	CancelRequestCode uint32 = 80877102
)

// PostgreSQL v3 message type bytes.
const (
	MsgQuery            byte = 'Q'
	MsgTerminate        byte = 'X'
	MsgAuth             byte = 'R'
	MsgParameterStatus  byte = 'S'
	MsgBackendKeyData   byte = 'K'
	MsgReadyForQuery    byte = 'Z'
	MsgErrorResponse    byte = 'E'
	MsgRowDescription   byte = 'T'
	MsgDataRow          byte = 'D'
	MsgCommandComplete  byte = 'C'
	MsgCopyInResponse   byte = 'G'
	MsgCopyOutResponse  byte = 'H'
	MsgCopyBothResponse byte = 'W'
)

// ReadyForQuery ('Z') transaction status bytes.
const (
	TxIdle   byte = 'I'
	TxActive byte = 'T'
	TxFailed byte = 'E'
)

const (
	bufSize          = 2 * 1024
	chunkBufSize     = 32 * 1024
	fastReadLimit    = 64 * 1024
	startupMinLength = 8
	cancelLength     = 16
	packetMinLength  = 4
	maxStartupParams = 256
)

// Sentinel errors returned by pgwire readers and writers.
var (
	ErrPacketTooLarge = errors.New("packet exceeds maximum allowed size")
	ErrProtocol       = errors.New("postgresql wire protocol error")
)

// StartupKind identifies which opening packet a client sent.
type StartupKind uint8

// Supported opening packet kinds.
const (
	StartupMessage StartupKind = iota
	StartupSSLRequest
	StartupCancelRequest
)

// StartupPacket represents an opening packet without a 1-byte type prefix.
type StartupPacket struct {
	Kind      StartupKind
	Protocol  uint32
	Params    map[string]string
	ProcessID uint32
	SecretKey uint32
	Raw       []byte
}

// Packet represents a standard PostgreSQL v3 framed packet.
type Packet struct {
	Type    byte
	Payload []byte
}

var (
	readerPool = sync.Pool{
		New: func() any {
			return bufio.NewReaderSize(nil, bufSize)
		},
	}
	writerPool = sync.Pool{
		New: func() any {
			return bufio.NewWriterSize(nil, bufSize)
		},
	}
	chunkBufPool = sync.Pool{
		New: func() any {
			return new([chunkBufSize]byte)
		},
	}
)

// Conn wraps one net.Conn with pooled 2 KiB read and write buffers (4 KiB total
// per socket). Call Flush after writing a batch, and call Release only after
// Close once no goroutine uses the Conn.
type Conn struct {
	raw      net.Conn
	r        *bufio.Reader
	w        *bufio.Writer
	readBuf  []byte
	readHdr  [5]byte
	writeHdr [5]byte
}

// NewConn wraps conn in persistent 2 KiB read and write buffers from a pool.
func NewConn(conn net.Conn) *Conn {
	r, ok := readerPool.Get().(*bufio.Reader)
	if !ok {
		r = bufio.NewReaderSize(conn, bufSize)
	} else {
		r.Reset(conn)
	}
	w, ok := writerPool.Get().(*bufio.Writer)
	if !ok {
		w = bufio.NewWriterSize(conn, bufSize)
	} else {
		w.Reset(conn)
	}
	return &Conn{
		raw: conn,
		r:   r,
		w:   w,
	}
}

// Release clears references and returns the internal buffers to the pool.
// Call Release only after Close once no goroutine reads or writes this Conn.
func (c *Conn) Release() {
	if c.r != nil {
		c.r.Reset(nil)
		readerPool.Put(c.r)
		c.r = nil
	}
	if c.w != nil {
		c.w.Reset(nil)
		writerPool.Put(c.w)
		c.w = nil
	}
	c.readBuf = nil
}

// ReadStartup reads an opening PostgreSQL packet (StartupMessage, SSLRequest,
// or CancelRequest), which omits the 1-byte message type header.
func (c *Conn) ReadStartup() (StartupPacket, error) {
	if _, err := io.ReadFull(c.r, c.readHdr[:4]); err != nil {
		if errors.Is(err, io.EOF) {
			return StartupPacket{}, io.EOF
		}
		return StartupPacket{}, fmt.Errorf("read startup length: %w", err)
	}

	length := binary.BigEndian.Uint32(c.readHdr[:4])
	if length < startupMinLength {
		return StartupPacket{}, fmt.Errorf("%w: startup length %d is smaller than %d", ErrProtocol, length, startupMinLength)
	}
	if length > MaxPacketSize {
		return StartupPacket{}, fmt.Errorf("%w: startup length %d exceeds %d", ErrPacketTooLarge, length, MaxPacketSize)
	}

	var codeBuf [4]byte
	if _, err := io.ReadFull(c.r, codeBuf[:]); err != nil {
		return StartupPacket{}, fmt.Errorf("read startup code: %w", err)
	}
	code := binary.BigEndian.Uint32(codeBuf[:])

	switch code {
	case SSLRequestCode:
		if length != startupMinLength {
			return StartupPacket{}, fmt.Errorf("%w: SSLRequest length %d must be %d", ErrProtocol, length, startupMinLength)
		}
		raw := make([]byte, startupMinLength)
		copy(raw[0:4], c.readHdr[:4])
		copy(raw[4:8], codeBuf[:])
		return StartupPacket{
			Kind:     StartupSSLRequest,
			Protocol: code,
			Raw:      raw,
		}, nil

	case CancelRequestCode:
		if length != cancelLength {
			return StartupPacket{}, fmt.Errorf("%w: CancelRequest length %d must be %d", ErrProtocol, length, cancelLength)
		}
		raw := make([]byte, cancelLength)
		copy(raw[0:4], c.readHdr[:4])
		copy(raw[4:8], codeBuf[:])
		if _, err := io.ReadFull(c.r, raw[8:16]); err != nil {
			return StartupPacket{}, fmt.Errorf("read cancel request body: %w", err)
		}
		return StartupPacket{
			Kind:      StartupCancelRequest,
			Protocol:  code,
			ProcessID: binary.BigEndian.Uint32(raw[8:12]),
			SecretKey: binary.BigEndian.Uint32(raw[12:16]),
			Raw:       raw,
		}, nil

	case ProtocolVersion3:
		paramLen := int(length - startupMinLength)
		body, err := readBounded(c.r, paramLen)
		if err != nil {
			return StartupPacket{}, fmt.Errorf("read startup parameters: %w", err)
		}
		params, err := parseStartupParams(body)
		if err != nil {
			return StartupPacket{}, err
		}
		raw := make([]byte, startupMinLength+len(body))
		copy(raw[0:4], c.readHdr[:4])
		copy(raw[4:8], codeBuf[:])
		copy(raw[8:], body)
		return StartupPacket{
			Kind:     StartupMessage,
			Protocol: code,
			Params:   params,
			Raw:      raw,
		}, nil

	default:
		return StartupPacket{}, fmt.Errorf("%w: unsupported startup code %d", ErrProtocol, code)
	}
}

// ReadPacket reads a standard PostgreSQL v3 packet (1-byte type, 4-byte
// big-endian length including itself, and payload bytes).
func (c *Conn) ReadPacket() (Packet, error) {
	if _, err := io.ReadFull(c.r, c.readHdr[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return Packet{}, io.EOF
		}
		return Packet{}, fmt.Errorf("read packet header: %w", err)
	}

	msgType := c.readHdr[0]
	length := binary.BigEndian.Uint32(c.readHdr[1:5])
	if length < packetMinLength {
		return Packet{}, fmt.Errorf("%w: packet %q length %d is smaller than %d", ErrProtocol, msgType, length, packetMinLength)
	}
	if length > MaxPacketSize {
		return Packet{}, fmt.Errorf("%w: packet %q length %d exceeds %d", ErrPacketTooLarge, msgType, length, MaxPacketSize)
	}

	payloadLen := int(length - packetMinLength)
	payload, err := readBounded(c.r, payloadLen)
	if err != nil {
		return Packet{}, fmt.Errorf("read packet %q payload: %w", msgType, err)
	}

	return Packet{
		Type:    msgType,
		Payload: payload,
	}, nil
}

// ReadPacketReuse reads a standard PostgreSQL v3 packet without allocating on
// frames up to 2 KiB. The returned Payload slice stays valid only until the
// next read on this Conn.
func (c *Conn) ReadPacketReuse() (Packet, error) {
	if avail := c.r.Buffered(); avail >= 5 {
		buf, peekErr := c.r.Peek(avail)
		if peekErr == nil {
			msgType := buf[0]
			length := binary.BigEndian.Uint32(buf[1:5])
			if length < packetMinLength {
				return Packet{}, fmt.Errorf("%w: packet %q length %d is smaller than %d", ErrProtocol, msgType, length, packetMinLength)
			}
			if length > MaxPacketSize {
				return Packet{}, fmt.Errorf("%w: packet %q length %d exceeds %d", ErrPacketTooLarge, msgType, length, MaxPacketSize)
			}
			frameLen := 1 + int(length)
			if frameLen <= len(buf) {
				if _, dErr := c.r.Discard(frameLen); dErr != nil {
					return Packet{}, fmt.Errorf("discard packet %q: %w", msgType, dErr)
				}
				if cap(c.readBuf) > fastReadLimit {
					c.readBuf = nil
				}
				return Packet{
					Type:    msgType,
					Payload: buf[5:frameLen],
				}, nil
			}
		}
	}

	msgType, length, err := c.peekPacketHeader()
	if err != nil {
		return Packet{}, err
	}

	frameLen := 1 + int(length)
	if frameLen <= c.r.Size() {
		frame, peekErr := c.r.Peek(frameLen)
		if peekErr != nil {
			if errors.Is(peekErr, io.EOF) {
				return Packet{}, fmt.Errorf("read packet %q payload: %w", msgType, io.ErrUnexpectedEOF)
			}
			return Packet{}, fmt.Errorf("read packet %q payload: %w", msgType, peekErr)
		}
		if _, dErr := c.r.Discard(frameLen); dErr != nil {
			return Packet{}, fmt.Errorf("discard packet %q: %w", msgType, dErr)
		}
		if cap(c.readBuf) > fastReadLimit {
			c.readBuf = nil
		}
		return Packet{
			Type:    msgType,
			Payload: frame[5:frameLen],
		}, nil
	}

	if _, dErr := c.r.Discard(5); dErr != nil {
		return Packet{}, fmt.Errorf("discard packet %q header: %w", msgType, dErr)
	}
	payloadLen := int(length - packetMinLength)
	payload, readErr := c.readBoundedInto(payloadLen)
	if readErr != nil {
		return Packet{}, fmt.Errorf("read packet %q payload: %w", msgType, readErr)
	}
	return Packet{
		Type:    msgType,
		Payload: payload,
	}, nil
}

// ForwardResponse streams a complete Simple Query reply up to ReadyForQuery
// ('Z') in contiguous batches with zero heap allocations on normal frames.
// COPY responses ('G', 'H', 'W') and invalid 'Z' status bytes are rejected
// before writing those bytes to dst.
func (c *Conn) ForwardResponse(dst *Conn) (readyStatus byte, wroteToClient bool, copyType byte, err error) {
	for {
		if c.r.Buffered() < 5 {
			if _, _, hErr := c.peekPacketHeader(); hErr != nil {
				return 0, wroteToClient, 0, hErr
			}
		}

		avail := c.r.Buffered()
		buf, peekErr := c.r.Peek(avail)
		if peekErr != nil {
			return 0, wroteToClient, 0, fmt.Errorf("peek backend reply batch: %w", peekErr)
		}

		off := 0
		sawError := false
		for avail-off >= 5 {
			msgType := buf[off]
			length := binary.BigEndian.Uint32(buf[off+1 : off+5])
			if length < packetMinLength {
				return 0, wroteToClient, 0, fmt.Errorf("%w: packet %q length %d is smaller than %d", ErrProtocol, msgType, length, packetMinLength)
			}
			if length > MaxPacketSize {
				return 0, wroteToClient, 0, fmt.Errorf("%w: packet %q length %d exceeds %d", ErrPacketTooLarge, msgType, length, MaxPacketSize)
			}
			if isCopyResponse(msgType) {
				if off > 0 {
					if _, wErr := dst.w.Write(buf[:off]); wErr != nil {
						return 0, wroteToClient, 0, fmt.Errorf("write forwarded prefix: %w", wErr)
					}
					if _, dErr := c.r.Discard(off); dErr != nil {
						return 0, wroteToClient, 0, fmt.Errorf("discard forwarded prefix: %w", dErr)
					}
					if fErr := dst.Flush(); fErr != nil {
						return 0, wroteToClient, 0, fErr
					}
					wroteToClient = true
				}
				return 0, wroteToClient, msgType, nil
			}

			frameLen := 1 + int(length)
			if off+frameLen > avail {
				break
			}
			if msgType == MsgReadyForQuery {
				status, ok := ReadyStatus(buf[off+5 : off+frameLen])
				if !ok {
					return 0, wroteToClient, 0, fmt.Errorf("%w: invalid ReadyForQuery status %q", ErrProtocol, buf[off+5:off+frameLen])
				}
				off += frameLen
				if _, wErr := dst.w.Write(buf[:off]); wErr != nil {
					return 0, wroteToClient, 0, fmt.Errorf("write forwarded reply batch: %w", wErr)
				}
				if _, dErr := c.r.Discard(off); dErr != nil {
					return 0, wroteToClient, 0, fmt.Errorf("discard forwarded reply batch: %w", dErr)
				}
				if fErr := dst.Flush(); fErr != nil {
					return 0, wroteToClient, 0, fErr
				}
				return status, true, 0, nil
			}
			if msgType == MsgErrorResponse {
				sawError = true
			}
			off += frameLen
		}

		if off > 0 {
			if _, wErr := dst.w.Write(buf[:off]); wErr != nil {
				return 0, wroteToClient, 0, fmt.Errorf("write forwarded reply batch: %w", wErr)
			}
			if _, dErr := c.r.Discard(off); dErr != nil {
				return 0, wroteToClient, 0, fmt.Errorf("discard forwarded reply batch: %w", dErr)
			}
			if sawError || c.r.Buffered() == 0 {
				if fErr := dst.Flush(); fErr != nil {
					return 0, wroteToClient, 0, fErr
				}
				wroteToClient = true
			}
			continue
		}

		// Next single packet spans the buffer boundary or exceeds 2 KiB.
		msgType, status, copyErr := c.CopyPacketTo(dst)
		if copyErr != nil {
			return 0, wroteToClient, 0, copyErr
		}
		if isCopyResponse(msgType) {
			return 0, wroteToClient, msgType, nil
		}
		if msgType == MsgReadyForQuery {
			if fErr := dst.Flush(); fErr != nil {
				return 0, wroteToClient, 0, fErr
			}
			return status, true, 0, nil
		}
		if msgType == MsgErrorResponse || c.r.Buffered() == 0 {
			if fErr := dst.Flush(); fErr != nil {
				return 0, wroteToClient, 0, fErr
			}
			wroteToClient = true
		}
	}
}

// CopyPacketTo streams one standard PostgreSQL v3 packet from c into dst
// without allocating. COPY responses ('G', 'H', 'W') and invalid ReadyForQuery
// ('Z') packets are rejected before any byte is written to dst.
func (c *Conn) CopyPacketTo(dst *Conn) (msgType, readyStatus byte, err error) {
	msgType, length, err := c.peekPacketHeader()
	if err != nil {
		return 0, 0, err
	}
	if isCopyResponse(msgType) {
		return msgType, 0, nil
	}

	frameLen := 1 + int(length)
	if frameLen <= c.r.Size() {
		frame, peekErr := c.r.Peek(frameLen)
		if peekErr != nil {
			if errors.Is(peekErr, io.EOF) {
				return msgType, 0, fmt.Errorf("read forwarded packet %q payload: %w", msgType, io.ErrUnexpectedEOF)
			}
			return msgType, 0, fmt.Errorf("read forwarded packet %q payload: %w", msgType, peekErr)
		}
		if msgType == MsgReadyForQuery {
			status, ok := ReadyStatus(frame[5:frameLen])
			if !ok {
				return msgType, 0, fmt.Errorf("%w: invalid ReadyForQuery status %q", ErrProtocol, frame[5:frameLen])
			}
			readyStatus = status
		}
		if _, wErr := dst.w.Write(frame); wErr != nil {
			return msgType, 0, fmt.Errorf("write forwarded packet %q: %w", msgType, wErr)
		}
		if _, dErr := c.r.Discard(frameLen); dErr != nil {
			return msgType, 0, fmt.Errorf("discard forwarded packet %q: %w", msgType, dErr)
		}
		return msgType, readyStatus, nil
	}

	if msgType == MsgReadyForQuery {
		return msgType, 0, fmt.Errorf("%w: invalid ReadyForQuery length %d", ErrProtocol, length)
	}
	if _, rErr := io.ReadFull(c.r, c.readHdr[:]); rErr != nil {
		return msgType, 0, fmt.Errorf("read forwarded packet %q header: %w", msgType, rErr)
	}
	if _, wErr := dst.w.Write(c.readHdr[:]); wErr != nil {
		return msgType, 0, fmt.Errorf("write forwarded packet %q header: %w", msgType, wErr)
	}

	chunkArr, ok := chunkBufPool.Get().(*[chunkBufSize]byte)
	if !ok || chunkArr == nil {
		chunkArr = new([chunkBufSize]byte)
	}
	defer chunkBufPool.Put(chunkArr)
	buf := chunkArr[:]

	rem := int(length - packetMinLength)
	for rem > 0 {
		n, readErr := c.r.Read(buf[:min(rem, len(buf))])
		if n > 0 {
			if _, wErr := dst.w.Write(buf[:n]); wErr != nil {
				return msgType, 0, fmt.Errorf("write forwarded packet %q payload: %w", msgType, wErr)
			}
			rem -= n
		}
		if rem == 0 {
			break
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return msgType, 0, fmt.Errorf("read forwarded packet %q payload: %w", msgType, io.ErrUnexpectedEOF)
			}
			return msgType, 0, fmt.Errorf("read forwarded packet %q payload: %w", msgType, readErr)
		}
	}
	return msgType, 0, nil
}

// WriteRaw writes pre-encoded bytes directly into the outgoing buffer.
func (c *Conn) WriteRaw(raw []byte) error {
	if len(raw) == 0 {
		return nil
	}
	if _, err := c.w.Write(raw); err != nil {
		return fmt.Errorf("write raw wire bytes: %w", err)
	}
	return nil
}

// WritePacket writes a standard PostgreSQL v3 packet to the buffer.
// Call Flush to transmit buffered bytes over the socket.
func (c *Conn) WritePacket(msgType byte, payload []byte) error {
	payloadLen := len(payload)
	if payloadLen < 0 || payloadLen > MaxPacketSize-packetMinLength {
		return fmt.Errorf("%w: outgoing packet %q payload %d exceeds %d", ErrPacketTooLarge, msgType, payloadLen, MaxPacketSize-packetMinLength)
	}

	c.writeHdr[0] = msgType
	binary.BigEndian.PutUint32(c.writeHdr[1:5], uint32(payloadLen+packetMinLength))
	if _, err := c.w.Write(c.writeHdr[:]); err != nil {
		return fmt.Errorf("write packet %q header: %w", msgType, err)
	}
	if payloadLen == 0 {
		return nil
	}
	if _, err := c.w.Write(payload); err != nil {
		return fmt.Errorf("write packet %q payload: %w", msgType, err)
	}
	return nil
}

// WriteStartup writes a PostgreSQL v3.0 StartupMessage packet with user and
// database parameters to the buffer. Call Flush to transmit it.
func (c *Conn) WriteStartup(user, database string) error {
	if strings.IndexByte(user, 0) >= 0 {
		return fmt.Errorf("%w: startup user must not contain NUL byte", ErrProtocol)
	}
	if strings.IndexByte(database, 0) >= 0 {
		return fmt.Errorf("%w: startup database must not contain NUL byte", ErrProtocol)
	}
	// Guard individual lengths before summing to prevent overflow on 32-bit targets.
	if len(user) > MaxPacketSize || len(database) > MaxPacketSize {
		return fmt.Errorf("%w: startup field exceeds %d", ErrPacketTooLarge, MaxPacketSize-startupMinLength)
	}
	// "user\0" + user + "\0database\0" + database + "\0\0" = 17 fixed bytes.
	const fixedLen = 5 + 10 + 2
	bodyLen := fixedLen + len(user) + len(database)
	if bodyLen < 0 || bodyLen > MaxPacketSize-startupMinLength {
		return fmt.Errorf("%w: startup packet body %d exceeds %d", ErrPacketTooLarge, bodyLen, MaxPacketSize-startupMinLength)
	}

	var hdr [startupMinLength]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(bodyLen+startupMinLength))
	binary.BigEndian.PutUint32(hdr[4:8], ProtocolVersion3)
	if _, err := c.w.Write(hdr[:]); err != nil {
		return fmt.Errorf("write startup header: %w", err)
	}

	var stack [256]byte
	var body []byte
	if bodyLen <= len(stack) {
		body = stack[:0]
	} else {
		body = make([]byte, 0, bodyLen)
	}
	body = append(body, "user\x00"...)
	body = append(body, user...)
	body = append(body, "\x00database\x00"...)
	body = append(body, database...)
	body = append(body, 0, 0)
	if _, err := c.w.Write(body); err != nil {
		return fmt.Errorf("write startup body: %w", err)
	}
	return nil
}

// WriteSSLReject replies with a single 'N' byte to decline TLS negotiation.
func (c *Conn) WriteSSLReject() error {
	if err := c.w.WriteByte('N'); err != nil {
		return fmt.Errorf("write SSL reject: %w", err)
	}
	return nil
}

// WriteAuthOK writes an AuthenticationOk ('R', code 0) packet.
func (c *Conn) WriteAuthOK() error {
	var ok [4]byte
	return c.WritePacket(MsgAuth, ok[:])
}

// WriteBackendKeyData writes a BackendKeyData ('K') packet.
func (c *Conn) WriteBackendKeyData(processID, secretKey uint32) error {
	var payload [8]byte
	binary.BigEndian.PutUint32(payload[0:4], processID)
	binary.BigEndian.PutUint32(payload[4:8], secretKey)
	return c.WritePacket(MsgBackendKeyData, payload[:])
}

// WriteReadyForQuery writes a ReadyForQuery ('Z') packet with status 'I', 'T', or 'E'.
func (c *Conn) WriteReadyForQuery(status byte) error {
	if !isValidTxStatus(status) {
		return fmt.Errorf("%w: invalid ReadyForQuery status %q", ErrProtocol, status)
	}
	var payload [1]byte
	payload[0] = status
	return c.WritePacket(MsgReadyForQuery, payload[:])
}

// WriteError writes a PostgreSQL ErrorResponse ('E') packet with severity,
// SQLSTATE code, and human-readable message fields. Any embedded NUL bytes are
// sanitized so untrusted values cannot inject spoofed protocol fields.
func (c *Conn) WriteError(severity, code, message string) error {
	severity = sanitizeNUL(severity)
	code = sanitizeNUL(code)
	message = sanitizeNUL(message)

	if len(severity) > MaxPacketSize || len(code) > MaxPacketSize || len(message) > MaxPacketSize {
		return fmt.Errorf("%w: error packet field exceeds %d", ErrPacketTooLarge, MaxPacketSize-packetMinLength)
	}
	// Size covers four type(1)+value+NUL(1) fields plus the final NUL byte.
	size := (1 + len(severity) + 1) + (1 + len(severity) + 1) + (1 + len(code) + 1) + (1 + len(message) + 1) + 1
	if size < 0 || size > MaxPacketSize-packetMinLength {
		return fmt.Errorf("%w: error packet payload %d exceeds %d", ErrPacketTooLarge, size, MaxPacketSize-packetMinLength)
	}
	var stack [256]byte
	var buf []byte
	if size <= len(stack) {
		buf = stack[:0]
	} else {
		buf = make([]byte, 0, size)
	}
	buf = appendErrorField(buf, 'S', severity)
	buf = appendErrorField(buf, 'V', severity)
	buf = appendErrorField(buf, 'C', code)
	buf = appendErrorField(buf, 'M', message)
	buf = append(buf, 0)
	return c.WritePacket(MsgErrorResponse, buf)
}

// WriteErrorAndReady writes an ErrorResponse ('E') immediately followed by a
// ReadyForQuery ('Z') packet so clients like psql never hang waiting.
func (c *Conn) WriteErrorAndReady(severity, code, message string, status byte) error {
	if err := c.WriteError(severity, code, message); err != nil {
		return err
	}
	return c.WriteReadyForQuery(status)
}

// Buffered returns the number of unread bytes currently buffered from the socket.
func (c *Conn) Buffered() int {
	return c.r.Buffered()
}

// Flush transmits all buffered outgoing bytes to the underlying net.Conn.
func (c *Conn) Flush() error {
	if err := c.w.Flush(); err != nil {
		return fmt.Errorf("flush wire buffer: %w", err)
	}
	return nil
}

// Close closes the underlying net.Conn.
func (c *Conn) Close() error {
	if err := c.raw.Close(); err != nil {
		return fmt.Errorf("close wire conn: %w", err)
	}
	return nil
}

// QuerySQL returns the SQL text from a Simple Query ('Q') payload without its
// trailing NUL terminator.
func QuerySQL(payload []byte) string {
	return string(bytes.TrimSuffix(payload, []byte{0}))
}

// ReadyStatus extracts and validates the transaction status byte from a
// ReadyForQuery ('Z') payload.
func ReadyStatus(payload []byte) (status byte, ok bool) {
	if len(payload) != 1 || !isValidTxStatus(payload[0]) {
		return 0, false
	}
	return payload[0], true
}

// ErrorMessage formats the severity, SQLSTATE code, and message fields from a
// PostgreSQL ErrorResponse ('E') payload for logging or error reporting.
func ErrorMessage(payload []byte) string {
	var severity, code, message string
	pos := 0
	for pos < len(payload) {
		fieldType := payload[pos]
		if fieldType == 0 {
			break
		}
		pos++
		end := bytes.IndexByte(payload[pos:], 0)
		if end < 0 {
			break
		}
		val := string(payload[pos : pos+end])
		pos += end + 1
		switch fieldType {
		case 'S':
			severity = val
		case 'C':
			code = val
		case 'M':
			message = val
		}
	}
	if message == "" {
		return "unknown postgres error"
	}
	if severity != "" && code != "" {
		return fmt.Sprintf("%s (%s): %s", severity, code, message)
	}
	if code != "" {
		return fmt.Sprintf("(%s): %s", code, message)
	}
	return message
}

func isValidTxStatus(status byte) bool {
	return status == TxIdle || status == TxActive || status == TxFailed
}

func appendErrorField(buf []byte, fieldType byte, value string) []byte {
	buf = append(buf, fieldType)
	buf = append(buf, value...)
	return append(buf, 0)
}

func sanitizeNUL(s string) string {
	if strings.IndexByte(s, 0) < 0 {
		return s
	}
	return strings.ReplaceAll(s, "\x00", " ")
}

func (c *Conn) peekPacketHeader() (msgType byte, length uint32, err error) {
	hdr, err := c.r.Peek(5)
	if err != nil {
		if len(hdr) == 0 && errors.Is(err, io.EOF) {
			return 0, 0, io.EOF
		}
		if errors.Is(err, io.EOF) {
			return 0, 0, fmt.Errorf("read packet header: %w", io.ErrUnexpectedEOF)
		}
		return 0, 0, fmt.Errorf("read packet header: %w", err)
	}

	msgType = hdr[0]
	length = binary.BigEndian.Uint32(hdr[1:5])
	if length < packetMinLength {
		return 0, 0, fmt.Errorf("%w: packet %q length %d is smaller than %d", ErrProtocol, msgType, length, packetMinLength)
	}
	if length > MaxPacketSize {
		return 0, 0, fmt.Errorf("%w: packet %q length %d exceeds %d", ErrPacketTooLarge, msgType, length, MaxPacketSize)
	}
	return msgType, length, nil
}

func isCopyResponse(msgType byte) bool {
	return msgType == MsgCopyInResponse || msgType == MsgCopyOutResponse || msgType == MsgCopyBothResponse
}

func (c *Conn) readBoundedInto(n int) ([]byte, error) {
	if n == 0 {
		return nil, nil
	}
	if n <= fastReadLimit {
		var buf []byte
		if cap(c.readBuf) >= n {
			buf = c.readBuf[:n]
		} else {
			buf = make([]byte, n)
			c.readBuf = buf
		}
		if _, err := io.ReadFull(c.r, buf); err != nil {
			return nil, err
		}
		return buf, nil
	}

	buf := c.readBuf[:0]
	if cap(buf) < fastReadLimit {
		buf = make([]byte, 0, fastReadLimit)
	}
	for len(buf) < n {
		remaining := n - len(buf)
		chunk := min(remaining, max(cap(buf), fastReadLimit))
		start := len(buf)
		if cap(buf)-start < chunk {
			grown := make([]byte, start, min(n, max(cap(buf)*2, start+chunk)))
			copy(grown, buf)
			buf = grown
		}
		buf = buf[:start+chunk]
		if _, err := io.ReadFull(c.r, buf[start:]); err != nil {
			return nil, err
		}
	}
	if cap(buf) <= fastReadLimit {
		c.readBuf = buf
	} else {
		c.readBuf = nil
	}
	return buf, nil
}

// readBounded reads exactly n bytes without up-front large allocations.
// Normal packets (<= 64 KiB) use a single exact allocation; larger claims grow
// in doubling chunks only as bytes actually arrive on the socket.
func readBounded(r io.Reader, n int) ([]byte, error) {
	if n == 0 {
		return nil, nil
	}
	if n <= fastReadLimit {
		buf := make([]byte, n)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return buf, nil
	}

	buf := make([]byte, 0, fastReadLimit)
	for len(buf) < n {
		remaining := n - len(buf)
		chunk := min(remaining, max(cap(buf), fastReadLimit))
		start := len(buf)
		if cap(buf)-start < chunk {
			grown := make([]byte, start, min(n, max(cap(buf)*2, start+chunk)))
			copy(grown, buf)
			buf = grown
		}
		buf = buf[:start+chunk]
		if _, err := io.ReadFull(r, buf[start:]); err != nil {
			return nil, err
		}
	}
	return buf, nil
}

// parseStartupParams strictly parses NUL-terminated key/value pairs ending with
// an explicit extra NUL byte.
func parseStartupParams(body []byte) (map[string]string, error) {
	if len(body) == 0 {
		return nil, fmt.Errorf("%w: startup message missing terminating NUL", ErrProtocol)
	}

	params := make(map[string]string)
	pos := 0
	for pos < len(body) {
		if body[pos] == 0 {
			if pos != len(body)-1 {
				return nil, fmt.Errorf("%w: trailing bytes after startup terminator", ErrProtocol)
			}
			return params, nil
		}

		keyRel := bytes.IndexByte(body[pos:], 0)
		if keyRel < 0 {
			return nil, fmt.Errorf("%w: unterminated startup parameter key", ErrProtocol)
		}
		key := string(body[pos : pos+keyRel])
		if key == "" {
			return nil, fmt.Errorf("%w: empty startup parameter key", ErrProtocol)
		}
		pos += keyRel + 1

		if pos >= len(body) {
			return nil, fmt.Errorf("%w: startup parameter %q missing value", ErrProtocol, key)
		}
		valRel := bytes.IndexByte(body[pos:], 0)
		if valRel < 0 {
			return nil, fmt.Errorf("%w: unterminated startup parameter value for %q", ErrProtocol, key)
		}
		val := string(body[pos : pos+valRel])
		pos += valRel + 1
		if len(params) >= maxStartupParams {
			return nil, fmt.Errorf("%w: startup message exceeds %d parameters", ErrProtocol, maxStartupParams)
		}
		params[key] = val
	}

	return nil, fmt.Errorf("%w: startup message missing terminating NUL", ErrProtocol)
}
