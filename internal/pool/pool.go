// Package pool manages a fixed-size pool of authenticated PostgreSQL backend
// connections using cache-padded atomic slots, LIFO reuse, and FIFO handoff.
package pool

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"pgshare/internal/pgwire"
)

const (
	defaultDialTimeout = 5 * time.Second
	defaultKeepAlive   = 30 * time.Second
	maxPoolSize        = 10000
	maxSliceOwnership  = 32
	maxInitialCap      = 64
	msgNoticeResponse  = 'N'
)

// Atomic slot state transitions guarantee at most MaxSize live backends.
const (
	slotEmpty uint32 = iota
	slotIdle
	slotInUse
	slotReturning
	slotDialing
	slotClosed
)

// Sentinel errors returned by Pool operations.
var (
	ErrPoolClosed  = errors.New("connection pool is closed")
	ErrPoolTimeout = errors.New("timed out waiting for a pooled connection")
)

// DialFunc opens a TCP (or in-memory test) connection to addr.
type DialFunc func(ctx context.Context, addr string) (net.Conn, error)

// Options configures a Pool.
type Options struct {
	Addr        string
	User        string
	Database    string
	MaxSize     int
	DialTimeout time.Duration
	WaitTimeout time.Duration
	Dial        DialFunc
	Logger      *slog.Logger
}

type waitResult struct {
	conn     *pgwire.Conn
	slotIdx  int
	dialSlot bool
	closed   bool
}

type borrowWaiter struct {
	ch     chan waitResult
	prev   *borrowWaiter
	next   *borrowWaiter
	active bool
}

type dirtySlot struct {
	idx  int
	conn *pgwire.Conn
}

// poolSlot is padded to one 64-byte cache line to avoid false sharing.
type poolSlot struct {
	state atomic.Uint32
	conn  atomic.Pointer[pgwire.Conn]
	_     [48]byte
}

// Pool holds up to MaxSize reusable, authenticated PostgreSQL connections.
type Pool struct {
	opts         Options
	logger       *slog.Logger
	dial         DialFunc
	savedParams  []pgwire.Packet
	slots        []poolSlot
	useMap       bool
	slotIndexMu  sync.RWMutex
	connSlot     map[*pgwire.Conn]int
	closed       atomic.Bool
	closedCh     chan struct{}
	waitersCount atomic.Int64
	waitMu       sync.Mutex
	waitHead     *borrowWaiter
	waitTail     *borrowWaiter
	waiterPool   sync.Pool
	timerPool    sync.Pool
}

// New creates a Pool and warms it up by dialing and authenticating 1 real
// PostgreSQL connection immediately to verify credentials and save
// ParameterStatus ('S') packets before any client connects.
func New(ctx context.Context, opts *Options) (*Pool, error) {
	if opts == nil {
		return nil, errors.New("pool options must not be nil")
	}
	if opts.MaxSize < 1 {
		return nil, fmt.Errorf("pool max size must be >= 1, got %d", opts.MaxSize)
	}
	if opts.MaxSize > maxPoolSize {
		return nil, fmt.Errorf("pool max size must be <= %d, got %d", maxPoolSize, opts.MaxSize)
	}
	if opts.Addr == "" {
		return nil, errors.New("pool postgres address must not be empty")
	}
	if opts.User == "" {
		return nil, errors.New("pool postgres user must not be empty")
	}
	if opts.Database == "" {
		return nil, errors.New("pool postgres database must not be empty")
	}

	cfg := *opts
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = defaultDialTimeout
	}
	dialFn := cfg.Dial
	if dialFn == nil {
		dialFn = func(dialCtx context.Context, addr string) (net.Conn, error) {
			dialer := net.Dialer{Timeout: cfg.DialTimeout, KeepAlive: defaultKeepAlive}
			return dialer.DialContext(dialCtx, "tcp", addr)
		}
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	p := &Pool{
		opts:     cfg,
		logger:   logger,
		dial:     dialFn,
		slots:    make([]poolSlot, cfg.MaxSize),
		useMap:   cfg.MaxSize > maxSliceOwnership,
		closedCh: make(chan struct{}),
	}
	p.waiterPool = sync.Pool{
		New: func() any {
			return &borrowWaiter{ch: make(chan waitResult, 1)}
		},
	}
	if p.useMap {
		p.connSlot = make(map[*pgwire.Conn]int, min(cfg.MaxSize, maxInitialCap))
	}

	p.slots[0].state.Store(slotDialing)
	conn, params, err := p.dialAndHandshake(ctx, true)
	if err != nil {
		p.closed.Store(true)
		close(p.closedCh)
		p.slots[0].state.Store(slotClosed)
		return nil, fmt.Errorf("pool warm-up failed: %w", err)
	}

	p.savedParams = params
	p.setSlotConn(0, conn)
	p.slots[0].state.Store(slotIdle)
	return p, nil
}

// Borrow returns an idle PostgreSQL connection, dials a new one if capacity
// remains, or blocks until one is handed off, timeout/ctx expires, or Close runs.
func (p *Pool) Borrow(ctx context.Context) (*pgwire.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, formatContextErr(err)
	}
	if p.closed.Load() {
		return nil, ErrPoolClosed
	}

	// Lock-free fast path: claim an idle or empty atomic slot when no waiters exist.
	if p.waitersCount.Load() == 0 {
		if idx, conn, ok := p.tryClaimSlot(); ok {
			if conn != nil {
				return conn, nil
			}
			return p.dialForSlot(ctx, idx)
		}
	}

	// Saturated path: enqueue a pooled O(1) FIFO waiter with Dekker re-check.
	w := p.getWaiter()
	p.waitMu.Lock()
	if p.closed.Load() {
		p.waitMu.Unlock()
		p.waiterPool.Put(w)
		return nil, ErrPoolClosed
	}
	p.enqueueWaiterLocked(w)
	idx, conn, ok, dirty := p.tryClaimSlotLocked()
	if ok {
		p.removeWaiterLocked(w)
		p.waitMu.Unlock()
		p.waiterPool.Put(w)
		p.closeDirtySlots(dirty)
		if conn != nil {
			return conn, nil
		}
		return p.dialForSlot(ctx, idx)
	}
	p.waitMu.Unlock()
	p.closeDirtySlots(dirty)

	var timeoutCh <-chan time.Time
	if p.opts.WaitTimeout > 0 {
		timer := p.getTimer(p.opts.WaitTimeout)
		defer p.putTimer(timer)
		timeoutCh = timer.C
	}

	select {
	case res := <-w.ch:
		p.waiterPool.Put(w)
		if res.closed {
			return nil, ErrPoolClosed
		}
		if res.dialSlot {
			return p.dialForSlot(ctx, res.slotIdx)
		}
		return res.conn, nil
	case <-timeoutCh:
		p.cancelWaiter(w)
		return nil, fmt.Errorf("%w: wait timeout %s", ErrPoolTimeout, p.opts.WaitTimeout)
	case <-ctx.Done():
		p.cancelWaiter(w)
		return nil, formatContextErr(ctx.Err())
	}
}

// Return places a healthy, idle PostgreSQL connection back into its slot or
// hands it directly to the oldest waiting borrower. Duplicate or foreign
// connections are ignored safely.
func (p *Pool) Return(conn *pgwire.Conn) {
	if conn == nil {
		return
	}
	idx := p.findSlot(conn)
	if idx < 0 {
		return
	}
	slot := &p.slots[idx]
	if !slot.state.CompareAndSwap(slotInUse, slotReturning) {
		return
	}

	if p.closed.Load() {
		p.detachSlotConn(idx, conn)
		slot.state.Store(slotClosed)
		p.terminateAndLog(conn)
		return
	}
	if conn.Buffered() > 0 {
		p.detachSlotConn(idx, conn)
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			p.logger.Debug("close dirty backend on return failed", slog.Any("error", err))
		}
		conn.Release()
		p.releaseEmptySlot(idx)
		return
	}

	if p.handoffIfWaiter(idx, conn) {
		return
	}

	slot.state.Store(slotIdle)
	// Reload slot.conn after any re-claim CAS to avoid ABA on a reused slot.
	if p.closed.Load() && slot.state.CompareAndSwap(slotIdle, slotClosed) {
		if cur := slot.conn.Load(); cur != nil {
			p.detachSlotConn(idx, cur)
			p.terminateAndLog(cur)
		}
		return
	}
	if p.waitersCount.Load() > 0 && slot.state.CompareAndSwap(slotIdle, slotReturning) {
		cur := slot.conn.Load()
		if cur == nil {
			p.releaseEmptySlot(idx)
			return
		}
		if p.closed.Load() {
			p.detachSlotConn(idx, cur)
			slot.state.Store(slotClosed)
			p.terminateAndLog(cur)
			return
		}
		if cur.Buffered() > 0 {
			p.detachSlotConn(idx, cur)
			if err := cur.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				p.logger.Debug("close dirty backend on return failed", slog.Any("error", err))
			}
			cur.Release()
			p.releaseEmptySlot(idx)
			return
		}
		if p.handoffIfWaiter(idx, cur) {
			return
		}
		slot.state.Store(slotIdle)
		if p.closed.Load() && slot.state.CompareAndSwap(slotIdle, slotClosed) {
			if latest := slot.conn.Load(); latest != nil {
				p.detachSlotConn(idx, latest)
				p.terminateAndLog(latest)
			}
		}
	}
}

// Discard closes a broken or mid-transaction backend connection without
// sending Terminate ('X') *before* releasing or handing off its slot.
// Duplicate or foreign connections are ignored safely.
func (p *Pool) Discard(conn *pgwire.Conn) {
	if conn == nil {
		return
	}
	idx := p.findSlot(conn)
	if idx < 0 {
		return
	}
	if !p.slots[idx].state.CompareAndSwap(slotInUse, slotReturning) {
		return
	}
	p.detachSlotConn(idx, conn)

	if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		p.logger.Debug("discard backend close failed", slog.Any("error", err))
	}
	conn.Release()
	p.releaseEmptySlot(idx)
}

// SavedParams returns a deep copy of the ParameterStatus ('S') packets
// captured during startup warm-up.
func (p *Pool) SavedParams() []pgwire.Packet {
	out := make([]pgwire.Packet, len(p.savedParams))
	for i, pkt := range p.savedParams {
		payload := make([]byte, len(pkt.Payload))
		copy(payload, pkt.Payload)
		out[i] = pgwire.Packet{
			Type:    pkt.Type,
			Payload: payload,
		}
	}
	return out
}

// Close marks the pool closed, cancels in-flight dials, unblocks waiting
// borrowers, and politely terminates all idle connections. Close is idempotent.
func (p *Pool) Close() error {
	if !p.closed.CompareAndSwap(false, true) {
		return nil
	}
	close(p.closedCh)

	p.waitMu.Lock()
	for w := p.waitHead; w != nil; {
		next := w.next
		w.prev = nil
		w.next = nil
		w.active = false
		w.ch <- waitResult{closed: true}
		w = next
	}
	p.waitHead = nil
	p.waitTail = nil
	p.waitersCount.Store(0)
	p.waitMu.Unlock()

	var toClose []*pgwire.Conn
	for i := range p.slots {
		slot := &p.slots[i]
		if slot.state.CompareAndSwap(slotIdle, slotClosed) {
			if c := slot.conn.Load(); c != nil {
				p.detachSlotConn(i, c)
				toClose = append(toClose, c)
			}
		} else {
			slot.state.CompareAndSwap(slotEmpty, slotClosed)
		}
	}

	var firstErr error
	for _, conn := range toClose {
		if err := p.terminateBackend(conn); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// Slot ownership, waiter handoff, and pool recycling helpers.
func (p *Pool) setSlotConn(idx int, conn *pgwire.Conn) {
	p.slots[idx].conn.Store(conn)
	if p.useMap {
		p.slotIndexMu.Lock()
		p.connSlot[conn] = idx
		p.slotIndexMu.Unlock()
	}
}

func (p *Pool) detachSlotConn(idx int, conn *pgwire.Conn) {
	p.slots[idx].conn.Store(nil)
	if p.useMap {
		p.slotIndexMu.Lock()
		delete(p.connSlot, conn)
		p.slotIndexMu.Unlock()
	}
}

func (p *Pool) findSlot(conn *pgwire.Conn) int {
	if p.useMap {
		p.slotIndexMu.RLock()
		idx, ok := p.connSlot[conn]
		p.slotIndexMu.RUnlock()
		if !ok {
			return -1
		}
		return idx
	}
	for i := range p.slots {
		if p.slots[i].conn.Load() == conn {
			return i
		}
	}
	return -1
}

func (p *Pool) tryClaimSlot() (idx int, conn *pgwire.Conn, ok bool) {
	firstEmpty := -1
	for i := range p.slots {
		slot := &p.slots[i]
		state := slot.state.Load()
		if state == slotIdle && slot.state.CompareAndSwap(slotIdle, slotInUse) {
			c := slot.conn.Load()
			if c != nil && c.Buffered() > 0 {
				p.detachSlotConn(i, c)
				if err := c.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
					p.logger.Debug("close dirty idle backend failed", slog.Any("error", err))
				}
				c.Release()
				p.releaseEmptySlot(i)
				continue
			}
			return i, c, true
		}
		if state == slotEmpty && firstEmpty < 0 {
			firstEmpty = i
		}
	}
	if firstEmpty >= 0 {
		for i := firstEmpty; i < len(p.slots); i++ {
			slot := &p.slots[i]
			if slot.state.Load() == slotEmpty && slot.state.CompareAndSwap(slotEmpty, slotDialing) {
				return i, nil, true
			}
		}
	}
	return -1, nil, false
}

func (p *Pool) tryClaimSlotLocked() (idx int, conn *pgwire.Conn, ok bool, dirty []dirtySlot) {
	firstEmpty := -1
	for i := range p.slots {
		slot := &p.slots[i]
		state := slot.state.Load()
		if state == slotIdle && slot.state.CompareAndSwap(slotIdle, slotInUse) {
			c := slot.conn.Load()
			if c != nil && c.Buffered() > 0 {
				p.detachSlotConn(i, c)
				dirty = append(dirty, dirtySlot{idx: i, conn: c})
				continue
			}
			return i, c, true, dirty
		}
		if state == slotEmpty && firstEmpty < 0 {
			firstEmpty = i
		}
	}
	if firstEmpty >= 0 {
		for i := firstEmpty; i < len(p.slots); i++ {
			slot := &p.slots[i]
			if slot.state.Load() == slotEmpty && slot.state.CompareAndSwap(slotEmpty, slotDialing) {
				return i, nil, true, dirty
			}
		}
	}
	return -1, nil, false, dirty
}

func (p *Pool) closeDirtySlots(dirty []dirtySlot) {
	for _, d := range dirty {
		if err := d.conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			p.logger.Debug("close dirty idle backend failed", slog.Any("error", err))
		}
		d.conn.Release()
		p.releaseEmptySlot(d.idx)
	}
}

func (p *Pool) handoffIfWaiter(idx int, conn *pgwire.Conn) bool {
	if p.waitersCount.Load() == 0 {
		return false
	}
	p.waitMu.Lock()
	if !p.closed.Load() {
		if w := p.popWaiterLocked(); w != nil {
			p.slots[idx].state.Store(slotInUse)
			w.ch <- waitResult{conn: conn}
			p.waitMu.Unlock()
			return true
		}
	}
	p.waitMu.Unlock()
	return false
}

func (p *Pool) releaseEmptySlot(idx int) {
	slot := &p.slots[idx]
	if p.closed.Load() {
		slot.state.Store(slotClosed)
		return
	}
	if p.handoffDialSlotIfWaiter(idx) {
		return
	}
	slot.state.Store(slotEmpty)
	if p.closed.Load() {
		slot.state.CompareAndSwap(slotEmpty, slotClosed)
		return
	}
	if p.waitersCount.Load() > 0 && slot.state.CompareAndSwap(slotEmpty, slotReturning) {
		if p.handoffDialSlotIfWaiter(idx) {
			return
		}
		if p.closed.Load() {
			slot.state.Store(slotClosed)
		} else {
			slot.state.Store(slotEmpty)
			if p.closed.Load() {
				slot.state.CompareAndSwap(slotEmpty, slotClosed)
			}
		}
	}
}

func (p *Pool) handoffDialSlotIfWaiter(idx int) bool {
	if p.waitersCount.Load() == 0 {
		return false
	}
	p.waitMu.Lock()
	if !p.closed.Load() {
		if w := p.popWaiterLocked(); w != nil {
			p.slots[idx].state.Store(slotDialing)
			w.ch <- waitResult{dialSlot: true, slotIdx: idx}
			p.waitMu.Unlock()
			return true
		}
	}
	p.waitMu.Unlock()
	return false
}

func (p *Pool) getWaiter() *borrowWaiter {
	if w, ok := p.waiterPool.Get().(*borrowWaiter); ok && w != nil {
		return w
	}
	return &borrowWaiter{ch: make(chan waitResult, 1)}
}

func (p *Pool) getTimer(d time.Duration) *time.Timer {
	if t, ok := p.timerPool.Get().(*time.Timer); ok && t != nil {
		t.Reset(d)
		return t
	}
	return time.NewTimer(d)
}

func (p *Pool) putTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	p.timerPool.Put(t)
}

func (p *Pool) enqueueWaiterLocked(w *borrowWaiter) {
	w.prev = p.waitTail
	w.next = nil
	w.active = true
	if p.waitTail != nil {
		p.waitTail.next = w
	} else {
		p.waitHead = w
	}
	p.waitTail = w
	p.waitersCount.Add(1)
}

func (p *Pool) popWaiterLocked() *borrowWaiter {
	w := p.waitHead
	if w == nil {
		return nil
	}
	p.waitHead = w.next
	if p.waitHead != nil {
		p.waitHead.prev = nil
	} else {
		p.waitTail = nil
	}
	w.prev = nil
	w.next = nil
	w.active = false
	p.waitersCount.Add(-1)
	return w
}

func (p *Pool) removeWaiterLocked(w *borrowWaiter) {
	if !w.active {
		return
	}
	if w.prev != nil {
		w.prev.next = w.next
	} else {
		p.waitHead = w.next
	}
	if w.next != nil {
		w.next.prev = w.prev
	} else {
		p.waitTail = w.prev
	}
	w.prev = nil
	w.next = nil
	w.active = false
	p.waitersCount.Add(-1)
}

func (p *Pool) cancelWaiter(w *borrowWaiter) {
	p.waitMu.Lock()
	if w.active {
		p.removeWaiterLocked(w)
		p.waitMu.Unlock()
		p.waiterPool.Put(w)
		return
	}
	p.waitMu.Unlock()

	// A producer already dequeued w and is sending an orphaned handoff.
	res := <-w.ch
	p.waiterPool.Put(w)
	if res.conn != nil {
		p.Return(res.conn)
	} else if res.dialSlot {
		p.releaseEmptySlot(res.slotIdx)
	}
}

func (p *Pool) dialForSlot(ctx context.Context, idx int) (*pgwire.Conn, error) {
	if p.closed.Load() {
		p.releaseEmptySlot(idx)
		return nil, ErrPoolClosed
	}
	conn, _, err := p.dialAndHandshake(ctx, false)
	if err != nil {
		p.releaseEmptySlot(idx)
		if p.closed.Load() {
			return nil, ErrPoolClosed
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, formatContextErr(ctxErr)
		}
		return nil, err
	}
	if p.closed.Load() {
		p.slots[idx].state.Store(slotClosed)
		p.terminateAndLog(conn)
		return nil, ErrPoolClosed
	}
	p.setSlotConn(idx, conn)
	p.slots[idx].state.Store(slotInUse)
	return conn, nil
}

func (p *Pool) closeOnError(conn *pgwire.Conn) {
	if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		p.logger.Debug("close backend on error failed", slog.Any("error", err))
	}
	conn.Release()
}

func (p *Pool) terminateAndLog(conn *pgwire.Conn) {
	if err := p.terminateBackend(conn); err != nil {
		p.logger.Debug("terminate backend failed", slog.Any("error", err))
	}
}

func (p *Pool) terminateBackend(conn *pgwire.Conn) error {
	if err := conn.WritePacket(pgwire.MsgTerminate, nil); err == nil {
		if flushErr := conn.Flush(); flushErr != nil && !errors.Is(flushErr, net.ErrClosed) {
			p.logger.Debug("flush backend terminate failed", slog.Any("error", flushErr))
		}
	}
	err := conn.Close()
	conn.Release()
	if err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

func formatContextErr(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %w", ErrPoolTimeout, err)
	}
	return fmt.Errorf("borrow connection canceled: %w", err)
}

func (p *Pool) dialAndHandshake(ctx context.Context, captureParams bool) (*pgwire.Conn, []pgwire.Packet, error) {
	dialCtx, cancel := context.WithTimeout(ctx, p.opts.DialTimeout)
	defer cancel()

	// Cancel in-flight dial/handshake immediately when Close closes closedCh.
	dialDone := make(chan struct{})
	closeWatcherDone := make(chan struct{})
	go func() {
		defer close(closeWatcherDone)
		select {
		case <-p.closedCh:
			cancel()
		case <-dialDone:
		}
	}()
	defer func() {
		close(dialDone)
		<-closeWatcherDone
	}()

	raw, err := p.dial(dialCtx, p.opts.Addr)
	if err != nil {
		return nil, nil, fmt.Errorf("dial postgres %s: %w", p.opts.Addr, err)
	}

	if deadline, ok := dialCtx.Deadline(); ok {
		if dlErr := raw.SetDeadline(deadline); dlErr != nil && !errors.Is(dlErr, net.ErrClosed) {
			p.logger.LogAttrs(dialCtx, slog.LevelDebug, "set backend handshake deadline failed", slog.Any("error", dlErr))
		}
	}

	handshakeDone := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-dialCtx.Done():
			if dlErr := raw.SetDeadline(time.Now()); dlErr != nil && !errors.Is(dlErr, net.ErrClosed) {
				p.logger.LogAttrs(dialCtx, slog.LevelDebug, "abort backend handshake deadline failed", slog.Any("error", dlErr))
			}
		case <-handshakeDone:
		}
	}()
	finishWatcher := func() {
		close(handshakeDone)
		<-watcherDone
	}

	conn := pgwire.NewConn(raw)
	if err = conn.WriteStartup(p.opts.User, p.opts.Database); err != nil {
		finishWatcher()
		p.closeOnError(conn)
		return nil, nil, fmt.Errorf("write backend startup: %w", err)
	}
	if err = conn.Flush(); err != nil {
		finishWatcher()
		p.closeOnError(conn)
		return nil, nil, fmt.Errorf("flush backend startup: %w", err)
	}

	var params []pgwire.Packet
	for {
		pkt, readErr := conn.ReadPacket()
		if readErr != nil {
			finishWatcher()
			p.closeOnError(conn)
			return nil, nil, fmt.Errorf("read backend startup reply: %w", readErr)
		}

		switch pkt.Type {
		case pgwire.MsgAuth:
			if len(pkt.Payload) < 4 {
				finishWatcher()
				p.closeOnError(conn)
				return nil, nil, fmt.Errorf("%w: short auth packet (%d bytes)", pgwire.ErrProtocol, len(pkt.Payload))
			}
			authCode := binary.BigEndian.Uint32(pkt.Payload[:4])
			if authCode != 0 {
				finishWatcher()
				p.closeOnError(conn)
				return nil, nil, fmt.Errorf("%w: unsupported postgres auth method %d (pgshare requires trust auth)", pgwire.ErrProtocol, authCode)
			}

		case pgwire.MsgParameterStatus:
			if captureParams {
				cloned := make([]byte, len(pkt.Payload))
				copy(cloned, pkt.Payload)
				params = append(params, pgwire.Packet{
					Type:    pkt.Type,
					Payload: cloned,
				})
			}

		case pgwire.MsgBackendKeyData, msgNoticeResponse:

		case pgwire.MsgErrorResponse:
			finishWatcher()
			p.closeOnError(conn)
			return nil, nil, fmt.Errorf("postgres rejected startup: %s", pgwire.ErrorMessage(pkt.Payload))

		case pgwire.MsgReadyForQuery:
			status, ok := pgwire.ReadyStatus(pkt.Payload)
			if !ok || status != pgwire.TxIdle {
				finishWatcher()
				p.closeOnError(conn)
				return nil, nil, fmt.Errorf("%w: expected ReadyForQuery 'I' after startup, got %q", pgwire.ErrProtocol, pkt.Payload)
			}
			finishWatcher()
			if dlErr := raw.SetDeadline(time.Time{}); dlErr != nil && !errors.Is(dlErr, net.ErrClosed) {
				p.closeOnError(conn)
				return nil, nil, fmt.Errorf("clear backend handshake deadline: %w", dlErr)
			}
			return conn, params, nil

		default:
			finishWatcher()
			p.closeOnError(conn)
			return nil, nil, fmt.Errorf("%w: unexpected startup packet type %q", pgwire.ErrProtocol, pkt.Type)
		}
	}
}
