package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"time"

	"pgshare/internal/pgwire"
	"pgshare/internal/pool"
)

func remoteAddrString(conn net.Conn) string {
	if addr := conn.RemoteAddr(); addr != nil {
		return addr.String()
	}
	return "unknown"
}

func (s *Server) handleClient(ctx context.Context, clientRaw net.Conn) {
	st, ok := s.trackClient(clientRaw)
	if !ok {
		return
	}
	clientAddr := remoteAddrString(clientRaw)
	client := pgwire.NewConn(clientRaw)
	defer func() {
		s.untrackClient(st)
		if err := client.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			s.logger.LogAttrs(ctx, slog.LevelDebug, "close client failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
		}
		client.Release()
	}()

	if dlErr := clientRaw.SetReadDeadline(time.Now().Add(s.cfg.DialTimeout)); dlErr != nil && !errors.Is(dlErr, net.ErrClosed) {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "set startup deadline failed", slog.String("client_addr", clientAddr), slog.Any("error", dlErr))
	}
	startup, ok := s.readClientStartup(ctx, client, clientAddr)
	if !ok || s.isDraining() {
		return
	}
	if dlErr := clientRaw.SetReadDeadline(time.Time{}); dlErr != nil && !errors.Is(dlErr, net.ErrClosed) {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "clear startup deadline failed", slog.String("client_addr", clientAddr), slog.Any("error", dlErr))
		return
	}
	if s.isDraining() {
		return
	}

	// Guard greeting flush against write-stalled Slowloris clients.
	if dlErr := clientRaw.SetWriteDeadline(time.Now().Add(s.cfg.DialTimeout)); dlErr != nil && !errors.Is(dlErr, net.ErrClosed) {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "set greeting write deadline failed", slog.String("client_addr", clientAddr), slog.Any("error", dlErr))
	}
	greeted := s.authenticateAndGreet(ctx, client, clientAddr, &startup)
	if dlErr := clientRaw.SetWriteDeadline(time.Time{}); dlErr != nil && !errors.Is(dlErr, net.ErrClosed) {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "clear greeting write deadline failed", slog.String("client_addr", clientAddr), slog.Any("error", dlErr))
		return
	}
	if !greeted {
		return
	}

	s.serveClientLoop(ctx, st, client, clientAddr)
	s.logger.LogAttrs(ctx, slog.LevelDebug, "client disconnected", slog.String("client_addr", clientAddr))
}

func (s *Server) readClientStartup(ctx context.Context, client *pgwire.Conn, clientAddr string) (pgwire.StartupPacket, bool) {
	sawSSL := false
	for {
		startup, err := client.ReadStartup()
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				if s.isDraining() {
					s.logger.LogAttrs(ctx, slog.LevelDebug, "client disconnected during drain handshake", slog.String("client_addr", clientAddr))
				} else {
					s.logger.LogAttrs(ctx, slog.LevelWarn, "client startup timed out", slog.String("client_addr", clientAddr), slog.Duration("timeout", s.cfg.DialTimeout))
				}
				return pgwire.StartupPacket{}, false
			}
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				s.logger.LogAttrs(ctx, slog.LevelWarn, "invalid client startup", slog.String("client_addr", clientAddr), slog.Any("error", err))
			}
			return pgwire.StartupPacket{}, false
		}

		switch startup.Kind {
		case pgwire.StartupSSLRequest:
			if sawSSL {
				s.logger.LogAttrs(ctx, slog.LevelWarn, "repeated ssl request rejected", slog.String("client_addr", clientAddr))
				return pgwire.StartupPacket{}, false
			}
			sawSSL = true
			s.logger.LogAttrs(ctx, slog.LevelDebug, "ssl request rejected", slog.String("client_addr", clientAddr))
			if err = client.WriteSSLReject(); err != nil {
				s.logger.LogAttrs(ctx, slog.LevelDebug, "write ssl reject failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
				return pgwire.StartupPacket{}, false
			}
			if err = client.Flush(); err != nil {
				s.logger.LogAttrs(ctx, slog.LevelDebug, "flush ssl reject failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
				return pgwire.StartupPacket{}, false
			}

		case pgwire.StartupCancelRequest:
			s.logger.LogAttrs(ctx, slog.LevelDebug, "cancel request received", slog.String("client_addr", clientAddr), slog.Uint64("process_id", uint64(startup.ProcessID)))
			return pgwire.StartupPacket{}, false

		case pgwire.StartupMessage:
			return startup, true
		}
	}
}

func (s *Server) authenticateAndGreet(ctx context.Context, client *pgwire.Conn, clientAddr string, startup *pgwire.StartupPacket) bool {
	user := startup.Params["user"]
	db := startup.Params["database"]
	if db == "" {
		db = user
	}

	if user != s.cfg.PostgresUser || db != s.cfg.PostgresDB {
		s.logger.LogAttrs(ctx, slog.LevelWarn, "client startup rejected", slog.String("client_addr", clientAddr), slog.String("user", user), slog.String("database", db))
		s.sendFatalError(ctx, client, "28000", fmt.Sprintf("pgshare only accepts user %q and database %q", s.cfg.PostgresUser, s.cfg.PostgresDB))
		return false
	}

	if err := client.WriteAuthOK(); err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "write auth ok failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
		return false
	}
	if err := client.WriteRaw(s.paramStatusRaw); err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "write parameter status failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
		return false
	}

	pid := s.nextClientPID.Add(1)
	secretKey, err := s.keys.nextUint32()
	if err != nil {
		s.logger.LogAttrs(ctx, slog.LevelWarn, "generate backend secret key failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
		return false
	}
	if err = client.WriteBackendKeyData(pid, secretKey); err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "write backend key data failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
		return false
	}
	if err = client.WriteReadyForQuery(pgwire.TxIdle); err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "write ready for query failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
		return false
	}
	if err = client.Flush(); err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "flush greeting failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
		return false
	}

	s.logger.LogAttrs(
		ctx,
		slog.LevelInfo,
		"client greeted",
		slog.String("client_addr", clientAddr),
		slog.String("user", user),
		slog.String("database", db),
		slog.Uint64("client_pid", uint64(pid)),
	)
	return true
}

func (s *Server) serveClientLoop(ctx context.Context, st *clientState, client *pgwire.Conn, clientAddr string) {
	var backend *pgwire.Conn
	txStatus := pgwire.TxIdle

	// Discard any pinned backend if the client exits mid-transaction or hits I/O error.
	defer func() {
		if backend != nil {
			s.discardBackend(st, backend)
			backend = nil
		}
	}()

	for {
		if backend == nil && txStatus == pgwire.TxIdle {
			if !s.markClientIdle(st) {
				s.logger.LogAttrs(ctx, slog.LevelDebug, "client drained cleanly after reaching idle", slog.String("client_addr", clientAddr))
				return
			}
		}

		pkt, err := client.ReadPacketReuse()
		if err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) && s.isDraining() && backend == nil {
				s.logger.LogAttrs(ctx, slog.LevelDebug, "idle client disconnected for drain", slog.String("client_addr", clientAddr))
				return
			}
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				s.logger.LogAttrs(ctx, slog.LevelWarn, "client packet read failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
				s.sendFatalError(ctx, client, "08P01", "invalid wire packet from client")
			}
			return
		}

		s.markClientActive(st)
		if backend == nil && s.isDraining() {
			s.logger.LogAttrs(ctx, slog.LevelDebug, "idle client skipped new request during drain", slog.String("client_addr", clientAddr))
			return
		}

		switch pkt.Type {
		case pgwire.MsgTerminate:
			s.logger.LogAttrs(ctx, slog.LevelDebug, "client terminate", slog.String("client_addr", clientAddr))
			return

		case pgwire.MsgQuery:
			if backend == nil {
				borrowed, ok := s.borrowForClient(ctx, client, clientAddr, txStatus)
				if !ok {
					return
				}
				if borrowed == nil {
					continue
				}
				backend = borrowed
				s.setClientBackend(st, backend)
			}

			nextStatus, ok := s.forwardQuery(ctx, client, backend, pkt.Payload, clientAddr)
			if !ok {
				s.discardBackend(st, backend)
				backend = nil
				return
			}
			txStatus = nextStatus
			if txStatus == pgwire.TxIdle {
				s.returnBackend(st, backend)
				backend = nil
			}

		default:
			s.logger.LogAttrs(ctx, slog.LevelDebug, "unsupported client packet", slog.String("client_addr", clientAddr), slog.String("msg_type", string(pkt.Type)))
			msg := fmt.Sprintf("unsupported packet type %q (pgshare supports simple queries only)", pkt.Type)
			if !s.sendErrorAndReady(ctx, client, "ERROR", "0A000", msg, txStatus) {
				return
			}
		}
	}
}

func (s *Server) returnBackend(st *clientState, backend *pgwire.Conn) {
	s.setClientBackend(st, nil)
	s.pool.Return(backend)
	s.activeBackends.Add(-1)
}

func (s *Server) discardBackend(st *clientState, backend *pgwire.Conn) {
	s.setClientBackend(st, nil)
	s.pool.Discard(backend)
	s.activeBackends.Add(-1)
}

// borrowForClient returns (conn, true) on borrow, (nil, true) after a
// recoverable error, or (nil, false) when the client socket must close.
func (s *Server) borrowForClient(ctx context.Context, client *pgwire.Conn, clientAddr string, txStatus byte) (*pgwire.Conn, bool) {
	if s.pool == nil {
		s.sendFatalError(ctx, client, "57P01", "pgshare pool is unavailable")
		return nil, false
	}

	backend, err := s.pool.Borrow(ctx)
	if err == nil {
		s.activeBackends.Add(1)
		return backend, true
	}

	switch {
	case errors.Is(err, pool.ErrPoolTimeout):
		s.poolTimeouts.Add(1)
		s.logger.LogAttrs(ctx, slog.LevelWarn, "pool borrow timeout", slog.String("client_addr", clientAddr), slog.Duration("wait_timeout", s.cfg.WaitTimeout))
		return nil, s.sendErrorAndReady(ctx, client, "ERROR", "53300", "timed out waiting for a pooled database connection", txStatus)
	case errors.Is(err, pool.ErrPoolClosed):
		s.sendErrorAndReady(ctx, client, "FATAL", "57P01", "pgshare is shutting down", txStatus)
		return nil, false
	case errors.Is(err, context.Canceled):
		return nil, false
	default:
		s.logger.LogAttrs(ctx, slog.LevelWarn, "pool borrow failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
		return nil, s.sendErrorAndReady(ctx, client, "ERROR", "08006", "could not acquire backend database connection", txStatus)
	}
}

func (s *Server) forwardQuery(ctx context.Context, client, backend *pgwire.Conn, payload []byte, clientAddr string) (byte, bool) {
	logQuery := s.logger.Enabled(ctx, slog.LevelInfo)
	var start time.Time
	if logQuery {
		start = time.Now()
	}

	if err := backend.WritePacket(pgwire.MsgQuery, payload); err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "write query to backend failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
		if !s.isDraining() {
			s.sendFatalError(ctx, client, "08006", "lost connection to backend postgres")
		}
		return pgwire.TxIdle, false
	}
	if err := backend.Flush(); err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "flush query to backend failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
		if !s.isDraining() {
			s.sendFatalError(ctx, client, "08006", "lost connection to backend postgres")
		}
		return pgwire.TxIdle, false
	}

	status, wroteToClient, copyType, err := backend.ForwardResponse(client)
	if copyType != 0 {
		s.logger.LogAttrs(ctx, slog.LevelWarn, "copy streaming not supported", slog.String("client_addr", clientAddr), slog.String("msg_type", string(copyType)))
		s.sendFatalError(ctx, client, "0A000", "COPY streaming is not supported by pgshare")
		return pgwire.TxIdle, false
	}
	if err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "forward backend reply failed", slog.String("client_addr", clientAddr), slog.Any("error", err))
		if !wroteToClient && !s.isDraining() {
			if errors.Is(err, pgwire.ErrProtocol) {
				s.sendFatalError(ctx, client, "08P01", "invalid wire packet from backend postgres")
			} else {
				s.sendFatalError(ctx, client, "08006", "lost connection to backend postgres")
			}
		}
		return pgwire.TxIdle, false
	}

	total := s.totalQueries.Add(1)
	if logQuery {
		s.logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"query completed",
			slog.String("client_addr", clientAddr),
			slog.String("sql", pgwire.QuerySQL(payload)),
			slog.String("tx_status", txStatusStr(status)),
			slog.Int64("duration_us", time.Since(start).Microseconds()),
			slog.Int64("active_clients", s.activeClients.Load()),
			slog.Int64("active_backends", s.activeBackends.Load()),
			slog.Int64("total_queries", total),
			slog.Int64("pool_timeouts", s.poolTimeouts.Load()),
		)
	}
	return status, true
}

func (s *Server) sendFatalError(ctx context.Context, client *pgwire.Conn, code, message string) {
	if err := client.WriteError("FATAL", code, message); err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "write fatal error failed", slog.Any("error", err))
		return
	}
	if err := client.Flush(); err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "flush fatal error failed", slog.Any("error", err))
	}
}

func (s *Server) sendErrorAndReady(ctx context.Context, client *pgwire.Conn, severity, code, message string, txStatus byte) bool {
	if err := client.WriteErrorAndReady(severity, code, message, txStatus); err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "write error and ready failed", slog.Any("error", err))
		return false
	}
	if err := client.Flush(); err != nil {
		s.logger.LogAttrs(ctx, slog.LevelDebug, "flush error and ready failed", slog.Any("error", err))
		return false
	}
	return true
}

func txStatusStr(status byte) string {
	switch status {
	case pgwire.TxIdle:
		return "I"
	case pgwire.TxActive:
		return "T"
	case pgwire.TxFailed:
		return "E"
	default:
		return "?"
	}
}
