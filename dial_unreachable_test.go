//go:build go1.25 && !windows

package raknet

import (
	"context"
	"log/slog"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// countingHandler counts the records logged at each level and signals the first debug one.
type countingHandler struct {
	errors, debugs atomic.Int32
	debugged       chan struct{}
}

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *countingHandler) WithGroup(string) slog.Handler            { return h }
func (h *countingHandler) Handle(_ context.Context, r slog.Record) error {
	switch {
	case r.Level >= slog.LevelError:
		h.errors.Add(1)
	case r.Level < slog.LevelInfo:
		if h.debugs.Add(1) == 1 {
			close(h.debugged)
		}
	}
	return nil
}

// TestDialerCloseAfterServerVanishes checks that a dialed connection whose server port has
// closed finishes closing without waiting out the close timeout, and logs no errors.
func TestDialerCloseAfterServerVanishes(t *testing.T) {
	listener, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	logs := &countingHandler{debugged: make(chan struct{})}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := Dialer{ErrorLog: slog.New(logs)}.DialContext(ctx, listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := listener.Accept(); err != nil {
		t.Fatal(err)
	}

	// Closing the listener closes its socket without disconnecting its connections, as
	// when a server process exits.
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write([]byte{0xfe, 1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-logs.debugged:
	case <-ctx.Done():
		t.Fatal("the closed port did not refuse a datagram")
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}

	select {
	case <-conn.Context().Done():
	case <-time.After(2 * time.Second):
		t.Fatal("connection kept waiting for acknowledgements from a closed port")
	}
	if n := logs.errors.Load(); n != 0 {
		t.Errorf("logged %d errors for a closed port, want 0", n)
	}
}

// TestCloseWaitsForReachablePeer checks that only a peer whose port is still refusing
// datagrams ends the wait for acknowledgements: not one heard from since, nor a local
// network outage. Repeated refusals are logged once.
func TestCloseWaitsForReachablePeer(t *testing.T) {
	for _, test := range []struct {
		name      string
		err       syscall.Errno
		recovered bool
		closed    bool
		debugs    int32
	}{
		{name: "refused", err: syscall.ECONNREFUSED, closed: true, debugs: 1},
		{name: "refused then heard from", err: syscall.ECONNREFUSED, recovered: true, debugs: 1},
		{name: "no local route", err: syscall.ENETUNREACH, debugs: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn, wire, cancel := newSendTestConn()
				defer cancel()
				logs := &countingHandler{debugged: make(chan struct{})}
				conn.handler = dialerConnectionHandler{l: slog.New(logs)}

				wire.err = &net.OpError{Op: "write", Err: os.NewSyscallError("sendto", test.err)}
				for range 2 {
					if err := conn.writeTo([]byte{0}, conn.raddr); err != nil {
						t.Fatal(err)
					}
				}
				wire.err = nil
				if test.recovered {
					if err := conn.receive([]byte{bitFlagDatagram | bitFlagACK, 0, 0}); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := conn.Write([]byte{0xfe, 1, 2, 3}); err != nil {
					t.Fatal(err)
				}
				if err := conn.Close(); err != nil {
					t.Fatal(err)
				}

				go conn.startTicking()
				time.Sleep(time.Second)
				synctest.Wait()
				if closed := conn.Context().Err() != nil; closed != test.closed {
					t.Fatalf("closed before its packets were acknowledged = %v, want %v", closed, test.closed)
				}
				if errors, debugs := logs.errors.Load(), logs.debugs.Load(); errors != 0 || debugs != test.debugs {
					t.Fatalf("logged %d errors and %d debug records, want 0 and %d", errors, debugs, test.debugs)
				}
			})
		})
	}
}
