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

// countingHandler counts the errors logged and signals debugged on a debug record.
type countingHandler struct {
	errors   atomic.Int32
	debugged chan struct{}
}

func (h *countingHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *countingHandler) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *countingHandler) WithGroup(string) slog.Handler            { return h }
func (h *countingHandler) Handle(_ context.Context, r slog.Record) error {
	switch {
	case r.Level >= slog.LevelError:
		h.errors.Add(1)
	case r.Level < slog.LevelInfo:
		select {
		case h.debugged <- struct{}{}:
		default:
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

	logs := &countingHandler{debugged: make(chan struct{}, 1)}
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

	// Refusals count from up to 2 seconds into the close, and the next one takes a resend.
	select {
	case <-conn.Context().Done():
	case <-time.After(4 * time.Second):
		t.Fatal("connection kept waiting for acknowledgements from a closed port")
	}
	if n := logs.errors.Load(); n != 0 {
		t.Errorf("logged %d errors for a closed port, want 0", n)
	}
}

// TestCloseWaitsForReachablePeer checks that only a refusal of a datagram sent while a
// dialed connection is closing ends its wait for acknowledgements.
func TestCloseWaitsForReachablePeer(t *testing.T) {
	for _, test := range []struct {
		name      string
		err       syscall.Errno
		recovered bool
		delayed   bool
		listener  bool
		closed    bool
	}{
		{name: "refused", err: syscall.ECONNREFUSED, closed: true},
		{name: "refused before closing", err: syscall.ECONNREFUSED, recovered: true},
		{name: "refused before closing but reported after", err: syscall.ECONNREFUSED, recovered: true, delayed: true},
		{name: "no local route", err: syscall.ENETUNREACH},
		{name: "refused on a listener's socket", err: syscall.ECONNREFUSED, listener: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn, wire, cancel := newSendTestConn()
				defer cancel()
				logs := &countingHandler{}
				conn.handler = dialerConnectionHandler{l: slog.New(logs)}
				if test.listener {
					conn.handler = listenerConnectionHandler{l: &Listener{conf: ListenConfig{ErrorLog: slog.New(logs)}}}
				}

				wire.err = &net.OpError{Op: "write", Err: os.NewSyscallError("sendto", test.err)}
				if err := conn.writeTo([]byte{0}, conn.raddr); err != nil {
					t.Fatal(err)
				}
				if test.recovered {
					wire.err = nil
				}
				if _, err := conn.Write([]byte{0xfe, 1, 2, 3}); err != nil {
					t.Fatal(err)
				}
				if err := conn.Close(); err != nil {
					t.Fatal(err)
				}
				if test.delayed {
					conn.peerUnreachable(test.err)
				}

				go conn.startTicking()
				time.Sleep(3 * time.Second)
				synctest.Wait()
				if closed := conn.Context().Err() != nil; closed != test.closed {
					t.Fatalf("closed before its packets were acknowledged = %v, want %v", closed, test.closed)
				}
				if logged := logs.errors.Load() != 0; logged != test.listener {
					t.Fatalf("logged errors = %v, want %v", logged, test.listener)
				}
			})
		})
	}
}
