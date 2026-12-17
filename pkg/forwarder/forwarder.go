// SPDX-License-Identifier: AGPL-3.0

package forwarder

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

type Forwarder struct {
	mu     sync.Mutex
	dialer net.Dialer
	// stopped is set under mu before Wait waits for the group, so Reconcile
	// never starts goroutines on a group that is being waited on.
	stopped   bool
	groupCtx  context.Context
	group     *errgroup.Group
	listeners map[string]listener
}

// listener is an open listener for one rule.
type listener struct {
	ln     net.Listener
	cancel context.CancelFunc
}

// close stops the listener and its connections, and releases the port before
// it returns, so the next rule can bind it at once.
func (l listener) close() {
	l.cancel()
	_ = l.ln.Close()
}

func NewForwarder(ctx context.Context) *Forwarder {
	group, groupCtx := errgroup.WithContext(ctx)
	dialer := net.Dialer{
		Timeout: 30 * time.Second,
	}
	fwd := &Forwarder{
		dialer:    dialer,
		groupCtx:  groupCtx,
		group:     group,
		listeners: map[string]listener{},
	}
	return fwd
}

// Wait blocks until the forwarder's context is done and every listener and
// connection it started has finished.
func (f *Forwarder) Wait() error {
	<-f.groupCtx.Done()
	f.mu.Lock()
	f.stopped = true
	f.mu.Unlock()
	return f.group.Wait()
}

// Reconcile opens a listener for every rule that has none and closes the
// listeners of rules no longer given. Once the forwarder's context is done it
// does nothing.
func (f *Forwarder) Reconcile(rules []Rule) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stopped || f.groupCtx.Err() != nil {
		return nil
	}

	slog.Default().Info("reconciling rules", "count", len(rules))

	// Removed rules are closed first: a new rule may take the port one of them
	// held.
	removed := maps.Clone(f.listeners)
	for _, rule := range rules {
		delete(removed, rule.String())
	}
	for key, l := range removed {
		l.close()
		delete(f.listeners, key)
	}

	for _, rule := range rules {
		if _, ok := f.listeners[rule.String()]; ok {
			continue
		}

		lnCtx, lnCancel := context.WithCancel(f.groupCtx)
		lc := net.ListenConfig{}
		ln, err := lc.Listen(lnCtx, strings.ToLower(string(rule.Protocol)), fmt.Sprintf(":%d", rule.Port))
		if err != nil {
			lnCancel()
			return err
		}
		f.listeners[rule.String()] = listener{ln: ln, cancel: lnCancel}
		f.group.Go(func() error {
			<-lnCtx.Done()
			// A removed rule's listener is already closed.
			if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				return err
			}
			return nil
		})
		f.group.Go(func() error {
			wg := &sync.WaitGroup{}
			for {
				conn, err := ln.Accept()
				if err != nil {
					wg.Wait()
					if errors.Is(err, net.ErrClosed) {
						return nil
					}
					return err
				}
				wg.Go(func() {
					err := f.forwardConn(lnCtx, conn, rule)
					if err != nil {
						slog.Default().Error("connection forwarding error", "error", err)
					}
				})
			}
		})
	}

	return nil
}

func (f *Forwarder) forwardConn(ctx context.Context, conn net.Conn, rule Rule) error {
	defer func() { _ = conn.Close() }()
	dst, err := f.dialer.DialContext(ctx, strings.ToLower(string(rule.Protocol)), rule.Dest)
	if err != nil {
		return err
	}
	defer func() { _ = dst.Close() }()

	// A failed copy or a forwarder shutdown closes both connections, which unblocks the
	// other copy. A clean end of both copies returns normally and the deferred closes run.
	group, groupCtx := errgroup.WithContext(ctx)
	stop := context.AfterFunc(groupCtx, func() {
		_ = conn.Close()
		_ = dst.Close()
	})
	defer stop()
	group.Go(func() error {
		return copyAndCloseWrite(dst, conn)
	})
	group.Go(func() error {
		return copyAndCloseWrite(conn, dst)
	})
	return group.Wait()
}

// copyAndCloseWrite copies src to dst until EOF, then half-closes dst so that the peer
// on that side sees the end of the stream as well. A failed copy is not the end of the
// stream, so dst is set to reset on close instead, otherwise a truncated stream would
// look complete to it. src is left alone: the stream in the other direction may be
// complete, and a reset would discard what has not been delivered to src yet.
// net.ErrClosed means that this side closed the connection itself.
//
// This is best effort: Linux reports a reset to only one syscall, so if a write in the
// other direction gets the error, this copy sees a plain EOF.
func copyAndCloseWrite(dst, src net.Conn) error {
	if _, err := io.Copy(dst, src); err != nil {
		if tcp, ok := dst.(*net.TCPConn); ok && !errors.Is(err, net.ErrClosed) {
			// Close will send an RST instead of a FIN.
			_ = tcp.SetLinger(0)
		}
		return err
	}
	if cw, ok := dst.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
	return nil
}
