// Package conncut bounds a connection per command and cuts it at the end of
// the run only once the run's context is done, so a cut operation is counted
// as cancelled and not as a server error (#63).
package conncut

import (
	"context"
	"net"
	"sync"
	"time"
)

// Cut holds the deadline of one connection.
type Cut struct {
	ctx     context.Context
	conn    net.Conn
	timeout time.Duration
	mu      sync.Mutex
	cut     bool
}

// Watch arms the first command and cuts conn when ctx is done. Call stop when
// the connection is no longer used.
func Watch(ctx context.Context, conn net.Conn, timeout time.Duration) (c *Cut, stop func() bool) {
	c = &Cut{ctx: ctx, conn: conn, timeout: timeout}
	_ = c.Arm()
	return c, context.AfterFunc(ctx, func() {
		c.mu.Lock()
		c.cut = true
		_ = conn.SetDeadline(time.Now())
		c.mu.Unlock()
	})
}

// Arm gives the next command its own timeout; after the cut it returns the
// context's error and the connection stays cut.
func (c *Cut) Arm() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cut {
		return context.Cause(c.ctx)
	}
	return c.conn.SetDeadline(time.Now().Add(c.timeout))
}
