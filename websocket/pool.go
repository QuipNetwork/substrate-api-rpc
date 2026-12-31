package websocket

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/gorilla/websocket"
	"github.com/itering/substrate-api-rpc/pkg/recws"
)

var (
	ErrClosed = errors.New("pool is closed")
)

type Pool interface {
	Get() (*PoolConn, error)
	Close()
	Len() int
}

type channelPool struct {
	mu      sync.RWMutex
	conns   chan *recws.RecConn
	factory Factory
}

type Factory func() (*recws.RecConn, error)

func NewChannelPool(initialCap, maxCap int, factory Factory) (Pool, error) {
	if initialCap < 0 || maxCap <= 0 || initialCap > maxCap {
		return nil, errors.New("invalid capacity settings")
	}
	c := &channelPool{
		conns:   make(chan *recws.RecConn, maxCap),
		factory: factory,
	}
	for i := 0; i < initialCap; i++ {
		conn, err := factory()
		if err != nil {
			c.Close()
			return nil, fmt.Errorf("factory is not able to fill the pool: %s", err)
		}
		c.conns <- conn
	}
	return c, nil
}

func (c *channelPool) getConnsAndFactory() (chan *recws.RecConn, Factory) {
	c.mu.RLock()
	conns := c.conns
	factory := c.factory
	c.mu.RUnlock()
	return conns, factory
}

func (c *channelPool) Get() (*PoolConn, error) {
	conns, factory := c.getConnsAndFactory()
	if conns == nil {
		return nil, ErrClosed
	}
	var err error
	select {
	case conn := <-conns:
		if conn != nil && conn.IsConnected() && conn.GetURL() != Endpoint() {
			conn.Close() // left over from a node that has failed since
		}
		if conn == nil || !conn.IsConnected() {
			conn, err = factory()
			if err != nil {
				return nil, err
			}
		}
		return c.wrapConn(conn), nil
	default:
		conn, err := factory()
		if err != nil {
			return nil, err
		}

		return c.wrapConn(conn), nil
	}
}

func (c *channelPool) put(conn *recws.RecConn) error {
	if conn == nil {
		return errors.New("connection is nil. rejecting")
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.conns == nil {
		conn.Close()
		return nil
	}

	select {
	case c.conns <- conn:
		return nil
	default:
		conn.Close()
		return nil
	}
}

func (c *channelPool) Close() {
	c.mu.Lock()
	conns := c.conns
	c.conns = nil
	c.factory = nil
	c.mu.Unlock()

	if conns == nil {
		return
	}

	close(conns)
	for conn := range conns {
		conn.Close()
	}
}

func (c *channelPool) Len() int {
	conns, _ := c.getConnsAndFactory()
	return len(conns)
}

type PoolConn struct {
	Conn     *recws.RecConn
	mu       sync.RWMutex
	c        *channelPool
	unusable bool
}

// Close() puts the given connects back to the pool instead of closing it.
func (p *PoolConn) Close() error {
	p.mu.RLock()
	defer p.mu.RUnlock()

	if p.unusable {
		if p.Conn != nil {
			p.Conn.Close()
			return nil
		}
		return nil
	}
	return p.c.put(p.Conn)
}

// MarkUnusable() marks the connection not usable any more, to let the pool close it instead of returning it to pool.
func (p *PoolConn) MarkUnusable() {
	p.mu.Lock()
	p.unusable = true
	p.mu.Unlock()
}

// newConn wraps a standard net.Conn to a poolConn net.Conn.
func (c *channelPool) wrapConn(conn *recws.RecConn) *PoolConn {
	p := &PoolConn{c: c}
	p.Conn = conn
	return p
}

var wsPool Pool

// SendWsRequest sends one request and reads its answer into v, over c or, if c is
// nil, over a pooled connection. A connection that fails is closed, whoever owns
// it: it never works again, and the pool replaces only closed connections.
func SendWsRequest(c WsConn, v interface{}, action []byte) (err error) {
	var p *PoolConn
	if c == nil {
		if p, err = Init(); err != nil {
			return
		}
		defer p.Close()
		c = p.Conn
	}
	if err = c.WriteMessage(websocket.TextMessage, action); err != nil {
		connectionLost(c, err)
		return fmt.Errorf("websocket send error: %w", err)
	}
	// Reading and decoding are separate steps, so that an answer that makes no
	// sense is not mistaken for a node that hung up.
	_, answer, err := c.ReadMessage()
	if err != nil {
		connectionLost(c, err)
		return err
	}
	if err = json.Unmarshal(answer, v); err != nil {
		c.Close()
		return err
	}
	return nil
}

// connectionLost closes c and moves on to the next node: the current one hung up
// or never answered, and may do the same on every new connection. A connection
// that was already closed on this side says nothing about the node.
func connectionLost(c WsConn, err error) {
	c.Close()
	if conn, ok := c.(*recws.RecConn); ok && !errors.Is(err, recws.ErrNotConnected) {
		EndpointFailed(conn.GetURL(), err)
	}
}
