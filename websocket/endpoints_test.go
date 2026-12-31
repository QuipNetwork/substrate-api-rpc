package websocket

import (
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// fakeNode answers every request with its name. It can be stopped, started
// again on the same address, told to stop answering, to refuse connections, or
// to answer the first request of each connection and treat the others as after
// says.
type fakeNode struct {
	t      *testing.T
	name   string
	addr   string
	srv    *http.Server
	silent atomic.Bool
	refuse atomic.Int32
	after  func(*websocket.Conn)
	mu     sync.Mutex
	conns  []*websocket.Conn
}

func newNode(t *testing.T, name string) *fakeNode {
	n := &fakeNode{t: t, name: name, addr: "127.0.0.1:0"}
	n.start()
	t.Cleanup(n.stop)
	return n
}

func (n *fakeNode) url() string { return "ws://" + n.addr }

func (n *fakeNode) start() {
	l, err := net.Listen("tcp", n.addr)
	require.NoError(n.t, err)
	n.addr = l.Addr().String()
	n.srv = &http.Server{Handler: http.HandlerFunc(n.serve)}
	go func(s *http.Server) { _ = s.Serve(l) }(n.srv)
}

func (n *fakeNode) serve(w http.ResponseWriter, r *http.Request) {
	if code := n.refuse.Load(); code != 0 {
		w.WriteHeader(int(code))
		return
	}
	c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
	if err != nil {
		return
	}
	n.mu.Lock()
	n.conns = append(n.conns, c)
	n.mu.Unlock()
	for first := true; ; first = false {
		if _, _, err := c.ReadMessage(); err != nil {
			return
		}
		if n.after != nil && !first {
			n.after(c)
			continue
		}
		if !n.silent.Load() {
			b, _ := json.Marshal(map[string]string{"result": n.name})
			_ = c.WriteMessage(websocket.TextMessage, b)
		}
	}
}

func (n *fakeNode) stop() {
	_ = n.srv.Close()
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, c := range n.conns {
		_ = c.Close()
	}
	n.conns = nil
}

// setup points the package at endpoint with short timeouts and fills the pool
// with idle connections, as a burst of work leaves it.
func setup(t *testing.T, endpoint string, idle int) {
	Close()
	SetEndpoint(endpoint)
	t.Cleanup(func() { Close(); SetEndpoint(""); SetEndpointCheck(nil) })
	var held []*PoolConn
	for i := 0; i < idle; i++ {
		c, err := Init(WithHandshakeTimeout(50*time.Millisecond), WithReadTimeoutTimeout(200*time.Millisecond))
		require.NoError(t, err)
		held = append(held, c)
	}
	for _, c := range held {
		require.NoError(t, c.Close())
	}
}

// ask borrows a connection, sends one request over it and returns it, whatever
// the outcome. That is how a caller that needs several answers from one node
// uses the pool.
func ask(t *testing.T) (string, error) {
	c, err := Init()
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	var v struct{ Result string }
	err = SendWsRequest(c.Conn, &v, []byte(`{}`))
	return v.Result, err
}

// askUntil repeats ask until a node answers and returns the failures before it.
func askUntil(t *testing.T, limit int) (string, int) {
	for failed := 0; failed < limit; failed++ {
		if name, err := ask(t); err == nil {
			return name, failed
		}
	}
	t.Fatalf("no answer in %d requests", limit)
	return "", 0
}

func TestPoolReplacesConnectionsAfterNodeRestart(t *testing.T) {
	a := newNode(t, "a")
	setup(t, a.url(), 5)
	a.stop()
	a.start()

	name, failed := askUntil(t, 20)
	require.Equal(t, "a", name)
	require.LessOrEqual(t, failed, 5, "each dead connection may fail once")
}

func TestPoolReplacesConnectionAfterMissedAnswer(t *testing.T) {
	a := newNode(t, "a")
	setup(t, a.url(), 1)
	a.silent.Store(true)
	_, err := ask(t)
	require.Error(t, err)

	a.silent.Store(false)
	name, err := ask(t)
	require.NoError(t, err)
	require.Equal(t, "a", name)
}

func TestFailoverWhenNodeIsDown(t *testing.T) {
	a, b, c := newNode(t, "a"), newNode(t, "b"), newNode(t, "c")
	setup(t, a.url()+", "+b.url()+","+c.url(), 3)
	name, err := ask(t)
	require.NoError(t, err)
	require.Equal(t, "a", name)

	a.stop()
	name, _ = askUntil(t, 10)
	require.Equal(t, "b", name)

	// The next node is kept while it works, and the list wraps around.
	a.start()
	name, _ = askUntil(t, 10)
	require.Equal(t, "b", name)
	b.stop()
	name, _ = askUntil(t, 10)
	require.Equal(t, "c", name)
	c.stop()
	name, _ = askUntil(t, 10)
	require.Equal(t, "a", name)
}

func TestFailoverWhenNodeStopsAnswering(t *testing.T) {
	a, b := newNode(t, "a"), newNode(t, "b")
	setup(t, a.url()+","+b.url(), 5)
	a.silent.Store(true)

	name, failed := askUntil(t, 10)
	require.Equal(t, "b", name)
	require.Equal(t, 1, failed, "the other connections to a must not be waited on")
}

// checkAnswers is an endpoint check that any node passes if it answers.
func checkAnswers(c WsConn) error {
	var v struct{ Result string }
	return SendWsRequest(c, &v, []byte(`{}`))
}

func TestFailoverWhenNodeHangsUp(t *testing.T) {
	for name, hangUp := range map[string]func(*websocket.Conn){
		"without a word": func(c *websocket.Conn) { _ = c.Close() },
		"with a close message": func(c *websocket.Conn) {
			_ = c.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, ""))
			_ = c.Close()
		},
		"with a reset": func(c *websocket.Conn) {
			_ = c.UnderlyingConn().(*net.TCPConn).SetLinger(0)
			_ = c.Close()
		},
		"halfway through an answer": func(c *websocket.Conn) {
			_, _ = c.UnderlyingConn().Write([]byte{0x81, 20, '{', '"'})
			_ = c.Close()
		},
	} {
		t.Run(name, func(t *testing.T) {
			a, b := newNode(t, "a"), newNode(t, "b")
			a.after = hangUp
			SetEndpointCheck(checkAnswers)
			setup(t, a.url()+","+b.url(), 1)
			require.Equal(t, a.url(), Endpoint(), "a passes the check")

			got, failed := askUntil(t, 5)
			require.Equal(t, "b", got)
			require.Equal(t, 1, failed)
		})
	}
}

func TestBadAnswerDoesNotMoveToNextNode(t *testing.T) {
	for name, answer := range map[string]string{"empty": "", "cut short": `{"result":`, "not JSON": "hello"} {
		t.Run(name, func(t *testing.T) {
			a, b := newNode(t, "a"), newNode(t, "b")
			a.after = func(c *websocket.Conn) { _ = c.WriteMessage(websocket.TextMessage, []byte(answer)) }
			SetEndpointCheck(checkAnswers)
			setup(t, a.url()+","+b.url(), 1)
			_, err := ask(t)
			require.Error(t, err)
			require.Equal(t, a.url(), Endpoint())
		})
	}
}

func TestOwnClosedConnectionDoesNotMoveToNextNode(t *testing.T) {
	a, b := newNode(t, "a"), newNode(t, "b")
	setup(t, a.url()+","+b.url(), 1)
	c, err := Init()
	require.NoError(t, err)
	c.Conn.Close()
	require.Error(t, SendWsRequest(c.Conn, &struct{}{}, []byte(`{}`)))
	require.NoError(t, c.Close())
	name, err := ask(t)
	require.NoError(t, err)
	require.Equal(t, "a", name)
}

func TestFailoverWhenCheckRejectsNode(t *testing.T) {
	a, b := newNode(t, "a"), newNode(t, "b")
	SetEndpointCheck(func(c WsConn) error {
		var v struct{ Result string }
		if err := SendWsRequest(c, &v, []byte(`{}`)); err != nil {
			return err
		}
		if v.Result != "b" {
			return errors.New("wrong chain")
		}
		return nil
	})
	setup(t, a.url()+","+b.url(), 1)

	name, err := ask(t)
	require.NoError(t, err)
	require.Equal(t, "b", name)
}

func TestRateLimitDoesNotMoveToNextNode(t *testing.T) {
	a, b := newNode(t, "a"), newNode(t, "b")
	a.refuse.Store(http.StatusTooManyRequests)
	setup(t, a.url()+","+b.url(), 1)
	_, err := ask(t)
	require.Error(t, err)
	require.Equal(t, a.url(), Endpoint())

	a.refuse.Store(http.StatusBadGateway)
	name, _ := askUntil(t, 5)
	require.Equal(t, "b", name)
}

func TestFailoverWhenCertificateIsNotTrusted(t *testing.T) {
	a, b := newNode(t, "a"), newNode(t, "b")
	// A node whose certificate no known authority signed, as someone in between
	// would present.
	imposter := httptest.NewTLSServer(http.HandlerFunc(a.serve))
	t.Cleanup(imposter.Close)
	url := strings.Replace(imposter.URL, "https://", "wss://", 1)

	quick := WithHandshakeTimeout(time.Second)
	setup(t, url, 0)
	c, err := Init(quick)
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	var untrusted x509.UnknownAuthorityError
	require.ErrorAs(t, c.Conn.GetDialError(), &untrusted)

	setup(t, url+","+b.url(), 0)
	c, err = Init(quick)
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	var v struct{ Result string }
	require.NoError(t, SendWsRequest(c.Conn, &v, []byte(`{}`)))
	require.Equal(t, "b", v.Result)
}

func TestNoNodeReachable(t *testing.T) {
	a, b := newNode(t, "a"), newNode(t, "b")
	setup(t, a.url()+","+b.url(), 2)
	a.stop()
	b.stop()
	for i := 0; i < 5; i++ {
		_, err := ask(t)
		require.Error(t, err)
	}
	b.start()
	name, _ := askUntil(t, 10)
	require.Equal(t, "b", name)
}
