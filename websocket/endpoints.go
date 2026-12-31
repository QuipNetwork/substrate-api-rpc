package websocket

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/itering/substrate-api-rpc/pkg/recws"
)

// endpoints is the ordered list of nodes to use. All of them must serve the
// same chain. New connections go to the current one until it fails, then to the
// next. There is no automatic way back to the first: a node that works is kept.
var endpoints struct {
	sync.RWMutex
	list    []string
	current int
	check   func(WsConn) error
}

// SetEndpoint sets the node to connect to. A comma-separated list sets several,
// in order of preference. Setting the same value again keeps the current node.
//
// The error names the entries that are not ws:// or wss:// addresses, by their
// number and without the address itself. The list is set all the same: such an
// entry fails like a node that is down.
func SetEndpoint(endpoint string) error {
	var list []string
	for _, e := range strings.Split(endpoint, ",") {
		if e = strings.TrimSpace(e); e != "" {
			list = append(list, e)
		}
	}
	var invalid []error
	for i, e := range list {
		if err := recws.CheckURL(e); err != nil {
			invalid = append(invalid, fmt.Errorf("endpoint %d of %d: %w", i+1, len(list), err))
		}
	}
	endpoints.Lock()
	defer endpoints.Unlock()
	if strings.Join(list, ",") != strings.Join(endpoints.list, ",") {
		endpoints.list, endpoints.current = list, 0
	}
	return errors.Join(invalid...)
}

// SetEndpointCheck sets a test that every new connection must pass before it is
// used, for example that the node serves the expected chain. A node that fails
// it is treated as down.
func SetEndpointCheck(check func(WsConn) error) {
	endpoints.Lock()
	defer endpoints.Unlock()
	endpoints.check = check
}

// Endpoint returns the node that new connections go to.
func Endpoint() string {
	endpoints.RLock()
	defer endpoints.RUnlock()
	if len(endpoints.list) == 0 {
		return ""
	}
	return endpoints.list[endpoints.current]
}

// EndpointName names a node for a log: its place in the list and its host. An
// address can hold credentials in its path, query or user name, so it must not
// be logged itself.
func EndpointName(endpoint string) string {
	endpoints.RLock()
	defer endpoints.RUnlock()
	return endpointName(endpoint)
}

// endpointName is EndpointName for a caller that holds the lock.
func endpointName(endpoint string) string {
	host := "invalid address"
	if u, err := url.Parse(endpoint); err == nil && u.Host != "" {
		host = u.Host
	}
	for i, e := range endpoints.list {
		if e == endpoint {
			return fmt.Sprintf("endpoint %d of %d (%s)", i+1, len(endpoints.list), host)
		}
	}
	return "endpoint " + host
}

// EndpointFailed moves on to the next node, unless another caller already has.
func EndpointFailed(failed string, reason error) {
	endpoints.Lock()
	defer endpoints.Unlock()
	if len(endpoints.list) < 2 || endpoints.list[endpoints.current] != failed {
		return
	}
	endpoints.current = (endpoints.current + 1) % len(endpoints.list)
	log.Printf("websocket: %s failed (%s), using %s", endpointName(failed), FailureKind(reason), endpointName(endpoints.list[endpoints.current]))
}

// connect returns a connection to the current node, or to the first of the
// others that works. If none does, the returned connection is not connected and
// its first use reports recws.ErrNotConnected.
func connect(options ...Option) *recws.RecConn {
	endpoints.RLock()
	attempts, check := max(len(endpoints.list), 1), endpoints.check
	endpoints.RUnlock()

	var conn *recws.RecConn
	for ; attempts > 0; attempts-- {
		conn = &recws.RecConn{
			KeepAliveTimeout: 10 * time.Second,
			WriteTimeout:     time.Second * 30,
			ReadTimeout:      time.Second * 30,
			NonVerbose:       true,
			HandshakeTimeout: time.Second * 5}
		for _, o := range options {
			o.Apply(conn)
		}
		endpoint := Endpoint()
		conn.Dial(endpoint, nil)

		var err error
		if !conn.IsConnected() {
			// Too many connections from here is not the node's failure.
			// Moving everything to the next node would only repeat it there.
			if r := conn.GetHTTPResponse(); r != nil && r.StatusCode == http.StatusTooManyRequests {
				return conn
			}
			if err = conn.GetDialError(); err == nil {
				err = recws.ErrNotConnected
			}
		} else if check != nil {
			err = check(conn)
		}
		if err == nil {
			return conn
		}
		conn.Close()
		EndpointFailed(endpoint, err)
	}
	return conn
}
