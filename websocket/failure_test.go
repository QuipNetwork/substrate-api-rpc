package websocket

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/itering/substrate-api-rpc/pkg/recws"
	"github.com/stretchr/testify/require"
)

func captureLog(t *testing.T) *bytes.Buffer {
	var out bytes.Buffer
	log.SetOutput(&out)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return &out
}

// An address can carry a key in its path or query, and so can the error of a
// failed connection. The log must name both nodes and leak neither.
func TestFailoverLogHidesCredentials(t *testing.T) {
	first := "wss://a.example:20049/rpc/path-secret-1?key=query-secret-1"
	second := "wss://b.example/path-secret-2?key=query-secret-2"
	out := captureLog(t)
	require.NoError(t, SetEndpoint(first+","+second))
	t.Cleanup(func() { _ = SetEndpoint("") })

	EndpointFailed(first, &url.Error{Op: "dial", URL: first, Err: errors.New("secret-3 refused")})
	require.Equal(t, second, Endpoint())
	EndpointFailed(second, fmt.Errorf("dial %s: %w", second, io.EOF))
	require.Equal(t, first, Endpoint())

	require.NotContains(t, out.String(), "secret")
	require.Contains(t, out.String(), "endpoint 1 of 2 (a.example:20049) failed (other error, *url.Error), using endpoint 2 of 2 (b.example)")
	require.Contains(t, out.String(), "endpoint 2 of 2 (b.example) failed (connection closed), using endpoint 1 of 2 (a.example:20049)")
}

func TestEndpointName(t *testing.T) {
	require.NoError(t, SetEndpoint("wss://a.example/x"))
	t.Cleanup(func() { _ = SetEndpoint("") })
	require.Equal(t, "endpoint 1 of 1 (a.example)", EndpointName("wss://a.example/x"))
	require.Equal(t, "endpoint b.example", EndpointName("wss://user:secret@b.example/secret"))
	require.Equal(t, "endpoint invalid address", EndpointName("wss://b.example:secret/"))
	require.Equal(t, "endpoint invalid address", EndpointName(""))
}

func TestFailureKind(t *testing.T) {
	for want, err := range map[string]error{
		"unknown":                          nil,
		"wrong chain":                      fmt.Errorf("secret: %w", Reason("wrong chain")),
		"not connected":                    recws.ErrNotConnected,
		"invalid address":                  recws.CheckURL("https://secret"),
		"handshake refused":                websocket.ErrBadHandshake,
		"canceled":                         context.Canceled,
		"timeout":                          fmt.Errorf("secret: %w", os.ErrDeadlineExceeded),
		"connection closed":                fmt.Errorf("secret: %w", &websocket.CloseError{Code: 1001, Text: "secret"}),
		"other error, *errors.errorString": errors.New("secret"),
	} {
		require.Equal(t, want, FailureKind(err))
	}
}

func TestSetEndpointNamesInvalidEntries(t *testing.T) {
	t.Cleanup(func() { _ = SetEndpoint("") })
	require.NoError(t, SetEndpoint("ws://a.example, wss://b.example:20049/rpc"))
	require.NoError(t, SetEndpoint(""))

	list := []string{"wss://a.example", "https://secret.example", "wss://b.example:secret/", "wss://", "wss://user:secret@c.example"}
	err := SetEndpoint(strings.Join(list, ","))
	require.ErrorIs(t, err, recws.ErrInvalidURL)
	require.NotContains(t, err.Error(), "secret")
	require.NotContains(t, err.Error(), "endpoint 1 of 5")
	for i := 2; i <= 5; i++ {
		require.Contains(t, err.Error(), fmt.Sprintf("endpoint %d of 5", i))
	}
	require.Equal(t, list[0], Endpoint(), "the list is set all the same")
}

// An address that can't be dialed used to end the process, at the worst moment:
// when the node before it went down.
func TestFailoverPastInvalidAddress(t *testing.T) {
	a, c := newNode(t, "a"), newNode(t, "c")
	setup(t, a.url()+",https://b.example,"+c.url(), 1)
	name, err := ask(t)
	require.NoError(t, err)
	require.Equal(t, "a", name)

	a.stop()
	name, _ = askUntil(t, 5)
	require.Equal(t, "c", name)
}

func TestOnlyInvalidAddressIsAnError(t *testing.T) {
	setup(t, "https://a.example", 0)
	c, err := Init()
	require.NoError(t, err)
	defer func() { _ = c.Close() }()
	require.ErrorIs(t, c.Conn.GetDialError(), recws.ErrInvalidURL)
	require.ErrorIs(t, SendWsRequest(c.Conn, &struct{}{}, []byte(`{}`)), recws.ErrNotConnected)
}
