package websocket

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"

	"github.com/gorilla/websocket"
	"github.com/itering/substrate-api-rpc/pkg/recws"
)

// Reason is an error whose text is safe to log: it holds no address and nothing
// a node sent. FailureKind returns it as it is.
type Reason string

func (r Reason) Error() string { return string(r) }

// FailureKind says in a few words why a connection failed. The text of the error
// itself can repeat the address, with its credentials, so it is never returned.
func FailureKind(err error) string {
	var (
		reason  Reason
		timeout net.Error
		dns     *net.DNSError
		cert    *tls.CertificateVerificationError
		closed  *websocket.CloseError
	)
	switch {
	case err == nil:
		return "unknown"
	case errors.As(err, &reason):
		return string(reason)
	case errors.Is(err, recws.ErrNotConnected):
		return "not connected"
	case errors.Is(err, recws.ErrInvalidURL):
		return "invalid address"
	case errors.Is(err, websocket.ErrBadHandshake):
		return "handshake refused"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.As(err, &timeout) && timeout.Timeout():
		return "timeout"
	case errors.As(err, &cert):
		return "certificate not accepted"
	case errors.As(err, &dns):
		return "host name not found"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.As(err, &closed), errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF),
		errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE), errors.Is(err, net.ErrClosed):
		return "connection closed"
	}
	return fmt.Sprintf("other error, %T", err)
}
