package logging

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net"
	"net/url"
	"os"
	"syscall"
)

// TransportFailure returns an error for a failed exchange with a remote
// service whose text is the request operation and a failure class only:
// "<Op> request failed: <class>". net/http's errors quote the request URL and,
// for a malformed response, the peer's status line or header values; none of
// that text reaches the result. errors.Is and errors.As still reach the
// original error, and Timeout reports as the original does. The classes are
// canceled, deadline, timeout, dns, refused, reset, tls, eof and protocol.
func TransportFailure(err error) error {
	if err == nil {
		return nil
	}
	op := "exchange"
	if urlErr := URLError(err); urlErr != nil && urlErr.Op != "" {
		op = urlErr.Op
	}
	return &classifiedError{text: op + " request failed: " + TransportClass(err), cause: err}
}

// TransportClass names the class of a transport failure from the error's
// type and identity, never from its text.
func TransportClass(err error) string { return transportClass(newGuard(), err) }

func transportClass(g *guard, err error) string {
	chain := g.chain(err)
	var dnsErr *net.DNSError
	var recordErr tls.RecordHeaderError
	var alertErr tls.AlertError
	var verifyErr *tls.CertificateVerificationError
	var unknownAuthority x509.UnknownAuthorityError
	var hostnameErr x509.HostnameError
	var certificateErr x509.CertificateInvalidError
	var timeout interface{ Timeout() bool }
	var egressRefused interface{ EgressRefusedClass() string }
	switch {
	case g.chainAs(chain, &egressRefused):
		return "egress_refused"
	case g.chainIs(chain, context.Canceled):
		return "canceled"
	case g.chainIs(chain, context.DeadlineExceeded):
		return "deadline"
	case g.chainAs(chain, &dnsErr):
		return "dns"
	case g.chainAs(chain, &timeout) && safeTimeout(timeout):
		return "timeout"
	case g.chainIs(chain, syscall.ECONNREFUSED):
		return "refused"
	case g.chainIs(chain, syscall.ECONNRESET), g.chainIs(chain, syscall.EPIPE), g.chainIs(chain, net.ErrClosed):
		return "reset"
	case g.chainAs(chain, &recordErr), g.chainAs(chain, &alertErr), g.chainAs(chain, &verifyErr),
		g.chainAs(chain, &unknownAuthority), g.chainAs(chain, &hostnameErr), g.chainAs(chain, &certificateErr):
		return "tls"
	case g.chainIs(chain, io.EOF), g.chainIs(chain, io.ErrUnexpectedEOF):
		return "eof"
	}
	return "protocol"
}

// safeTimeout answers the Timeout method under recover. The stdlib wrappers *url.Error, *net.OpError, *os.SyscallError and
// *os.PathError answer by calling their Err's Timeout, so a self-referencing one recurses into a fatal stack overflow that recover
// cannot catch: those hops are followed here, and a cycle answers false (CHAOS-8271). The cycle check is Brent's, which needs no
// allocation: the wrapper at a power-of-two hop is kept and compared with each later one. Any acyclic depth up to maxTimeoutHops
// answers as the stdlib does.
func safeTimeout(timeout interface{ Timeout() bool }) (result bool) {
	defer func() {
		if recover() != nil {
			result = false
		}
	}()
	var marked interface{ Timeout() bool }
	power, steps := 1, 0
	for hop := 0; hop <= maxTimeoutHops; hop++ {
		var inner error
		switch typed := timeout.(type) {
		case *url.Error:
			inner = typed.Err
		case *net.OpError:
			inner = typed.Err
		case *os.SyscallError:
			inner = typed.Err
		case *os.PathError:
			inner = typed.Err
		default:
			return timeout.Timeout()
		}
		if timeout == marked {
			return false
		}
		if steps++; steps == power {
			marked, power, steps = timeout, power*2, 0
		}
		next, ok := inner.(interface{ Timeout() bool })
		if !ok {
			return false
		}
		timeout = next
	}
	return false
}

// DecodeFailure returns an error for a response that could not be decoded,
// whose text is "decode response: <class>" only: encoding/json's errors quote
// the offending value. errors.Is and errors.As still reach the original
// error. The classes are syntax, type, eof and invalid.
func DecodeFailure(err error) error {
	if err == nil {
		return nil
	}
	return &classifiedError{text: "decode response: " + decodeClass(err), cause: err}
}

func decodeClass(err error) string {
	g := newGuard()
	chain := g.chain(err)
	var syntaxErr *json.SyntaxError
	var typeErr *json.UnmarshalTypeError
	switch {
	case g.chainAs(chain, &syntaxErr):
		return "syntax"
	case g.chainAs(chain, &typeErr):
		return "type"
	case g.chainIs(chain, io.EOF), g.chainIs(chain, io.ErrUnexpectedEOF):
		return "eof"
	}
	return "invalid"
}

// classifiedError carries our own text and keeps the original error for
// errors.Is and errors.As.
type classifiedError struct {
	text  string
	cause error
}

func (e *classifiedError) Error() string { return e.text }

func (e *classifiedError) Unwrap() error { return e.cause }

// Timeout reports whether the original failure was a timeout.
func (e *classifiedError) Timeout() bool {
	var timeout interface{ Timeout() bool }
	g := newGuard()
	return g.chainAs(g.chain(e.cause), &timeout) && safeTimeout(timeout)
}
