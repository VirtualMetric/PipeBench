package main

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"time"
)

// defaultCloseWait is how long a TCP connection waits, after its last line,
// for the subject to read to the end of the stream and close it. It is longer
// than a subject pauses reading under backpressure in any case, and shorter
// than the two minutes the harness gives a generator to exit after its run.
const defaultCloseWait = 60 * time.Second

// errNoCloseWrite is returned for a connection that cannot shut down only its
// sending side.
var errNoCloseWrite = errors.New("the connection cannot end its stream on its own")

// endConn ends a TCP or TLS connection once its lines are written. A connection
// that wrote all its lines, or stopped at the end of the run, is closed
// gracefully. A connection that broke is closed at once, since the subject can
// read nothing more from it.
func endConn(conn net.Conn, id int, wait time.Duration, werr, ferr error) {
	if (werr == nil || isDurationTimeout(werr)) && (ferr == nil || isDurationTimeout(ferr)) {
		_ = closeGracefully(conn, id, wait)
		return
	}
	_ = conn.Close()
}

// closeGracefully closes a TCP or TLS connection after its last line without
// discarding lines that the subject has not read yet. A write returns once the
// kernel holds its bytes, so lines can still wait in the socket buffers after
// the last write, for instance while the subject pauses reading under
// backpressure. If the generator closed the connection and exited then, those
// lines would be discarded with its container's network, and the subject would
// be charged with losing them.
//
// So it shuts down only the sending side, which lets the subject read every
// line up to the end of the stream, and reads from the connection until the
// subject closes its own side. Then it closes the socket. It waits at most
// wait: when the subject has not closed by then, it logs that the lines the
// subject has not read yet may be lost, and closes the connection anyway.
// A wait of 0 closes the connection at once.
func closeGracefully(conn net.Conn, id int, wait time.Duration) error {
	defer conn.Close()
	if wait <= 0 {
		return nil
	}

	start := time.Now()
	if err := closeWrite(conn); err != nil {
		fmt.Fprintf(os.Stderr, "generator: connection %d: could not end the stream (%v), so it is closed at once\n", id, err)
		return err
	}
	_ = conn.SetReadDeadline(start.Add(wait))
	_, err := io.Copy(io.Discard, conn)
	took := time.Since(start).Round(time.Millisecond)
	switch {
	case err == nil:
		if took >= time.Second {
			fmt.Fprintf(os.Stderr, "generator: connection %d: the subject read to the end of the stream and closed it after %s\n", id, took)
		}
		return nil
	case isDurationTimeout(err):
		fmt.Fprintf(os.Stderr, "generator: connection %d: WARNING: the subject did not read to the end of the stream and close it within %s; "+
			"the connection is closed anyway, and lines the subject has not read yet may be lost\n", id, wait)
		return err
	default:
		fmt.Fprintf(os.Stderr, "generator: connection %d: the subject ended the connection after the last line with an error: %v\n", id, err)
		return err
	}
}

// closeWrite shuts down the sending side of conn. A TLS connection sends its
// close_notify alert first. The alert waits at most 5 s for room in the socket,
// so the TCP stream is ended as well, which a subject that pauses reading for
// longer still reads as the end of the stream.
func closeWrite(conn net.Conn) error {
	if tc, ok := conn.(*tls.Conn); ok {
		_ = tc.CloseWrite()
		conn = tc.NetConn()
	}
	cw, ok := conn.(interface{ CloseWrite() error })
	if !ok {
		return errNoCloseWrite
	}
	return cw.CloseWrite()
}
