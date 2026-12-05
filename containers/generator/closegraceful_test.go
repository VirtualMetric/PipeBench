package main

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	crand "crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"
)

// pausingSubject accepts connections and, like a subject under backpressure,
// reads nothing from a connection for pause. Then it reads the connection to
// its end, waits linger, notes the time and closes it. It counts the lines it
// read.
type pausingSubject struct {
	ln     net.Listener
	pause  time.Duration
	linger time.Duration
	wg     sync.WaitGroup

	mu     sync.Mutex
	lines  int64
	closed []time.Time
	errs   []error
}

func listenPausing(t *testing.T, ln net.Listener, pause, linger time.Duration) *pausingSubject {
	t.Helper()
	s := &pausingSubject{ln: ln, pause: pause, linger: linger}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				s.serve(c)
			}()
		}
	}()
	return s
}

func (s *pausingSubject) serve(c net.Conn) {
	defer c.Close()
	time.Sleep(s.pause)
	r := bufio.NewReader(c)
	var lines int64
	var err error
	for {
		var line []byte
		line, err = r.ReadSlice('\n')
		if len(line) > 0 && line[len(line)-1] == '\n' {
			lines++
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			continue
		}
		if err != nil {
			break
		}
	}
	time.Sleep(s.linger)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lines += lines
	s.closed = append(s.closed, time.Now())
	if !errors.Is(err, io.EOF) {
		s.errs = append(s.errs, err)
	}
}

// close stops the subject and returns the lines it read, when it closed its
// last connection, and the errors its reads ended with other than the end of
// the stream.
func (s *pausingSubject) close() (int64, time.Time, []error) {
	_ = s.ln.Close()
	s.wg.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	var last time.Time
	for _, at := range s.closed {
		if at.After(last) {
			last = at
		}
	}
	return s.lines, last, s.errs
}

// selfSignedCert makes a certificate for 127.0.0.1 that signs itself.
func selfSignedCert(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), crand.Reader)
	if err != nil {
		t.Fatalf("key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(crand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("certificate: %v", err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// TestATCPSenderWaitsForTheSubjectToReadItsLastLines has a subject that reads
// nothing for a while, as one that pauses under backpressure does. The lines
// fit in the socket buffers, so the generator's last write returns long before
// the subject reads them. The generator must not end its run until the subject
// has read every line and closed the connection: a generator that exits while
// its lines wait in the socket buffers lets them be discarded with its
// container's network.
func TestATCPSenderWaitsForTheSubjectToReadItsLastLines(t *testing.T) {
	for _, tc := range []struct {
		name        string
		connections int
		reconnect   bool
		tls         bool
	}{
		{"one connection", 1, false, false},
		{"parallel connections", 3, false, false},
		{"parallel connections that reconnect", 3, true, false},
		{"one TLS connection", 1, false, true},
		{"parallel TLS connections", 3, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			if tc.tls {
				ln = tls.NewListener(ln, &tls.Config{Certificates: []tls.Certificate{selfSignedCert(t)}})
			}
			const linger = 300 * time.Millisecond
			s := listenPausing(t, ln, 500*time.Millisecond, linger)

			const perConn = 2000
			cfg := config{
				Mode:              "tcp",
				Target:            ln.Addr().String(),
				TotalLines:        perConn,
				LineSize:          64,
				Format:            "raw",
				Sequenced:         true,
				Connections:       tc.connections,
				Reconnect:         tc.reconnect,
				Duration:          30 * time.Second,
				CloseWait:         10 * time.Second,
				TLS:               tc.tls,
				TLSCA:             "/nonexistent/ca.crt",
				TLSCert:           "/nonexistent/client.crt",
				TLSKey:            "/nonexistent/client.key",
				TLSInsecureVerify: true,
			}
			sent, _, err := runTCP(cfg, &sendClock{})
			returned := time.Now()
			read, lastClose, errs := s.close()
			if err != nil {
				t.Fatalf("runTCP: %v", err)
			}
			if want := int64(perConn * tc.connections); sent != want {
				t.Fatalf("lines sent: got %d, want %d", sent, want)
			}
			if read != sent {
				t.Errorf("the subject read %d lines, but the generator sent %d", read, sent)
			}
			for _, e := range errs {
				t.Errorf("the subject's read ended with %v, not with the end of the stream", e)
			}
			if returned.Before(lastClose) {
				t.Errorf("the generator ended its run %s before the subject closed its last connection; it must wait for the subject to read to the end",
					lastClose.Sub(returned))
			}
		})
	}
}

// TestAGracefulCloseStopsWaitingAtItsDeadline has a subject that reads the
// stream to its end but never closes the connection. The generator must give
// up at its deadline instead of waiting forever.
func TestAGracefulCloseStopsWaitingAtItsDeadline(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	held := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, c)
		held <- c
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	if _, err := conn.Write([]byte("CONN=0 SEQ=0 a line\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	const wait = 300 * time.Millisecond
	start := time.Now()
	err = closeGracefully(conn, 0, wait)
	took := time.Since(start)
	if !isDurationTimeout(err) {
		t.Errorf("closeGracefully: got %v, want the deadline's timeout", err)
	}
	if took < wait || took > wait+5*time.Second {
		t.Errorf("closeGracefully took %s, want about %s", took, wait)
	}
	select {
	case c := <-held:
		_ = c.Close()
	case <-time.After(5 * time.Second):
		t.Errorf("the subject did not see the end of the stream")
	}
}

// TestATLSAlertIsHeldToTheCloseWait has a TLS subject that never reads, so the
// socket buffers are full when the generator ends the stream, and its
// close_notify alert cannot be written. crypto/tls would wait 5 s for the
// alert. The generator must give up at its own, shorter close wait.
func TestATLSAlertIsHeldToTheCloseWait(t *testing.T) {
	inner, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	ln := tls.NewListener(inner, &tls.Config{Certificates: []tls.Certificate{selfSignedCert(t)}})
	defer ln.Close()
	release := make(chan struct{})
	defer close(release)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_ = c.(*tls.Conn).Handshake()
		<-release
	}()

	conn, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{InsecureSkipVerify: true}) //nolint:gosec // a test against its own certificate
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	// Fill the socket buffers: write until a write cannot finish.
	buf := make([]byte, 64*1024)
	for i := 0; ; i++ {
		_ = conn.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
		if _, err := conn.Write(buf); err != nil {
			if !isDurationTimeout(err) {
				t.Fatalf("write: %v", err)
			}
			break
		}
		if i > 10_000 {
			t.Fatalf("the socket buffers never filled")
		}
	}

	const wait = 300 * time.Millisecond
	start := time.Now()
	err = closeGracefully(conn, 0, wait)
	took := time.Since(start)
	if !errors.Is(err, errCloseWaitExpired) {
		t.Errorf("closeGracefully: got %v, want errCloseWaitExpired", err)
	}
	if took > 2*time.Second {
		t.Errorf("closeGracefully took %s, but its close wait is %s", took, wait)
	}
}

// TestABrokenConnectionIsClosedAtOnce checks that a connection whose writes
// failed is not waited on: the subject can read nothing more from it.
func TestABrokenConnectionIsClosedAtOnce(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := ln.Accept()
		if err == nil {
			accepted <- c
		}
	}()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	start := time.Now()
	endConn(conn, 0, 10*time.Second, errors.New("broken pipe"), nil)
	if took := time.Since(start); took > time.Second {
		t.Errorf("endConn waited %s on a broken connection", took)
	}
	select {
	case c := <-accepted:
		_ = c.Close()
	case <-time.After(5 * time.Second):
	}
}
