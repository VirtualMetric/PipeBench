package main

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// connectionNumbers is what one TCP connection carried: the first and the last
// line number, and how many lines.
type connectionNumbers struct {
	first, last, lines int64
}

// cuttingListener accepts the generator's connections. It closes the first
// connection of each connection id once it has read cutAfter lines, while the
// generator is still writing, and it reads every later connection to its end.
// It keeps the numbers that each connection carried, per connection id.
type cuttingListener struct {
	t        *testing.T
	ln       net.Listener
	cutAfter int64
	wg       sync.WaitGroup

	mu    sync.Mutex
	cut   map[int]bool
	conns map[int][]connectionNumbers
}

func listenCutting(t *testing.T, cutAfter int64) *cuttingListener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	l := &cuttingListener{t: t, ln: ln, cutAfter: cutAfter, cut: map[int]bool{}, conns: map[int][]connectionNumbers{}}
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			l.wg.Add(1)
			go func() {
				defer l.wg.Done()
				l.serve(c)
			}()
		}
	}()
	return l
}

func (l *cuttingListener) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	id := -1
	var got connectionNumbers
	for {
		line, err := r.ReadString('\n')
		if err == io.EOF && line == "" {
			break
		}
		if err != nil {
			l.t.Errorf("reading a connection: %v", err)
			return
		}
		var conn int
		var seq int64
		if _, err := fmt.Sscanf(line, "CONN=%d SEQ=%d", &conn, &seq); err != nil {
			l.t.Errorf("line %q has no CONN=/SEQ= prefix: %v", line, err)
			return
		}
		switch {
		case id < 0:
			id = conn
			got.first = seq
		case conn != id:
			l.t.Errorf("a connection of connection id %d carried a line of connection id %d", id, conn)
			return
		case seq != got.last+1:
			l.t.Errorf("connection id %d went from line %d to line %d on one connection", id, got.last, seq)
			return
		}
		got.last = seq
		got.lines++

		if got.lines == l.cutAfter {
			l.mu.Lock()
			first := !l.cut[id]
			l.cut[id] = true
			l.mu.Unlock()
			if first {
				break
			}
		}
	}
	if id >= 0 {
		l.mu.Lock()
		l.conns[id] = append(l.conns[id], got)
		l.mu.Unlock()
	}
}

func (l *cuttingListener) close() map[int][]connectionNumbers {
	_ = l.ln.Close()
	l.wg.Wait()
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.conns
}

// TestATCPSenderThatReconnectsKeepsNumberingItsLines breaks each connection
// once while the generator writes, and checks that the connection that
// replaces it goes on numbering its lines. The new connection keeps the
// connection id, so if it numbered its lines from 0 again, the receiver would
// count them as repeats of the lines before the break, and the numbers that
// the new connection never reached as lost.
func TestATCPSenderThatReconnectsKeepsNumberingItsLines(t *testing.T) {
	for _, tc := range []struct {
		name        string
		connections int
	}{
		{"one connection", 1},
		{"two connections that reconnect", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Enough lines that the generator is still writing when its
			// first connection is closed, whatever the socket buffers hold.
			const total = 1_000_000
			l := listenCutting(t, 1000)
			cfg := config{
				Mode:        "tcp",
				Target:      l.ln.Addr().String(),
				TotalLines:  total,
				LineSize:    64,
				Format:      "raw",
				Sequenced:   true,
				Connections: tc.connections,
				Reconnect:   true,
				Duration:    30 * time.Second,
			}

			sent, _, err := runTCP(cfg, &sendClock{})
			conns := l.close()
			if err != nil {
				t.Fatalf("runTCP: %v", err)
			}
			if want := int64(total * tc.connections); sent != want {
				t.Fatalf("lines sent: got %d, want %d", sent, want)
			}

			for id := 0; id < tc.connections; id++ {
				got := conns[id]
				if len(got) < 2 {
					t.Fatalf("connection id %d used %d connection(s); the test needs a reconnect", id, len(got))
				}
				for i := 1; i < len(got); i++ {
					if got[i].first <= got[i-1].last {
						t.Errorf("connection id %d: connection %d starts at line %d, but connection %d had reached line %d, so the numbers repeat",
							id, i+1, got[i].first, i, got[i-1].last)
					}
				}
				if last := got[len(got)-1].last; last != total-1 {
					t.Errorf("connection id %d: the last line is number %d, want %d", id, last, total-1)
				}
			}
		})
	}
}
