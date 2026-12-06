package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type config struct {
	ID         string        // optional generator id (multi-generator mode)
	Mode       string        // tcp | file | http | udp | udp_netflow_v5 | otlp
	Target     string        // host:port or file path or URL
	Rate       int           // lines/sec per connection, 0 = unlimited
	Duration   time.Duration // 0 = run until total lines
	TotalLines int64         // 0 = use duration
	LineSize   int           // bytes per line
	Format     string        // raw | syslog | json
	// SampleFile, when non-empty, replays this file's lines verbatim (cycling
	// to reach TotalLines/Duration) instead of synthesizing them; Format then
	// no longer drives line content.
	SampleFile string
	// SampleLines holds the sample file's lines, preloaded once at startup
	// (see main) so the N parallel connection workers reuse the same buffers
	// instead of each re-reading and re-parsing the file. Populated only when
	// SampleFile is set.
	SampleLines [][]byte
	// RewriteTimestamp rewrites each replayed line's leading RFC3164 syslog
	// date ("Mmm _d hh:mm:ss") to the current time at send. Sample-file only.
	RewriteTimestamp bool
	Warmup           time.Duration
	Sequenced        bool  // embed SEQ=<n> in each line for correctness
	Connections      int   // parallel TCP/HTTP connections (default 1)
	Reconnect        bool  // redial + resume each parallel connection after a transient break, instead of failing the run (opt-in; sink-bound perf cases where a saturated subject resets the socket)
	SeqOffset        int64 // starting sequence number — set per worker by the parallel dispatcher so global sequences don't overlap across workers (otherwise each worker emits 0..perWorker, breaking the receiver-side dedup check)
	ConnOffset       int   // global offset added to connection IDs — set by the harness in multi-generator mode so CONN= values from different generators never collide downstream
	// CloseWait is how long a TCP connection waits, after its last line, for
	// the subject to read to the end of the stream and close it
	// (closeGracefully). 0 closes the connection at once.
	CloseWait time.Duration

	// File-rotation knobs (file mode only). Empty RotateMode = disabled.
	RotateMode    string // "create" | "copytruncate" | "truncate"
	RotateAt      time.Duration
	RotateQuiesce time.Duration
	RotateSuffix  string

	// TLS knobs (tcp mode only). Empty Cert/Key/CA paths trigger a
	// best-effort lookup at the conventional /certs/client.{crt,key}
	// and /certs/ca.crt paths the harness writes when it auto-generates
	// certs. TLSInsecureSkipVerify disables hostname/chain checks.
	TLS               bool
	TLSCert           string
	TLSKey            string
	TLSCA             string
	TLSInsecureVerify bool
	TLSMinVersion     string

	// Kafka knobs (kafka mode only). Target holds the seed broker(s). KafkaTopic
	// is the topic to produce to. KafkaBatch packs N JSON records per Kafka
	// message: 1 = one JSON object per message, N>1 = a JSON array of N objects
	// per message.
	KafkaTopic string
	KafkaBatch int
	// Kafka broker auth (kafka mode only). KafkaSASL selects the SASL
	// mechanism ("" | plain | scram-sha-256 | scram-sha-512); KafkaUser/
	// KafkaPassword are the credentials. KafkaTLS wraps the broker connection
	// in TLS (reusing the TLS* cert paths / InsecureVerify knobs above), which
	// also covers mTLS when a client cert is present at /certs.
	KafkaSASL     string
	KafkaUser     string
	KafkaPassword string
	KafkaTLS      bool
}

type result struct {
	LinesSent   int64 `json:"lines_sent"`
	BytesSent   int64 `json:"bytes_sent"`
	DurationMs  int64 `json:"duration_ms"`
	FirstSentNs int64 `json:"first_sent_ns,omitempty"`
	LastSentNs  int64 `json:"last_sent_ns,omitempty"`
	// Ack is the http_ack mode's summary: which lines each CONN id had
	// acknowledged, and how the posts went. Absent in every other mode.
	Ack *ackResult `json:"ack,omitempty"`
}

// sendClock tracks the time from first successful send to last send across
// all connections. This ensures duration reflects actual data transfer only,
// excluding connection setup, retries, and warmup.
type sendClock struct {
	firstSend atomic.Int64 // unix nanos of first successful write
	lastSend  atomic.Int64 // unix nanos of last successful write
}

func (sc *sendClock) RecordSend() {
	now := time.Now().UnixNano()

	// Set firstSend only once (CAS from 0)
	sc.firstSend.CompareAndSwap(0, now)

	// Update lastSend to the latest value
	for {
		old := sc.lastSend.Load()
		if now <= old || sc.lastSend.CompareAndSwap(old, now) {
			break
		}
	}
}

func (sc *sendClock) Duration() time.Duration {
	first := sc.firstSend.Load()
	last := sc.lastSend.Load()
	if first == 0 || last == 0 || last <= first {
		return 0
	}
	return time.Duration(last - first)
}

func (sc *sendClock) Bounds() (first, last int64) {
	return sc.firstSend.Load(), sc.lastSend.Load()
}

func main() {
	// The disk baseline of a latency case measures the disk, and sends nothing
	if getEnv("GENERATOR_MODE", "") == "disk_baseline" {
		if err := runDiskBaseline(); err != nil {
			fmt.Fprintf(os.Stderr, "generator error: %v\n", err)
			os.Exit(1)
		}
		return
	}

	cfg := loadConfig()

	// Sample-file replay: load and parse the file once here so the parallel
	// connection workers (sendLinesConn) reuse the same line buffers instead
	// of each re-reading the file. Empty-file validation happens here too.
	if cfg.SampleFile != "" {
		lines, err := loadSampleLines(cfg.SampleFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "generator error: %v\n", err)
			os.Exit(1)
		}
		if len(lines) == 0 {
			fmt.Fprintf(os.Stderr, "generator error: sample file %q contains no lines\n", cfg.SampleFile)
			os.Exit(1)
		}
		cfg.SampleLines = lines
	}

	if cfg.Warmup > 0 {
		waitForWarmup(cfg)
	}

	fmt.Fprintf(os.Stderr, "generator: mode=%s target=%s rate=%d/s duration=%s connections=%d\n",
		cfg.Mode, cfg.Target, cfg.Rate, cfg.Duration, cfg.Connections)

	var clock sendClock
	var linesSent, bytesSent int64
	var err error

	switch cfg.Mode {
	case "tcp":
		linesSent, bytesSent, err = runTCP(cfg, &clock)
	case "file":
		linesSent, bytesSent, err = runFile(cfg, &clock)
	case "http":
		linesSent, bytesSent, err = runHTTP(cfg, &clock)
	case "http_ack", "kafka_ack", "kinesis_ack", "s3_ack", "file_ack":
		// At-least-once HTTP with failover across a list of targets: a line
		// counts as sent only once a post that carried it was answered 2xx.
		// kafka_ack produces the same lines to a Kafka topic instead, and a
		// line counts once the broker acknowledged it (kafkaack.go).
		// kinesis_ack puts them into a Kinesis stream, and a line counts once
		// the stream took it (kinesisack.go). file_ack appends each batch to
		// a file of the worker's own, and a line counts once the file holds it
		// (fileack.go). s3_ack writes each batch as an
		// object of an S3 bucket, and a line counts once the bucket took its
		// object (s3ack.go).
		linesSent, bytesSent, err = runHTTPAck(cfg, &clock)
	case "udp":
		// Plain newline-terminated UDP datagrams. One line per datagram.
		// Used by topologies that want a UDP companion to TCP on the
		// same listener (`enable_udp` style).
		linesSent, bytesSent, err = runUDP(cfg, &clock)
	case "udp_netflow_v5":
		// "lines" here counts UDP datagrams sent. Each datagram carries
		// netflowV5RecordsPer flow records, so the receiver should see
		// linesSent * netflowV5RecordsPer lines emitted by the subject.
		linesSent, bytesSent, err = runNetflowV5(cfg, &clock)
	case "otlp":
		// OTLP logs/metrics/traces — signal picked via
		// GENERATOR_OTLP_SIGNAL (default logs), transport via
		// GENERATOR_OTLP_TRANSPORT (logs: grpc|http_*; metrics/traces:
		// http only). "lines" counts records sent — LogRecords,
		// metric datapoints, or spans — not batches, so the harness's
		// lines-sent vs lines-received comparison stays meaningful:
		// the receiver sees one line per decoded record.
		linesSent, bytesSent, err = runOTLP(cfg, &clock)
	case "kafka":
		// Produce JSON records to a Kafka topic. "lines" counts records (not
		// messages); GENERATOR_KAFKA_BATCH packs 1 (one object) or N (a JSON
		// array of N objects) records per message.
		linesSent, bytesSent, err = runKafka(cfg, &clock)
	case "s3":
		// Upload objects to S3 (LocalStack). "lines" counts records packed
		// into objects, so lines-sent vs lines-received stays meaningful.
		linesSent, bytesSent, err = runS3(cfg, &clock)
	case "azure_blob":
		// Upload block blobs to Azurite, optionally with synthetic
		// EventGrid BlobCreated queue events for queue-driven listeners.
		linesSent, bytesSent, err = runAzureBlob(cfg, &clock)
	default:
		fmt.Fprintf(os.Stderr, "generator: unknown mode %q\n", cfg.Mode)
		os.Exit(1)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "generator error: %v\n", err)
		os.Exit(1)
	}

	sendDuration := clock.Duration()
	firstSent, lastSent := clock.Bounds()

	r := result{
		LinesSent:   linesSent,
		BytesSent:   bytesSent,
		DurationMs:  sendDuration.Milliseconds(),
		FirstSentNs: firstSent,
		LastSentNs:  lastSent,
		Ack:         lastAckResult,
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		fmt.Fprintf(os.Stderr, "generator: error encoding result: %v\n", err)
	}

	fmt.Fprintf(os.Stderr, "generator: done. lines=%d bytes=%d send_duration=%s\n",
		linesSent, bytesSent, sendDuration)
}

func waitForWarmup(cfg config) {
	target, ok := readinessTarget(cfg)
	if !ok {
		fmt.Fprintf(os.Stderr, "generator: warmup %s\n", cfg.Warmup)
		time.Sleep(cfg.Warmup)
		return
	}

	fmt.Fprintf(os.Stderr, "generator: waiting up to %s for %s\n", cfg.Warmup, target)
	deadline := time.Now().Add(cfg.Warmup)
	var lastErr error
	for {
		conn, err := net.DialTimeout("tcp", target, 500*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			fmt.Fprintf(os.Stderr, "generator: target ready: %s\n", target)
			return
		}
		lastErr = err
		if time.Now().After(deadline) {
			fmt.Fprintf(os.Stderr, "generator: warmup expired waiting for %s: %v\n", target, lastErr)
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func readinessTarget(cfg config) (string, bool) {
	switch cfg.Mode {
	case "tcp":
		return cfg.Target, true
	case "kafka_ack":
		// The seed brokers: wait for the first one
		brokers := splitTargets(cfg.Target)
		if len(brokers) == 0 {
			return "", false
		}
		return brokers[0], true
	case "http_ack":
		// A list of targets: wait for the first one. The harness starts this
		// mode once the cluster is ready, so the wait is short.
		targets := splitTargets(cfg.Target)
		if len(targets) == 0 {
			return "", false
		}
		return readinessTarget(config{Mode: "http", Target: targets[0]})
	case "http", "s3", "azure_blob", "kinesis_ack", "s3_ack":
		// Cloud modes carry the emulator endpoint URL in Target — TCP-dial
		// its host:port, same as http.
		u, err := url.Parse(cfg.Target)
		if err != nil || u.Host == "" {
			return "", false
		}
		host := u.Host
		if _, _, err := net.SplitHostPort(host); err == nil {
			return host, true
		}
		switch u.Scheme {
		case "https":
			return net.JoinHostPort(host, "443"), true
		default:
			return net.JoinHostPort(host, "80"), true
		}
	default:
		return "", false
	}
}

func loadConfig() config {
	cfg := config{
		ID:       os.Getenv("GENERATOR_ID"),
		Mode:     getEnv("GENERATOR_MODE", "tcp"),
		Target:   mustEnv("GENERATOR_TARGET"),
		LineSize: getEnvInt("GENERATOR_LINE_SIZE", 256),
		Format:   getEnv("GENERATOR_FORMAT", "raw"),

		ConnOffset:        getEnvInt("GENERATOR_CONN_OFFSET", 0),
		TLS:               getEnvBool("GENERATOR_TLS", false),
		TLSCert:           os.Getenv("GENERATOR_TLS_CERT"),
		TLSKey:            os.Getenv("GENERATOR_TLS_KEY"),
		TLSCA:             os.Getenv("GENERATOR_TLS_CA"),
		TLSInsecureVerify: getEnvBool("GENERATOR_TLS_INSECURE", false),
		TLSMinVersion:     os.Getenv("GENERATOR_TLS_MIN_VERSION"),
	}

	cfg.Rate = getEnvInt("GENERATOR_RATE", 0)

	if s := os.Getenv("GENERATOR_TOTAL_LINES"); s != "" {
		n, _ := strconv.ParseInt(s, 10, 64)
		cfg.TotalLines = n
	}

	durStr := getEnv("GENERATOR_DURATION", "120s")
	d, err := time.ParseDuration(durStr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "generator: invalid GENERATOR_DURATION %q: %v\n", durStr, err)
		os.Exit(1)
	}
	cfg.Duration = d

	cfg.SampleFile = os.Getenv("GENERATOR_SAMPLE_FILE")
	cfg.RewriteTimestamp = getEnvBool("GENERATOR_REWRITE_TIMESTAMP", false)

	cfg.KafkaTopic = getEnv("GENERATOR_KAFKA_TOPIC", "bench")
	cfg.KafkaBatch = getEnvInt("GENERATOR_KAFKA_BATCH", 1)
	if cfg.KafkaBatch < 1 {
		cfg.KafkaBatch = 1
	}
	cfg.KafkaSASL = strings.ToLower(strings.TrimSpace(os.Getenv("GENERATOR_KAFKA_SASL")))
	cfg.KafkaUser = os.Getenv("GENERATOR_KAFKA_USER")
	cfg.KafkaPassword = os.Getenv("GENERATOR_KAFKA_PASSWORD")
	cfg.KafkaTLS = getEnvBool("GENERATOR_KAFKA_TLS", false)

	cfg.Sequenced = getEnvBool("GENERATOR_SEQUENCED", false)
	cfg.Connections = getEnvInt("GENERATOR_CONNECTIONS", 1)
	if cfg.Connections < 1 {
		cfg.Connections = 1
	}
	cfg.Reconnect = getEnvBool("GENERATOR_RECONNECT", false)

	closeWaitStr := getEnv("GENERATOR_CLOSE_WAIT", defaultCloseWait.String())
	cw, err := time.ParseDuration(closeWaitStr)
	if err != nil || cw < 0 {
		fmt.Fprintf(os.Stderr, "generator: invalid GENERATOR_CLOSE_WAIT %q\n", closeWaitStr)
		os.Exit(1)
	}
	cfg.CloseWait = cw

	warmupStr := getEnv("GENERATOR_WARMUP", "5s")
	w, err := time.ParseDuration(warmupStr)
	if err == nil {
		cfg.Warmup = w
	}

	cfg.RotateMode = strings.ToLower(strings.TrimSpace(os.Getenv("GENERATOR_ROTATE_MODE")))
	if cfg.RotateMode != "" {
		if at, err := time.ParseDuration(getEnv("GENERATOR_ROTATE_AT", "30s")); err == nil {
			cfg.RotateAt = at
		}
		if q, err := time.ParseDuration(getEnv("GENERATOR_ROTATE_QUIESCE", "200ms")); err == nil {
			cfg.RotateQuiesce = q
		}
		cfg.RotateSuffix = getEnv("GENERATOR_ROTATE_ARCHIVE_SUFFIX", ".1")
	}

	return cfg
}

func dialTCP(target string) (net.Conn, error) {
	timeout := time.Duration(getEnvInt("GENERATOR_CONNECT_TIMEOUT", 120)) * time.Second
	return dialTCPDeadline(target, time.Now().Add(timeout))
}

// dialTCPDeadline retries the dial until it succeeds or `deadline` passes. The
// reconnect path passes the run ceiling as the deadline so a worker can't sit
// in a 120s connect-retry loop past the end of the run (which would keep the
// generator process alive past the harness's generator-wait timeout when a
// saturated subject stops accepting connections).
func dialTCPDeadline(target string, deadline time.Time) (net.Conn, error) {
	// KeepAlive lets the OS detect a dead server within ~15s so a wedged
	// subject surfaces an error promptly instead of blocking until the
	// run-duration write deadline fires.
	dialer := net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 15 * time.Second,
	}
	var err error
	for time.Now().Before(deadline) {
		var conn net.Conn
		conn, err = dialer.Dial("tcp", target)
		if err == nil {
			return conn, nil
		}
		fmt.Fprintf(os.Stderr, "generator: tcp connect %s: %v (retrying…)\n", target, err)
		time.Sleep(2 * time.Second)
	}
	return nil, fmt.Errorf("tcp connect %s: %w", target, err)
}

// dialMaybeTLS dials cfg.Target either as plain TCP (default) or wraps the
// TCP connection in crypto/tls when cfg.TLS is set. Default cert/key/ca
// paths fall back to /certs/client.crt etc., which is where the harness
// auto-writes self-signed material for TLS-enabled runs. Returns the same
// net.Conn type so callers don't need to branch on TLS.
func dialMaybeTLS(cfg config) (net.Conn, error) {
	timeout := time.Duration(getEnvInt("GENERATOR_CONNECT_TIMEOUT", 120)) * time.Second
	return dialMaybeTLSDeadline(cfg, time.Now().Add(timeout))
}

// dialMaybeTLSDeadline is dialMaybeTLS bounded by an absolute deadline (see
// dialTCPDeadline) — used by the reconnect path so a worker's redial respects
// the run ceiling instead of the full connect timeout.
func dialMaybeTLSDeadline(cfg config, deadline time.Time) (net.Conn, error) {
	if !cfg.TLS {
		return dialTCPDeadline(cfg.Target, deadline)
	}
	tlsCfg, err := buildTLSConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("tls config: %w", err)
	}
	var lastErr error
	dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 15 * time.Second}
	for time.Now().Before(deadline) {
		conn, err := tls.DialWithDialer(dialer, "tcp", cfg.Target, tlsCfg)
		if err == nil {
			return conn, nil
		}
		lastErr = err
		fmt.Fprintf(os.Stderr, "generator: tls connect %s: %v (retrying…)\n", cfg.Target, err)
		time.Sleep(2 * time.Second)
	}
	return nil, fmt.Errorf("tls connect %s: %w", cfg.Target, lastErr)
}

// buildTLSConfig assembles a *tls.Config from cfg, falling back to the
// harness's conventional cert paths under /certs/ when none are explicit.
// Defaults to system-default TLS versions; MinVersion accepts "1.0".."1.3".
func buildTLSConfig(cfg config) (*tls.Config, error) {
	certPath := cfg.TLSCert
	keyPath := cfg.TLSKey
	caPath := cfg.TLSCA
	if certPath == "" {
		certPath = "/certs/client.crt"
	}
	if keyPath == "" {
		keyPath = "/certs/client.key"
	}
	if caPath == "" {
		caPath = "/certs/ca.crt"
	}

	tlsCfg := &tls.Config{
		InsecureSkipVerify: cfg.TLSInsecureVerify, //nolint:gosec — bench-only, opt-in
	}

	// Load CA if available; missing CA only matters when verification is
	// on. We tolerate a missing file when InsecureSkipVerify is set.
	if data, err := os.ReadFile(caPath); err == nil {
		pool := x509.NewCertPool()
		if ok := pool.AppendCertsFromPEM(data); ok {
			tlsCfg.RootCAs = pool
		}
	} else if !cfg.TLSInsecureVerify {
		return nil, fmt.Errorf("read CA %s: %w", caPath, err)
	}

	// Client cert is optional — only present when the server requires
	// mutual TLS. Missing files are silently ignored.
	if _, errC := os.Stat(certPath); errC == nil {
		if _, errK := os.Stat(keyPath); errK == nil {
			pair, err := tls.LoadX509KeyPair(certPath, keyPath)
			if err == nil {
				tlsCfg.Certificates = []tls.Certificate{pair}
			} else {
				fmt.Fprintf(os.Stderr, "generator: TLS client cert load (%s + %s): %v\n", certPath, keyPath, err)
			}
		}
	}

	switch strings.TrimSpace(cfg.TLSMinVersion) {
	case "1.0":
		tlsCfg.MinVersion = tls.VersionTLS10
	case "1.1":
		tlsCfg.MinVersion = tls.VersionTLS11
	case "1.2":
		tlsCfg.MinVersion = tls.VersionTLS12
	case "1.3":
		tlsCfg.MinVersion = tls.VersionTLS13
	}
	return tlsCfg, nil
}

// runUDP sends each generated line as a single UDP datagram. Caps each
// datagram at 64 KiB minus IP+UDP overhead, but the harness's standard
// 256-byte line size leaves plenty of room. No connection pooling — UDP
// is stateless and the generator just writes to the dialed PacketConn.
func runUDP(cfg config, clock *sendClock) (int64, int64, error) {
	conn, err := net.Dial("udp", cfg.Target)
	if err != nil {
		return 0, 0, fmt.Errorf("udp dial %s: %w", cfg.Target, err)
	}
	defer conn.Close()
	if cfg.Duration > 0 {
		_ = conn.SetWriteDeadline(time.Now().Add(cfg.Duration + 5*time.Second))
	}
	return sendLinesConn(cfg, cfg.ConnOffset, 0, clock, func(line []byte) error {
		// Strip trailing newline so the datagram boundary frames the
		// record (UDP is message-oriented; the receiver already knows
		// where the record ends).
		buf := line
		if n := len(buf); n > 0 && buf[n-1] == '\n' {
			buf = buf[:n-1]
		}
		_, werr := conn.Write(buf)
		if isDurationTimeout(werr) {
			return nil
		}
		return werr
	})
}

func runTCP(cfg config, clock *sendClock) (int64, int64, error) {
	if cfg.Connections <= 1 {
		return runTCPSingle(cfg, clock)
	}
	return runTCPParallel(cfg, clock)
}

// applyWriteDeadline caps conn.Write() so a wedged subject can't hang the
// generator past cfg.Duration. Without this, if the subject stops draining
// its socket, TCP backpressure blocks Write indefinitely and the test only
// exits when the harness timeout (3m10s) kills the container.
func applyWriteDeadline(conn net.Conn, cfg config) {
	if cfg.Duration <= 0 {
		return
	}
	_ = conn.SetWriteDeadline(time.Now().Add(cfg.Duration + 5*time.Second))
}

func runTCPSingle(cfg config, clock *sendClock) (int64, int64, error) {
	// runEnd is the absolute wall-clock ceiling for the entire run — the same
	// Duration+5s budget that applyWriteDeadline used to enforce on a single
	// connection. With reconnect support we apply it across all attempts so
	// the test never overruns its budget regardless of how many reconnects occur.
	runEnd := time.Now().Add(cfg.Duration + 5*time.Second)
	var totalSent, totalBytes int64

	for {
		if time.Now().After(runEnd) {
			return totalSent, totalBytes, nil
		}

		conn, err := dialMaybeTLS(cfg)
		if err != nil {
			// dialMaybeTLS already retried for its own connect timeout.
			// If the run ceiling has passed, exit cleanly; otherwise
			// propagate the fatal dial error.
			if time.Now().After(runEnd) {
				return totalSent, totalBytes, nil
			}
			return totalSent, totalBytes, err
		}

		// Absolute write deadline: conn.Write/Flush cannot block past runEnd.
		_ = conn.SetWriteDeadline(runEnd)

		// Derive a per-attempt config so sendLinesConn's inner duration
		// deadline fires a few seconds before the absolute conn deadline
		// (replicating the old applyWriteDeadline semantics). Also subtract
		// lines already sent so TotalLines is not exceeded across reconnects.
		attempt := cfg
		attempt.Duration = time.Until(runEnd) - 5*time.Second
		if attempt.Duration <= 0 {
			_ = conn.Close()
			return totalSent, totalBytes, nil
		}
		if attempt.TotalLines > 0 {
			attempt.TotalLines -= totalSent
			if attempt.TotalLines <= 0 {
				_ = conn.Close()
				return totalSent, totalBytes, nil
			}
		}

		// The new connection keeps the connection id, so it goes on numbering
		// from the lines sent before it rather than from 0. Otherwise the
		// receiver would count its lines as repeats of the earlier ones.
		// Only the lines that the connection took count as sent (takenLines),
		// so a new connection sends again the lines that were still in the
		// buffer when the old one broke.
		taken := &takenLines{w: conn}
		w := bufio.NewWriterSize(taken, 256*1024)
		written, _, werr := sendLinesConn(attempt, cfg.ConnOffset, totalSent, clock, func(line []byte) error {
			_, e := w.Write(line)
			return e
		})
		ferr := w.Flush()
		endConn(conn, cfg.ConnOffset, cfg.CloseWait, werr, ferr)
		noteUnsent(cfg.ConnOffset, written, taken)

		totalSent += taken.lines
		totalBytes += taken.bytes

		// Absolute conn deadline fired: clean exit (run budget consumed).
		if isDurationTimeout(werr) || isDurationTimeout(ferr) {
			return totalSent, totalBytes, nil
		}
		// sendLinesConn exited cleanly: inner duration elapsed or TotalLines hit.
		if werr == nil && ferr == nil {
			return totalSent, totalBytes, nil
		}
		// Past the run ceiling: exit without error.
		if time.Now().After(runEnd) {
			return totalSent, totalBytes, nil
		}

		// Connection broke (broken pipe, connection reset, etc.) — log and
		// reconnect after a brief pause. dialMaybeTLS will retry TLS failures
		// (e.g. while an untrusted cert is active) until it succeeds or the
		// run ceiling is reached, so no extra retry logic is needed here.
		e := werr
		if e == nil {
			e = ferr
		}
		fmt.Fprintf(os.Stderr, "generator: connection lost (%v), reconnecting…\n", e)
		time.Sleep(500 * time.Millisecond)
	}
}

func runTCPParallel(cfg config, clock *sendClock) (int64, int64, error) {
	var totalLines, totalBytes atomic.Int64
	var firstErr error
	var errOnce sync.Once
	var wg sync.WaitGroup

	for i := 0; i < cfg.Connections; i++ {
		conn, err := dialMaybeTLS(cfg)
		if err != nil {
			return 0, 0, err
		}
		applyWriteDeadline(conn, cfg)

		wg.Add(1)
		go func(id int, conn net.Conn) {
			defer wg.Done()

			// Reconnect mode: on a transient break, redial and resume until the
			// run ceiling — the resilience runTCPSingle already has. The run's
			// verdict is the receiver's delivered count, so a worker's own
			// errors are swallowed rather than failing the whole run.
			if cfg.Reconnect {
				sent, bytes := sendWorkerReconnect(cfg, id+cfg.ConnOffset, clock, conn)
				totalLines.Add(sent)
				totalBytes.Add(bytes)
				fmt.Fprintf(os.Stderr, "generator: connection %d done: lines=%d bytes=%d\n",
					id, sent, bytes)
				return
			}

			// Only the lines that the connection took count as sent (takenLines)
			taken := &takenLines{w: conn}
			w := bufio.NewWriterSize(taken, 256*1024)
			written, _, err := sendLinesConn(cfg, id+cfg.ConnOffset, 0, clock, func(line []byte) error {
				_, werr := w.Write(line)
				return werr
			})
			ferr := w.Flush()
			defer endConn(conn, id+cfg.ConnOffset, cfg.CloseWait, err, ferr)
			noteUnsent(id+cfg.ConnOffset, written, taken)
			sent, bytes := taken.lines, taken.bytes
			if isDurationTimeout(err) {
				err = nil
			}
			if isDurationTimeout(ferr) {
				ferr = nil
			}

			totalLines.Add(sent)
			totalBytes.Add(bytes)
			if err != nil {
				errOnce.Do(func() { firstErr = err })
			} else if ferr != nil {
				errOnce.Do(func() { firstErr = ferr })
			}

			fmt.Fprintf(os.Stderr, "generator: connection %d done: lines=%d bytes=%d\n",
				id, sent, bytes)
		}(i, conn)
	}

	wg.Wait()
	return totalLines.Load(), totalBytes.Load(), firstErr
}

// sendWorkerReconnect drives one parallel worker with reconnect-on-break, used
// when GENERATOR_RECONNECT is set. It reuses the already-dialed initialConn for
// the first attempt, then redials on any non-timeout break until the run
// ceiling (cfg.Duration + 5s). This mirrors runTCPSingle but for a single
// worker id in the parallel fan-out; errors are swallowed because the run's
// success is judged by the receiver's delivered count, not the generator's.
func sendWorkerReconnect(cfg config, id int, clock *sendClock, initialConn net.Conn) (int64, int64) {
	runEnd := time.Now().Add(cfg.Duration + 5*time.Second)
	var totalSent, totalBytes int64
	conn := initialConn

	for {
		if time.Now().After(runEnd) {
			if conn != nil {
				_ = conn.Close()
			}
			return totalSent, totalBytes
		}
		if conn == nil {
			// Bound the redial to the run ceiling so a worker never lingers in
			// the 120s connect-retry loop after the run should have ended (a
			// saturated subject that stops accepting connections would otherwise
			// keep the generator process alive past the harness timeout).
			c, err := dialMaybeTLSDeadline(cfg, runEnd)
			if err != nil {
				if time.Now().After(runEnd) {
					return totalSent, totalBytes
				}
				time.Sleep(500 * time.Millisecond)
				continue
			}
			conn = c
		}
		_ = conn.SetWriteDeadline(runEnd)

		// Per-attempt config: inner duration fires a few seconds before the
		// absolute conn deadline, and TotalLines is decremented so reconnects
		// don't overshoot it (matches runTCPSingle).
		attempt := cfg
		attempt.Duration = time.Until(runEnd) - 5*time.Second
		if attempt.Duration <= 0 {
			_ = conn.Close()
			return totalSent, totalBytes
		}
		if attempt.TotalLines > 0 {
			attempt.TotalLines -= totalSent
			if attempt.TotalLines <= 0 {
				_ = conn.Close()
				return totalSent, totalBytes
			}
		}

		// Goes on numbering from the lines this worker sent before, and counts
		// only the lines that the connection took, as runTCPSingle does.
		taken := &takenLines{w: conn}
		w := bufio.NewWriterSize(taken, 256*1024)
		written, _, werr := sendLinesConn(attempt, id, totalSent, clock, func(line []byte) error {
			_, e := w.Write(line)
			return e
		})
		ferr := w.Flush()
		endConn(conn, id, cfg.CloseWait, werr, ferr)
		noteUnsent(id, written, taken)
		conn = nil
		totalSent += taken.lines
		totalBytes += taken.bytes

		// Absolute/inner deadline fired, or the attempt finished cleanly
		// (duration elapsed / TotalLines hit): clean worker exit.
		if isDurationTimeout(werr) || isDurationTimeout(ferr) {
			return totalSent, totalBytes
		}
		if werr == nil && ferr == nil {
			return totalSent, totalBytes
		}
		if time.Now().After(runEnd) {
			return totalSent, totalBytes
		}
		// Transient break (reset/broken pipe) before the ceiling — reconnect.
		time.Sleep(500 * time.Millisecond)
	}
}

// isDurationTimeout reports whether err is the write deadline firing —
// i.e. the test ran long enough that we cut the connection off. That's a
// successful exit, not a failure.
func isDurationTimeout(err error) bool {
	if err == nil {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	return false
}

// fileRotator owns the generator-side file fd and serializes writes against
// mid-test rotation events so a rotation can't tear a partially-buffered line.
//
// The hot path takes mu.RLock() per line (cheap at the file-mode rates we run).
// The rotation goroutine takes mu.Lock() once per test, flushes the buffer,
// pauses for cfg.RotateQuiesce so the subject can drain to EOF, then performs
// the destructive op. For "create" rotation it swaps both f and w; for the
// truncate variants it keeps the same fd (which is O_APPEND, so post-truncate
// writes resume at offset 0 atomically).
type fileRotator struct {
	mu sync.RWMutex
	f  *os.File
	w  *bufio.Writer
}

func runFile(cfg config, clock *sendClock) (int64, int64, error) {
	// Rotation logic operates on the single cfg.Target fd — there is no
	// per-worker rotation in the parallel path. If the case configures
	// any rotation mode, force single-file regardless of Connections so
	// the test exercises the rotation behavior it was written for. The
	// alternative (silently rotating just file 0) would make the test
	// nondeterministic and uninstrumented.
	if cfg.Connections > 1 && cfg.RotateMode == "" {
		return runFileParallel(cfg, clock)
	}
	return runFileSingle(cfg, clock)
}

// runFileParallel fans the generator across N output files. The target path
// is treated as a template — each worker writes to <stem>-<id><ext>, e.g.
// /data/input.log → /data/input-0.log, /data/input-1.log, …
//
// Each worker owns its own fd + bufio writer, so there's no cross-worker
// lock contention on the hot path. Rotation is not supported in parallel
// mode (the rotation path was built around a single shared fd); workers
// run rotation-free even if RotateMode is set in case.yaml.
func runFileParallel(cfg config, clock *sendClock) (int64, int64, error) {
	stem, ext := splitFileTarget(cfg.Target)

	type worker struct {
		f *os.File
		w *bufio.Writer
	}
	workers := make([]worker, cfg.Connections)
	for i := 0; i < cfg.Connections; i++ {
		path := fmt.Sprintf("%s-%d%s", stem, i, ext)
		f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			for j := 0; j < i; j++ {
				_ = workers[j].w.Flush()
				_ = workers[j].f.Close()
			}
			return 0, 0, fmt.Errorf("open file %s: %w", path, err)
		}
		workers[i] = worker{f: f, w: bufio.NewWriterSize(f, 64*1024)}
	}

	defer func() {
		for i := range workers {
			_ = workers[i].w.Flush()
			_ = workers[i].f.Close()
		}
	}()

	var totalLines, totalBytes atomic.Int64
	var firstErr error
	var errOnce sync.Once
	var wg sync.WaitGroup

	for i := 0; i < cfg.Connections; i++ {
		wg.Add(1)
		go func(id int, w *bufio.Writer) {
			defer wg.Done()
			sent, bytesSent, werr := sendLinesConn(cfg, id, 0, clock, func(line []byte) error {
				_, e := w.Write(line)
				return e
			})
			totalLines.Add(sent)
			totalBytes.Add(bytesSent)
			if werr != nil {
				errOnce.Do(func() { firstErr = werr })
			}
		}(i, workers[i].w)
	}
	wg.Wait()
	return totalLines.Load(), totalBytes.Load(), firstErr
}

// splitFileTarget splits a target path into (stem, ext) for worker-id
// substitution. /data/input.log → ("/data/input", ".log"); /data/foo → ("/data/foo", "").
func splitFileTarget(target string) (string, string) {
	for i := len(target) - 1; i >= 0; i-- {
		if target[i] == '/' || target[i] == '\\' {
			break
		}
		if target[i] == '.' {
			return target[:i], target[i:]
		}
	}
	return target, ""
}

func runFileSingle(cfg config, clock *sendClock) (int64, int64, error) {
	f, err := os.OpenFile(cfg.Target, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, 0, fmt.Errorf("open file %s: %w", cfg.Target, err)
	}

	rot := &fileRotator{
		f: f,
		w: bufio.NewWriterSize(f, 64*1024),
	}
	defer func() {
		rot.mu.Lock()
		_ = rot.w.Flush()
		_ = rot.f.Close()
		rot.mu.Unlock()
	}()

	// Mid-test rotation timer.
	rotateDone := make(chan struct{})
	if cfg.RotateMode != "" && cfg.RotateAt > 0 {
		go func() {
			defer close(rotateDone)
			timer := time.NewTimer(cfg.RotateAt)
			defer timer.Stop()
			<-timer.C

			rot.mu.Lock()
			defer rot.mu.Unlock()

			if err := rot.w.Flush(); err != nil {
				fmt.Fprintf(os.Stderr, "generator: rotate flush: %v\n", err)
				return
			}
			if cfg.RotateQuiesce > 0 {
				time.Sleep(cfg.RotateQuiesce)
			}
			if err := performFileRotation(cfg, rot); err != nil {
				fmt.Fprintf(os.Stderr, "generator: rotate (%s): %v\n", cfg.RotateMode, err)
				return
			}
			fmt.Fprintf(os.Stderr, "generator: rotated target=%s mode=%s\n", cfg.Target, cfg.RotateMode)
		}()
	} else {
		close(rotateDone)
	}

	sent, bytes, err := sendLines(cfg, clock, func(line []byte) error {
		rot.mu.RLock()
		_, werr := rot.w.Write(line)
		rot.mu.RUnlock()
		return werr
	})

	// Make sure the rotation goroutine has finished before we close out the
	// fd so any in-flight rename/truncate observes a consistent fd/writer.
	<-rotateDone
	return sent, bytes, err
}

// performFileRotation runs the destructive step. Caller must hold rot.mu (write).
func performFileRotation(cfg config, rot *fileRotator) error {
	suffix := cfg.RotateSuffix
	if suffix == "" {
		suffix = ".1"
	}
	switch cfg.RotateMode {
	case "create":
		// Close current fd, rename file out of the way, reopen target as a
		// fresh inode. Subject must notice the path now points to a new
		// inode and pick it up.
		if err := rot.f.Close(); err != nil {
			return fmt.Errorf("close before rename: %w", err)
		}
		if err := os.Rename(cfg.Target, cfg.Target+suffix); err != nil {
			return fmt.Errorf("rename: %w", err)
		}
		nf, err := os.OpenFile(cfg.Target, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			return fmt.Errorf("reopen after rename: %w", err)
		}
		rot.f = nf
		rot.w = bufio.NewWriterSize(nf, 64*1024)
		return nil

	case "copytruncate":
		// Snapshot current contents into the archive, then truncate the
		// live file. Same fd (O_APPEND) — next write lands at offset 0.
		src, err := os.Open(cfg.Target)
		if err != nil {
			return fmt.Errorf("open for archive: %w", err)
		}
		defer src.Close()
		dst, err := os.OpenFile(cfg.Target+suffix, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			return fmt.Errorf("open archive: %w", err)
		}
		if _, err := io.Copy(dst, src); err != nil {
			dst.Close()
			return fmt.Errorf("copy archive: %w", err)
		}
		if err := dst.Close(); err != nil {
			return fmt.Errorf("close archive: %w", err)
		}
		if err := rot.f.Truncate(0); err != nil {
			return fmt.Errorf("truncate: %w", err)
		}
		return nil

	case "truncate":
		// Direct truncate, no archive. With O_APPEND the next write goes
		// to offset 0 atomically.
		if err := rot.f.Truncate(0); err != nil {
			return fmt.Errorf("truncate: %w", err)
		}
		return nil

	default:
		return fmt.Errorf("unknown rotate mode %q", cfg.RotateMode)
	}
}

func runHTTP(cfg config, clock *sendClock) (int64, int64, error) {
	if cfg.Connections <= 1 {
		return runHTTPSingle(cfg, clock)
	}
	return runHTTPParallel(cfg, clock)
}

func runHTTPSingle(cfg config, clock *sendClock) (int64, int64, error) {
	client := &http.Client{Timeout: 10 * time.Second}
	batchSize := 100

	var linesSent, bytesSent int64
	var batch [][]byte

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		body := bytes.Join(batch, []byte("\n"))
		resp, err := client.Post(cfg.Target, "text/plain", bytes.NewReader(body)) //nolint:noctx
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode >= 400 {
			return fmt.Errorf("http POST %s: status %d", cfg.Target, resp.StatusCode)
		}
		bytesSent += int64(len(body))
		linesSent += int64(len(batch))
		clock.RecordSend()
		batch = batch[:0]
		return nil
	}

	_, _, err := sendLines(cfg, clock, func(line []byte) error {
		// Lines arrive with a trailing '\n' and may alias a reused buffer
		// (sequenced mode rewrites the CONN=/SEQ= prefix in place), so copy
		// and trim before batching: entries stay distinct until flush and
		// the '\n' join there doesn't double newlines.
		cp := append([]byte(nil), bytes.TrimSuffix(line, []byte("\n"))...)
		batch = append(batch, cp)
		if len(batch) >= batchSize {
			return flush()
		}
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	if err := flush(); err != nil {
		return 0, 0, err
	}
	return linesSent, bytesSent, nil
}

func runHTTPParallel(cfg config, clock *sendClock) (int64, int64, error) {
	var totalLines, totalBytes atomic.Int64
	var firstErr error
	var errOnce sync.Once
	var wg sync.WaitGroup

	for i := 0; i < cfg.Connections; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			sent, bytes, err := runHTTPSingle(cfg, clock)
			totalLines.Add(sent)
			totalBytes.Add(bytes)
			if err != nil {
				errOnce.Do(func() { firstErr = err })
			}
			fmt.Fprintf(os.Stderr, "generator: http client %d done: lines=%d bytes=%d\n",
				id, sent, bytes)
		}(i)
	}

	wg.Wait()
	return totalLines.Load(), totalBytes.Load(), firstErr
}

// sendLines drives the core send loop, calling write(line) for each generated line.
func sendLines(cfg config, clock *sendClock, write func([]byte) error) (int64, int64, error) {
	return sendLinesConn(cfg, 0, 0, clock, write)
}

// sendLinesConn is like sendLines but tags sequenced lines with the connection id
// so duplicates across connections can be distinguished. It numbers sequenced
// lines from firstSeq. A caller that reconnects under the same connection id
// passes the number of lines it already sent, so that no number is used twice.
func sendLinesConn(cfg config, connID int, firstSeq int64, clock *sendClock, write func([]byte) error) (int64, int64, error) {
	// Sample-file replay: send the preloaded lines verbatim, cycling to reach
	// TotalLines/Duration. Takes precedence over sequenced / timestamped
	// synthesis — you can't inject SEQ= into a real CEF record without
	// corrupting it. Lines are loaded once at startup (see main) and shared
	// across all connection workers, so we just read them here.
	sampleLines := cfg.SampleLines

	// Pre-generate a template line for performance tests (skipped in
	// sample-file mode). For sequenced (correctness) mode, each line is unique.
	var templateLine []byte
	if len(sampleLines) == 0 {
		templateLine = generateLine(cfg.LineSize, cfg.Format)
	}

	// Pre-allocate a small POOL of line buffers for sequenced mode and
	// rotate through them per line, rewriting only the CONN=/SEQ= prefix in
	// place. Pre-generation keeps the hot loop free of rand calls (the old
	// per-line rand.Intn path cratered perf when validate_content was on) —
	// but a single shared buffer made every line's padding IDENTICAL, which
	// let block compressors downstream (subjects that snappy/gzip their
	// batches) shrink the stream ~100:1: a disk-pressure case that flooded
	// 1.2 GB landed only ~11 MB on the subject's storage volume. Rotating
	// 64 distinct random paddings makes lines inside a compressor block
	// mutually incompressible — wire bytes ≈ stored bytes — while costing
	// only 64×LineSize of setup memory per connection worker.
	// Each buffer's last byte is reserved for '\n' so the hot-loop write
	// callback can skip a per-line append-newline allocation.
	const seqPadPool = 64
	var seqBufs [][]byte
	if cfg.Sequenced && len(sampleLines) == 0 {
		seqBufs = make([][]byte, seqPadPool)
		for i := range seqBufs {
			buf := make([]byte, cfg.LineSize+1)
			copy(buf, randString(cfg.LineSize))
			buf[cfg.LineSize] = '\n'
			seqBufs[i] = buf
		}
	}

	var linesSent, bytesSent int64

	var deadline time.Time
	if cfg.Duration > 0 {
		deadline = time.Now().Add(cfg.Duration)
	}

	// Batched rate limiter. The previous design (time.NewTicker(1s/rate)
	// + per-line <-channel) is gated by OS timer resolution — Linux
	// typically caps tick precision at ~1–10 µs, so a 10 µs ticker (the
	// rate=100k case) actually fires far slower and the achieved rate
	// collapses to ~30–40k regardless of how high `rate` is set.
	//
	// Batched approach: emit a fixed-size batch of `batchSize` lines as
	// fast as the loop can go, then sleep until the next batch slot
	// (batchInterval = 100ms apart, so 10 batches per second).
	// batchSize = rate/10 keeps the long-run rate at `rate` lines/sec
	// regardless of how short the burst is — 100 ms is well within OS
	// timer precision so the sleep doesn't drift.
	//
	// Floors and caps:
	//   - rate < 10  → batchSize 1 (≤ 10 lines/sec is single-line pacing)
	//   - rate ≥ 10  → batchSize rate/10 (no upper cap; the writer's own
	//     loop overhead naturally bounds burst-time per batch)
	const batchInterval = 100 * time.Millisecond
	batchSize := 0
	nextBatch := time.Now()
	if cfg.Rate > 0 {
		batchSize = cfg.Rate / 10
		if batchSize < 1 {
			batchSize = 1
		}
	}

	// Sample clock recording: every 10,000 lines to avoid overhead
	const clockSampleInterval = 10000

	var batchEmitted int

	for {
		// Check exit conditions
		if cfg.TotalLines > 0 && linesSent >= cfg.TotalLines {
			break
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			break
		}

		// Rate limiting — batched: after each batchSize emitted lines,
		// sleep until the next batch slot. Skip when rate is 0
		// (unlimited).
		if batchSize > 0 && batchEmitted >= batchSize {
			batchEmitted = 0
			nextBatch = nextBatch.Add(batchInterval)
			if d := time.Until(nextBatch); d > 0 {
				time.Sleep(d)
			} else {
				// We're behind — reset the slot to now so a long
				// pause (e.g. write backpressure) doesn't make
				// subsequent batches sprint to "catch up" and
				// briefly run unbounded.
				nextBatch = time.Now()
			}
		}

		var line []byte
		switch {
		case len(sampleLines) > 0:
			// Replay the sample, cycling through its lines.
			line = sampleLine(sampleLines[int(linesSent%int64(len(sampleLines)))], cfg.RewriteTimestamp)
		case cfg.Sequenced:
			// json must stay well-formed, so embed the unique CONN/SEQ token
			// inside the msg field rather than as a bare line prefix. Other
			// formats use the in-place prefix-rewrite fast path.
			seq := firstSeq + linesSent
			if cfg.Format == "json" {
				line = generateSequencedJSONLine(connID, seq, cfg.LineSize)
			} else {
				line = writeSequencedPrefix(seqBufs[linesSent%seqPadPool], connID, seq)
			}
		case linesSent%1000 == 0:
			// Sample every 1000th line with a timestamp for latency measurement
			line = generateTimestampedLine(cfg.LineSize, cfg.Format)
		default:
			line = templateLine
		}

		if err := write(line); err != nil {
			return linesSent, bytesSent, err
		}

		linesSent++
		bytesSent += int64(len(line)) // line already includes the '\n'
		batchEmitted++

		// Record first/last send timestamps (sampled to reduce overhead)
		if linesSent == 1 || linesSent%clockSampleInterval == 0 {
			clock.RecordSend()
		}
	}

	// Always record the final send
	if linesSent > 0 {
		clock.RecordSend()
	}

	return linesSent, bytesSent, nil
}

// generateTimestampedLine creates a line with an embedded nanosecond timestamp
// for latency measurement. The receiver locates the timestamp via the literal
// substring "TS=<digits>"; the surrounding wrapper depends on the line format
// so the line stays parseable by JSON-aware subjects (e.g. AxoSyslog's
// json-parser, which would otherwise drop a bare "TS=..." line).
func generateTimestampedLine(size int, format string) []byte {
	tsTag := fmt.Sprintf("TS=%d ", time.Now().UnixNano())
	if format == "json" {
		// Embed TS=<nanos> inside the msg field of a JSON envelope that
		// matches the shape used for non-sample json lines.
		wrapper := `{"ts":` + fmt.Sprintf("%d", time.Now().UnixMilli()) + `,"level":"info","msg":"` + tsTag
		suffix := `"}` + "\n"
		pad := size - len(wrapper) - len(suffix)
		if pad < 0 {
			pad = 0
		}
		return []byte(wrapper + randString(pad) + suffix)
	}
	pad := size - len(tsTag)
	if pad < 0 {
		pad = 0
	}
	return []byte(tsTag + randString(pad) + "\n")
}

// generateSequencedLine creates a line with an embedded sequence number
// for correctness validation: "SEQ=<n> <padding...>\n" (newline included).
func generateSequencedLine(seq int64, size int) []byte {
	prefix := fmt.Sprintf("SEQ=%d ", seq)
	pad := size - len(prefix)
	if pad < 0 {
		pad = 0
	}
	return []byte(prefix + randString(pad) + "\n")
}

// generateSequencedLineConn creates a line uniquely identifiable across
// parallel connections: "CONN=<id> SEQ=<n> <padding...>\n".
func generateSequencedLineConn(connID int, seq int64, size int) []byte {
	prefix := fmt.Sprintf("CONN=%d SEQ=%d ", connID, seq)
	pad := size - len(prefix)
	if pad < 0 {
		pad = 0
	}
	return []byte(prefix + randString(pad) + "\n")
}

// generateSequencedJSONLine produces a well-formed JSON record
// {"ts":<ms>,"level":"info","msg":"CONN=<id> SEQ=<n> <random padding>"} whose
// msg is unique per (connID, seq). Verifier-based correctness cases (S3
// Avro/Parquet) assert a unique msg per source record; the default json
// templateLine path reuses one msg for every record, which that assertion can
// never satisfy. The random padding also keeps the payload incompressible so
// columnar objects aren't degenerate. The trailing '\n' is included to match
// generateLine's contract.
func generateSequencedJSONLine(connID int, seq int64, size int) []byte {
	ts := time.Now().UnixMilli()
	uniq := fmt.Sprintf("CONN=%d SEQ=%d ", connID, seq)
	pad := size - 50 - len(uniq)
	if pad < 1 {
		pad = 1
	}
	msg := uniq + randString(pad)
	return []byte(fmt.Sprintf(`{"ts":%d,"level":"info","msg":"%s"}`+"\n", ts, msg))
}

// writeSequencedPrefix rewrites the "CONN=<id> SEQ=<n> " header in place
// at the start of buf (which already holds pre-generated random padding from
// the first call). Returns buf so the caller can pass it straight to write.
// Keeps the same wire format as generateSequencedLineConn without re-randomizing
// the padding on every line — hot-path optimization for high-volume tests where
// validate_content is enabled.
func writeSequencedPrefix(buf []byte, connID int, seq int64) []byte {
	prefix := fmt.Sprintf("CONN=%d SEQ=%d ", connID, seq)
	if len(prefix) > len(buf) {
		// Line is shorter than the prefix — fall back to the slow path.
		// buf is sized LineSize+1 (last byte = '\n'); the slow path
		// produces size+1 bytes, so pass len(buf)-1 to match.
		return generateSequencedLineConn(connID, seq, len(buf)-1)
	}
	// Overwrite only the prefix; preserve the random padding AND the
	// trailing '\n' the caller pre-stamped at buf[len(buf)-1].
	copy(buf, prefix)
	return buf
}

// loadSampleLines reads a replay file into newline-free lines, dropping blank
// lines and any trailing newline. Each line is copied so the caller can rewrite
// it (e.g. the timestamp) without aliasing the shared file buffer.
func loadSampleLines(path string) ([][]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read sample file %q: %w", path, err)
	}
	var lines [][]byte
	for _, raw := range bytes.Split(data, []byte("\n")) {
		raw = bytes.TrimRight(raw, "\r")
		if len(raw) == 0 {
			continue
		}
		cp := make([]byte, len(raw))
		copy(cp, raw)
		lines = append(lines, cp)
	}
	return lines, nil
}

// rfc3164TSRe matches the leading RFC3164 syslog header date — "Mmm _d
// hh:mm:ss" (space-padded day, e.g. "May 14 10:30:32" or "May  4 09:00:00") —
// anchored to the start of the line after an optional "<PRI>". Submatch 1 is
// the date span. Anchoring (rather than first-match-anywhere) means a
// date-shaped substring in the message body — e.g. inside a CEF field — is
// never touched; only the genuine header date is rewritten.
var rfc3164TSRe = regexp.MustCompile(`^(?:<\d+>)?([A-Z][a-z]{2} [ 0-9]\d \d{2}:\d{2}:\d{2})`)

// sampleLine returns src with a trailing '\n' appended. When rewriteTS is set
// it rewrites only the leading RFC3164 header date (preserving any "<PRI>")
// to the current time so replayed records aren't aged out by the subject.
// src is never mutated.
func sampleLine(src []byte, rewriteTS bool) []byte {
	if rewriteTS {
		// loc = [matchStart, matchEnd, group1Start, group1End]
		if loc := rfc3164TSRe.FindSubmatchIndex(src); loc != nil {
			start, end := loc[2], loc[3]
			now := time.Now().Format("Jan _2 15:04:05")
			out := make([]byte, 0, start+len(now)+(len(src)-end)+1)
			out = append(out, src[:start]...)
			out = append(out, now...)
			out = append(out, src[end:]...)
			return append(out, '\n')
		}
	}
	out := make([]byte, len(src)+1)
	copy(out, src)
	out[len(src)] = '\n'
	return out
}

// generateLine returns a `size`-byte line with a trailing '\n' already
// appended (final length size+1). Baking the newline in here lets the
// per-connection hot loop skip a `append(line, '\n')` allocation on
// every line — at 6 M+ lines/s × N connections that allocation alone
// caps throughput on garbage-collection pressure.
func generateLine(size int, format string) []byte {
	switch format {
	case "syslog":
		ts := time.Now().Format(time.RFC3339)
		prefix := fmt.Sprintf("<13>%s myhost myprog[1234]: ", ts)
		pad := size - len(prefix)
		if pad < 1 {
			pad = 1
		}
		line := make([]byte, 0, size+1)
		line = append(line, prefix...)
		line = append(line, randString(pad)...)
		return append(line, '\n')
	case "json":
		ts := time.Now().UnixMilli()
		msg := randString(size - 50)
		return []byte(fmt.Sprintf(`{"ts":%d,"level":"info","msg":"%s"}`+"\n", ts, msg))
	default: // raw
		b := make([]byte, size+1)
		for i := 0; i < size; i++ {
			b[i] = charset[rand.Intn(len(charset))]
		}
		b[size] = '\n'
		return b
	}
}

const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 "

func randString(n int) string {
	if n <= 0 {
		return "x"
	}
	b := make([]byte, n)
	for i := range b {
		b[i] = charset[rand.Intn(len(charset))]
	}
	return string(b)
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		fmt.Fprintf(os.Stderr, "generator: %s is required\n", key)
		os.Exit(1)
	}
	return v
}

func getEnvBool(key string, def bool) bool {
	v := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	switch v {
	case "true", "1", "yes":
		return true
	case "false", "0", "no":
		return false
	default:
		return def
	}
}

func getEnvInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	v = strings.TrimSpace(v)
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}
