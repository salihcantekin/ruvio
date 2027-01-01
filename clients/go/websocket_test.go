// Copyright (c) 2026 Salih Cantekin. MIT License; see LICENSE.

package ruvio

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// serverFrame is an unmasked frame; first is the byte with FIN and the opcode.
func serverFrame(first byte, payload []byte) []byte {
	out := []byte{first}
	switch n := len(payload); {
	case n < 126:
		out = append(out, byte(n))
	case n <= 0xffff:
		out = binary.BigEndian.AppendUint16(append(out, 126), uint16(n))
	default:
		out = binary.BigEndian.AppendUint64(append(out, 127), uint64(n))
	}
	return append(out, payload...)
}

// readClientFrame reads one masked frame.
func readClientFrame(r io.Reader) (first byte, payload []byte, err error) {
	var h [8]byte
	if _, err = io.ReadFull(r, h[:2]); err != nil {
		return 0, nil, err
	}
	first = h[0]
	if h[1]&0x80 == 0 {
		return 0, nil, errors.New("client frame is not masked")
	}
	n := uint64(h[1] & 0x7f)
	switch n {
	case 126:
		if _, err = io.ReadFull(r, h[:2]); err != nil {
			return 0, nil, err
		}
		n = uint64(binary.BigEndian.Uint16(h[:2]))
	case 127:
		if _, err = io.ReadFull(r, h[:8]); err != nil {
			return 0, nil, err
		}
		n = binary.BigEndian.Uint64(h[:8])
	}
	var mask [4]byte
	if _, err = io.ReadFull(r, mask[:]); err != nil {
		return 0, nil, err
	}
	payload = make([]byte, n)
	if _, err = io.ReadFull(r, payload); err != nil {
		return 0, nil, err
	}
	for i := range payload {
		payload[i] ^= mask[i&3]
	}
	return first, payload, nil
}

// scripted is a net.Conn that hands out the given chunks; an empty chunk is one expired read
// deadline. Writes are recorded.
type scripted struct {
	net.Conn
	chunks [][]byte
	mu     sync.Mutex
	wrote  bytes.Buffer
	pong   chan struct{}
}

func (s *scripted) Read(p []byte) (int, error) {
	if len(s.chunks) == 0 {
		return 0, io.EOF
	}
	c := s.chunks[0]
	if len(c) == 0 {
		s.chunks = s.chunks[1:]
		return 0, os.ErrDeadlineExceeded
	}
	n := copy(p, c)
	if n == len(c) {
		s.chunks = s.chunks[1:]
	} else {
		s.chunks[0] = c[n:]
	}
	return n, nil
}

func (s *scripted) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.wrote.Write(p)
	if s.pong != nil && p[0] == wsFin|wsPong {
		s.pong <- struct{}{}
	}
	return len(p), nil
}

// drain reads until an error other than an expired deadline, into a buffer of size.
func drain(c *wsConn, size int) (got []byte, timeouts int, err error) {
	p := make([]byte, size)
	for {
		n, err := c.Read(p)
		got = append(got, p[:n]...)
		if errors.Is(err, os.ErrDeadlineExceeded) {
			timeouts++
		} else if err != nil {
			return got, timeouts, err
		}
	}
}

func join(parts ...[]byte) []byte { return bytes.Join(parts, nil) }

func TestWebSocketReadSurvivesADeadlineAtEveryByte(t *testing.T) {
	long := bytes.Repeat([]byte("0123456789"), 30)
	stream := join(
		serverFrame(wsBinary, []byte("first ")),
		serverFrame(wsFin|wsPing, []byte("hi")),
		serverFrame(wsContinuation, []byte("second ")),
		serverFrame(wsFin|wsPong, nil),
		serverFrame(wsFin|wsContinuation, nil),
		serverFrame(wsFin|wsBinary, long), // 126 form
		serverFrame(wsFin|wsClose, []byte{3, 232}),
	)
	want := "first second " + string(long)
	for split := 0; split < len(stream); split++ {
		for _, size := range []int{1, 7, 8 << 10} {
			s := &scripted{chunks: [][]byte{stream[:split], {}, stream[split:]}}
			if split == 0 {
				s.chunks = [][]byte{{}, stream}
			}
			c := newWSConn(s, nil)
			got, timeouts, err := drain(c, size)
			if string(got) != want || err != io.EOF || timeouts != 1 {
				t.Fatalf("split %d size %d: %q, %d timeouts, %v", split, size, got, timeouts, err)
			}
		}
	}
}

func TestWebSocketReadLargeFrames(t *testing.T) {
	big := bytes.Repeat([]byte("abcdefg"), 20_000) // 127 form
	stream := join(serverFrame(wsFin|wsBinary, big), serverFrame(wsFin|wsBinary, []byte("tail")))
	for _, size := range []int{100, 16 << 10, 1 << 20} {
		// Bytes read past the upgrade response are the start of the stream.
		s := &scripted{chunks: [][]byte{stream[5000:]}}
		got, _, err := drain(newWSConn(s, stream[:5000]), size)
		if !bytes.Equal(got, append(bytes.Clone(big), "tail"...)) || err != io.EOF {
			t.Fatalf("size %d: %d bytes, %v", size, len(got), err)
		}
	}
}

func TestWebSocketBadServerFramesAreProtocolErrors(t *testing.T) {
	cases := map[string][]byte{
		"masked":                 {wsFin | wsBinary, 0x81, 0, 0, 0, 0, 'x'},
		"text":                   serverFrame(wsFin|wsText, []byte("x")),
		"reserved bit":           serverFrame(wsFin|0x40|wsBinary, []byte("x")),
		"control too long":       serverFrame(wsFin|wsPing, make([]byte, 126)),
		"fragmented control":     serverFrame(wsPing, nil),
		"unknown opcode":         serverFrame(wsFin|0x3, nil),
		"unknown control":        serverFrame(wsFin|0xB, nil),
		"stray continuation":     serverFrame(wsFin|wsContinuation, []byte("x")),
		"binary inside message":  join(serverFrame(wsBinary, nil), serverFrame(wsFin|wsBinary, nil)),
		"length with a high bit": {wsFin | wsBinary, 127, 0x80, 0, 0, 0, 0, 0, 0, 0},
	}
	for name, frame := range cases {
		t.Run(name, func(t *testing.T) {
			c := newWSConn(&scripted{chunks: [][]byte{join(serverFrame(wsFin|wsBinary, []byte("ok")), frame)}}, nil)
			got, _, err := drain(c, 64)
			if string(got) != "ok" || !errors.Is(err, ErrProtocol) {
				t.Fatalf("%q, %v", got, err)
			}
		})
	}
}

func TestWebSocketWritesOneMaskedFrameAndKeepsTheInput(t *testing.T) {
	for _, n := range []int{0, 1, 7, 8, 9, 125, 126, 65535, 65536, 2 << 20} {
		s := &scripted{}
		c := newWSConn(s, nil)
		in := bytes.Repeat([]byte{'a', 'b', 'c'}, n/3+1)[:n]
		keep := bytes.Clone(in)
		var masks [][]byte
		for i := 0; i < 100; i++ { // more frames than one refill of random masks serves
			s.wrote.Reset()
			if w, err := c.Write(in); w != n || err != nil {
				t.Fatalf("Write = %d %v", w, err)
			}
			frame := s.wrote.Bytes()
			masks = append(masks, bytes.Clone(frame[len(frame)-n-4:len(frame)-n]))
			first, got, err := readClientFrame(&s.wrote)
			if err != nil || first != wsFin|wsBinary || !bytes.Equal(got, keep) || s.wrote.Len() != 0 {
				t.Fatalf("n=%d: first %x, %d bytes, %v", n, first, len(got), err)
			}
			if n > 65535 {
				break
			}
		}
		if !bytes.Equal(in, keep) {
			t.Fatalf("n=%d: the input was changed", n)
		}
		if len(masks) > 1 && bytes.Equal(masks[0], masks[1]) {
			t.Fatalf("n=%d: the mask did not change", n)
		}
	}
}

func TestWebSocketPingIsAnsweredWithItsPayload(t *testing.T) {
	s := &scripted{chunks: [][]byte{serverFrame(wsFin|wsPing, []byte("marco"))}, pong: make(chan struct{}, 1)}
	c := newWSConn(s, nil)
	drain(c, 64)
	select {
	case <-s.pong:
	case <-time.After(5 * time.Second):
		t.Fatal("no pong")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	first, payload, err := readClientFrame(&s.wrote)
	if err != nil || first != wsFin|wsPong || string(payload) != "marco" {
		t.Fatalf("%x %q %v", first, payload, err)
	}
}

// The peer pings while a large write is blocked, and only reads after its ping and data were
// taken: the reader must not wait for the writer, and the pong must not tear the data frame.
func TestWebSocketPingDuringABlockedWrite(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	limit := time.Now().Add(10 * time.Second)
	client.SetDeadline(limit)
	server.SetDeadline(limit)
	c := newWSConn(client, nil)

	big := bytes.Repeat([]byte{'z'}, 100_000)
	wrote := make(chan error, 1)
	go func() {
		_, err := c.Write(big)
		wrote <- err
	}()
	var head [1]byte
	if _, err := io.ReadFull(server, head[:]); err != nil { // the write is now under way
		t.Fatal(err)
	}
	read := make(chan error, 1)
	go func() {
		p := make([]byte, 4)
		_, err := io.ReadFull(c, p)
		read <- err
	}()
	if _, err := server.Write(join(serverFrame(wsFin|wsPing, []byte("p")), serverFrame(wsFin|wsBinary, []byte("data")))); err != nil {
		t.Fatal(err)
	}
	if err := <-read; err != nil {
		t.Fatal(err)
	}
	from := io.MultiReader(bytes.NewReader(head[:]), server)
	if first, got, err := readClientFrame(from); err != nil || first != wsFin|wsBinary || !bytes.Equal(got, big) {
		t.Fatalf("data frame: %x, %d bytes, %v", first, len(got), err)
	}
	if first, got, err := readClientFrame(server); err != nil || first != wsFin|wsPong || string(got) != "p" {
		t.Fatalf("pong: %x %q %v", first, got, err)
	}
	if err := <-wrote; err != nil {
		t.Fatal(err)
	}
}

func TestWebSocketCloseSendsACloseFrameAndNeverBlocks(t *testing.T) {
	s := &scripted{Conn: nopConn{}}
	c := newWSConn(s, nil)
	noErr(t, c.Close())
	first, payload, err := readClientFrame(&s.wrote)
	if err != nil || first != wsFin|wsClose || !bytes.Equal(payload, []byte{3, 232}) {
		t.Fatalf("%x %v %v", first, payload, err)
	}

	client, server := net.Pipe() // nobody reads: every write blocks
	defer server.Close()
	stuck := newWSConn(client, nil)
	wrote := make(chan error, 1)
	go func() {
		_, err := stuck.Write([]byte("never read"))
		wrote <- err
	}()
	done := make(chan struct{})
	go func() {
		newWSConn(client, nil).Close() // its lock is free, the pipe is not
		stuck.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close blocked")
	}
	select {
	case err := <-wrote:
		if err == nil {
			t.Fatal("the blocked write succeeded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the blocked write did not end")
	}
}

type nopConn struct{ net.Conn }

func (nopConn) Close() error                     { return nil }
func (nopConn) SetWriteDeadline(time.Time) error { return nil }

// wsFake upgrades every request on port 0 and hands the connection to serve. reply, when not
// nil, writes the response itself.
type wsFake struct {
	url      string
	requests chan *http.Request
}

func acceptFor(r *http.Request) string {
	sum := sha1.Sum([]byte(r.Header.Get("Sec-WebSocket-Key") + wsGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

func switching(accept string) string {
	return "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n"
}

func newWSFake(t *testing.T, serve func(nc net.Conn, br *bufio.Reader, r *http.Request)) *wsFake {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	f := &wsFake{url: "ws://" + ln.Addr().String(), requests: make(chan *http.Request, 16)}
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer nc.Close()
				nc.SetDeadline(time.Now().Add(10 * time.Second))
				br := bufio.NewReader(nc)
				r, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				f.requests <- r
				serve(nc, br, r)
			}()
		}
	}()
	return f
}

func wsCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestWebSocketUpgradeRequestAndFirstFrame(t *testing.T) {
	commands := make(chan string, 4)
	f := newWSFake(t, func(nc net.Conn, br *bufio.Reader, r *http.Request) {
		// The first reply, split, shares a packet with the response header.
		io.WriteString(nc, switching(acceptFor(r))+string(serverFrame(wsBinary, []byte("+PO"))))
		for {
			_, payload, err := readClientFrame(br)
			if err != nil {
				return
			}
			commands <- string(payload)
			nc.Write(serverFrame(wsFin|wsContinuation, []byte("NG\r\n")))
		}
	})
	c, err := Connect(wsCtx(t), Options{WebSocketURL: strings.Replace(f.url, "//", "//bob:p%40ss@", 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	r := <-f.requests
	eq(t, r.Method, "GET")
	eq(t, r.URL.RequestURI(), "/ws")
	eq(t, r.Host, strings.TrimPrefix(f.url, "ws://"))
	eq(t, r.Header.Get("Connection"), "Upgrade")
	eq(t, r.Header.Get("Upgrade"), "websocket")
	eq(t, r.Header.Get("Sec-WebSocket-Version"), "13")
	eq(t, r.Header.Get("Authorization"), "Bearer bob:p@ss")
	if key, err := base64.StdEncoding.DecodeString(r.Header.Get("Sec-WebSocket-Key")); err != nil || len(key) != 16 {
		t.Fatalf("key %v %v", key, err)
	}
	eq(t, <-commands, "*1\r\n$4\r\nPING\r\n") // no AUTH before it
}

func TestWebSocketRefusedUpgrades(t *testing.T) {
	answer := func(reply string) *wsFake {
		return newWSFake(t, func(nc net.Conn, br *bufio.Reader, r *http.Request) { io.WriteString(nc, reply) })
	}
	refusal := func(status, body string) string {
		return "HTTP/1.1 " + status + "\r\nContent-Length: " + strconv.Itoa(len(body)) + "\r\n\r\n" + body
	}
	connect := func(f *wsFake) error {
		c, err := Connect(wsCtx(t), Options{WebSocketURL: f.url, Password: "secretword"})
		if err == nil {
			c.Close()
			t.Fatal("connected")
		}
		if strings.Contains(err.Error(), "secretword") {
			t.Fatalf("the error shows the password: %v", err)
		}
		return err
	}

	err := connect(answer(refusal("401 Unauthorized", `{"error":"WRONGPASS invalid username-password pair"}`)))
	var reply *Error
	if !errors.As(err, &reply) || reply.Msg != "WRONGPASS invalid username-password pair" || IsTransient(err) {
		t.Fatalf("401: %v", err)
	}
	err = connect(answer(refusal("503 Service Unavailable", `{"error":"ERR too many WebSockets"}`)))
	if errors.As(err, &reply) || !isConnectError(err) || !strings.Contains(err.Error(), "503") || !strings.Contains(err.Error(), "ERR too many WebSockets") {
		t.Fatalf("503: %v", err)
	}
	// An error body is read to 8 KiB and no further.
	err = connect(answer(refusal("502 Bad Gateway", strings.Repeat("x", 100_000))))
	if len(err.Error()) > 200 || !strings.Contains(err.Error(), "502") {
		t.Fatalf("502: %d bytes of error", len(err.Error()))
	}
	for name, response := range map[string]string{
		"wrong accept":  switching("bm90IHRoZSBrZXk="),
		"no upgrade":    "HTTP/1.1 101 Switching Protocols\r\n\r\n",
		"long header":   "HTTP/1.1 101 Switching Protocols\r\nX: " + strings.Repeat("x", 40_000) + "\r\n\r\n",
		"not http":      "-ERR unknown command\r\n\r\n",
		"closed midway": "HTTP/1.1 101",
	} {
		if err := connect(answer(response)); !isConnectError(err) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestWebSocketSilentServerHitsTheDialTimeout(t *testing.T) {
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	f := newWSFake(t, func(net.Conn, *bufio.Reader, *http.Request) { <-hold })
	_, err := Connect(context.Background(), Options{WebSocketURL: f.url, Password: "pw", DialTimeout: 200 * time.Millisecond})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func TestWebSocketAddressForms(t *testing.T) {
	cases := []struct {
		url, addr, host, path, token string
		secure                       bool
	}{
		{"ws://h", "h:80", "h", "/ws", "pw", false},
		{"ws://h/", "h:80", "h", "/ws", "pw", false},
		{"ws://h:80/ws", "h:80", "h", "/ws", "pw", false},
		{"wss://h", "h:443", "h", "/ws", "pw", true},
		{"wss://h:443/a/b?x=1", "h:443", "h", "/a/b?x=1", "pw", true},
		{"WSS://h:8443/r%2Fs", "h:8443", "h:8443", "/r%2Fs", "pw", true},
		{"ws://[::1]:7000", "[::1]:7000", "[::1]:7000", "/ws", "pw", false},
		{"ws://[::1]", "[::1]:80", "[::1]", "/ws", "pw", false},
	}
	for _, c := range cases {
		got, err := parseWebSocket(Options{WebSocketURL: c.url, Password: "pw"})
		if err != nil {
			t.Fatalf("%s: %v", c.url, err)
		}
		want := wsTarget{addr: c.addr, name: got.name, host: c.host, path: c.path, token: c.token, secure: c.secure}
		eq(t, *got, want)
	}
	tokens := []struct{ url, user, password, want string }{
		{"ws://u:p@h", "", "", "u:p"},
		{"ws://u:p@h", "v", "q", "v:q"},
		{"ws://u:p@h", "", "q", "u:q"},
		{"ws://:p%3Aq@h", "", "", "default:p:q"},
		{"ws://h", "", "a:b", "default:a:b"},
		{"ws://h", "u", "a:b", "u:a:b"},
	}
	for _, c := range tokens {
		got, err := parseWebSocket(Options{WebSocketURL: c.url, Username: c.user, Password: c.password})
		if err != nil {
			t.Fatalf("%s: %v", c.url, err)
		}
		eq(t, got.token, c.want)
	}
}

func TestWebSocketRejectedOptions(t *testing.T) {
	ok := Options{WebSocketURL: "ws://h", Password: "pw"}
	with := func(change func(*Options)) Options {
		o := ok
		change(&o)
		return o
	}
	cases := map[string]Options{
		"scheme":             with(func(o *Options) { o.WebSocketURL = "http://h" }),
		"no scheme":          with(func(o *Options) { o.WebSocketURL = "h:80" }),
		"no host":            with(func(o *Options) { o.WebSocketURL = "ws:///ws" }),
		"opaque":             with(func(o *Options) { o.WebSocketURL = "ws:h" }),
		"fragment":           with(func(o *Options) { o.WebSocketURL = "ws://h/ws#a" }),
		"empty fragment":     with(func(o *Options) { o.WebSocketURL = "ws://h/ws#" }),
		"port":               with(func(o *Options) { o.WebSocketURL = "ws://h:70000" }),
		"query with a space": with(func(o *Options) { o.WebSocketURL = "ws://h/ws?a=b c" }),
		"unparsable":         with(func(o *Options) { o.WebSocketURL = "ws://u:hidden/word@h" }),
		"no password":        with(func(o *Options) { o.Password = "" }),
		"user only":          with(func(o *Options) { o.Password, o.WebSocketURL = "", "ws://u@h" }),
		"space":              with(func(o *Options) { o.Password = "hidden word" }),
		"injection":          with(func(o *Options) { o.Password = "hidden\r\nX: y" }),
		"not ascii":          with(func(o *Options) { o.Password = "hidden\u00e9" }),
		"cluster":            with(func(o *Options) { o.Cluster = true }),
		"seeds":              with(func(o *Options) { o.Seeds = []string{"h:1", "h:2"} }),
		"sentinel":           with(func(o *Options) { o.SentinelMaster = "main" }),
		"replica reads":      with(func(o *Options) { o.ReadPolicy = ReadPreferReplica }),
		"tls with ws":        with(func(o *Options) { o.TLS = &tls.Config{} }),
	}
	for name, o := range cases {
		t.Run(name, func(t *testing.T) {
			dialed := false
			o.Dial = func(context.Context, string, string) (net.Conn, error) {
				dialed = true
				return nil, errors.New("dialed")
			}
			c := NewClient(o)
			defer c.Close()
			for i := 0; i < 2; i++ {
				err := c.Ping(wsCtx(t))
				if err == nil || dialed || !strings.HasPrefix(err.Error(), "ruvio: ") || strings.Contains(err.Error(), "hidden") {
					t.Fatalf("dialed %v: %v", dialed, err)
				}
			}
			if _, err := c.PubSub(wsCtx(t), 0); err == nil || dialed {
				t.Fatalf("PubSub: %v", err)
			}
		})
	}
}
