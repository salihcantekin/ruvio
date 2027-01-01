// Copyright (c) 2026 Salih Cantekin. MIT License; see LICENSE.

package ruvio

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The WebSocket transport (see Options.WebSocketURL): RESP bytes travel in binary messages
// whose boundaries mean nothing, so a wsConn is just another net.Conn under conn.

const (
	wsContinuation = 0x0
	wsText         = 0x1
	wsBinary       = 0x2
	wsClose        = 0x8
	wsPing         = 0x9
	wsPong         = 0xA

	wsFin = 0x80

	wsMaxHeader    = 16 << 10
	wsMaxErrorBody = 8 << 10
	wsReadBuffer   = 4 << 10
	wsCloseWait    = 100 * time.Millisecond

	wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
)

// wsTarget is a parsed Options.WebSocketURL with the credential to send.
type wsTarget struct {
	addr   string // host:port to dial
	name   string // host name, for TLS
	host   string // Host header
	path   string // request target
	token  string
	secure bool
}

// parseWebSocket checks the options that go with Options.WebSocketURL. No error carries the
// URL or a credential.
func parseWebSocket(o Options) (*wsTarget, error) {
	bad := func(why string) (*wsTarget, error) {
		return nil, errors.New("ruvio: invalid WebSocketURL: " + why)
	}
	// url.Parse errors quote their input, which may hold the password.
	u, err := url.Parse(o.WebSocketURL)
	if err != nil {
		return bad("want ws://host[:port][/path] or wss://host[:port][/path]")
	}
	t := &wsTarget{secure: u.Scheme == "wss"}
	port := "80"
	if t.secure {
		port = "443"
	} else if u.Scheme != "ws" {
		return bad("the scheme must be ws or wss")
	}
	if strings.Contains(o.WebSocketURL, "#") {
		return bad("a fragment is not allowed")
	}
	if t.name = u.Hostname(); t.name == "" || u.Opaque != "" {
		return bad("the host is missing")
	}
	t.host = u.Host
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			return bad("bad port")
		}
		if p == port {
			t.host = strings.TrimSuffix(t.host, ":"+p)
		}
		port = p
	} else {
		t.host = strings.TrimSuffix(t.host, ":")
	}
	t.addr = net.JoinHostPort(t.name, port)
	if u.Path == "" || u.Path == "/" {
		u.Path, u.RawPath = "/ws", ""
	}
	if t.path = u.RequestURI(); strings.Contains(t.path, " ") {
		return bad("a space in the path or query must be percent-encoded")
	}

	switch {
	case o.Cluster:
		return nil, errors.New("ruvio: Cluster cannot be used with WebSocketURL")
	case len(o.Seeds) > 0:
		return nil, errors.New("ruvio: Seeds cannot be used with WebSocketURL")
	case o.SentinelMaster != "":
		return nil, errors.New("ruvio: SentinelMaster cannot be used with WebSocketURL")
	case o.ReadPolicy != ReadPrimary:
		return nil, errors.New("ruvio: ReadPolicy cannot be used with WebSocketURL")
	case o.TLS != nil && !t.secure:
		return nil, errors.New("ruvio: TLS is set but WebSocketURL is ws://; use wss://")
	}

	user, password := o.Username, o.Password
	if u.User != nil {
		if user == "" {
			user = u.User.Username()
		}
		if password == "" {
			password, _ = u.User.Password()
		}
	}
	if password == "" {
		return nil, errors.New("ruvio: WebSocketURL needs a password")
	}
	switch {
	case user != "":
		t.token = user + ":" + password
	case strings.Contains(password, ":"):
		t.token = "default:" + password
	default:
		t.token = password
	}
	for i := 0; i < len(t.token); i++ {
		if t.token[i] < 0x21 || t.token[i] > 0x7e {
			return nil, errors.New("ruvio: the user name and password for a WebSocket must be visible ASCII (no spaces)")
		}
	}
	return t, nil
}

// dialWebSocket opens TCP (with Options.Dial when set), TLS for wss and the upgrade, all
// bounded by ctx. A refused credential is returned as *Error.
func (c *Client) dialWebSocket(ctx context.Context) (net.Conn, error) {
	t := c.ws
	var nc net.Conn
	var err error
	if c.opts.Dial != nil {
		nc, err = c.opts.Dial(ctx, "tcp", t.addr)
	} else {
		var d net.Dialer
		nc, err = d.DialContext(ctx, "tcp", t.addr)
	}
	if err != nil {
		return nil, err
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	if _, done := nc.(*tls.Conn); t.secure && !done {
		var cfg *tls.Config
		if c.opts.TLS != nil {
			cfg = c.opts.TLS.Clone()
		} else {
			cfg = &tls.Config{}
		}
		if cfg.ServerName == "" {
			cfg.ServerName = t.name
		}
		cfg.NextProtos = nil // an upgrade needs HTTP/1.1; never offer h2
		tc := tls.Client(nc, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			nc.Close()
			return nil, err
		}
		nc = tc
	}
	stop := context.AfterFunc(ctx, func() { nc.SetDeadline(time.Unix(1, 0)) })
	w, err := t.upgrade(nc)
	if !stop() {
		err = ctx.Err()
	}
	if err != nil {
		nc.Close()
		return nil, err
	}
	return w, nil
}

// upgrade sends the request and checks the response. Bytes that follow the response header
// are the start of the first frame and go to the wsConn.
func (t *wsTarget) upgrade(nc net.Conn) (*wsConn, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	key := base64.StdEncoding.EncodeToString(nonce[:])
	req := "GET " + t.path + " HTTP/1.1\r\nHost: " + t.host +
		"\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: " + key +
		"\r\nAuthorization: Bearer " + t.token + "\r\n\r\n"
	if _, err := io.WriteString(nc, req); err != nil {
		return nil, err
	}

	buf := make([]byte, 0, wsReadBuffer)
	end := 0
	for end == 0 {
		if len(buf) == cap(buf) {
			if len(buf) >= wsMaxHeader {
				return nil, fmt.Errorf("%w: the upgrade response header exceeds 16 KiB", ErrProtocol)
			}
			buf = append(make([]byte, 0, 2*cap(buf)), buf...)
		}
		n, err := nc.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if i := bytes.Index(buf, []byte("\r\n\r\n")); i >= 0 {
			end = i + 4
		} else if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, fmt.Errorf("ruvio: websocket upgrade: %w", err)
		}
	}

	// nc is read only for the rest of an error body: the header is complete in buf.
	res, err := http.ReadResponse(bufio.NewReader(io.MultiReader(bytes.NewReader(buf), nc)), nil)
	if err != nil {
		return nil, fmt.Errorf("%w: bad upgrade response: %v", ErrProtocol, err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusSwitchingProtocols {
		var body struct {
			Error string `json:"error"`
		}
		raw, _ := io.ReadAll(io.LimitReader(res.Body, wsMaxErrorBody))
		_ = json.Unmarshal(raw, &body)
		if res.StatusCode == http.StatusUnauthorized {
			if body.Error == "" {
				body.Error = "NOAUTH the WebSocket upgrade was refused (HTTP 401)"
			}
			return nil, &Error{Msg: body.Error}
		}
		if body.Error != "" {
			body.Error = ": " + body.Error
		}
		return nil, fmt.Errorf("ruvio: websocket upgrade refused: HTTP %s%s", res.Status, body.Error)
	}
	accept := sha1.Sum([]byte(key + wsGUID))
	if !strings.EqualFold(res.Header.Get("Upgrade"), "websocket") || !hasToken(res.Header.Values("Connection"), "upgrade") ||
		res.Header.Get("Sec-WebSocket-Accept") != base64.StdEncoding.EncodeToString(accept[:]) {
		return nil, fmt.Errorf("%w: the server's upgrade response is not a valid WebSocket accept", ErrProtocol)
	}
	return newWSConn(nc, buf[end:]), nil
}

func hasToken(values []string, token string) bool {
	for _, v := range values {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

// wsConn carries a byte stream in binary messages over an upgraded connection. Deadlines and
// addresses are those of the connection underneath. Like conn it expects one reader at a time;
// Write and Close may be called from anywhere.
type wsConn struct {
	net.Conn

	// read state. A frame header is consumed only once it is complete, so a read deadline
	// that expires inside one loses nothing.
	buf        []byte
	r, w       int
	remaining  uint64 // payload of the current data frame still to deliver
	fragmented bool
	rerr       error // close frame or protocol error

	wmu   sync.Mutex // one whole frame at a time
	wbuf  []byte
	werr  error // a frame may be torn: nothing can follow it
	masks [256]byte
	used  int // bytes of masks consumed

	pmu     sync.Mutex
	pong    []byte
	ponging bool // a goroutine is on its way to send pong

	closeOnce sync.Once
	closeErr  error
}

// newWSConn wraps nc; early holds bytes already read past the upgrade response.
func newWSConn(nc net.Conn, early []byte) *wsConn {
	c := &wsConn{Conn: nc, buf: make([]byte, max(wsReadBuffer, len(early)))}
	c.w = copy(c.buf, early)
	c.used = len(c.masks)
	return c
}

// Read copies payload into p. A large payload is read straight into p.
func (c *wsConn) Read(p []byte) (int, error) {
	n := 0
	for n < len(p) {
		if c.rerr != nil {
			if n > 0 {
				break
			}
			return 0, c.rerr
		}
		if c.remaining > 0 {
			if c.r < c.w {
				avail := c.buf[c.r:c.w]
				if uint64(len(avail)) > c.remaining {
					avail = avail[:c.remaining]
				}
				k := copy(p[n:], avail)
				c.r += k
				c.remaining -= uint64(k)
				n += k
				continue
			}
			if n > 0 {
				break
			}
			if len(p) >= len(c.buf) {
				dst := p
				if uint64(len(dst)) > c.remaining {
					dst = dst[:c.remaining]
				}
				k, err := c.Conn.Read(dst)
				c.remaining -= uint64(k)
				if k > 0 {
					return k, nil
				}
				return 0, err
			}
		} else if c.frame() {
			continue
		} else if n > 0 {
			break
		}
		if err := c.fill(); err != nil {
			return 0, err
		}
	}
	return n, nil
}

func (c *wsConn) fill() error {
	if c.r == c.w {
		c.r, c.w = 0, 0
	} else if c.r > 0 {
		c.w = copy(c.buf, c.buf[c.r:c.w])
		c.r = 0
	}
	n, err := c.Conn.Read(c.buf[c.w:])
	c.w += n
	if n > 0 {
		return nil
	}
	return err
}

// frame consumes the next frame header, and the whole frame for a control frame. false means
// more bytes are needed.
func (c *wsConn) frame() bool {
	b := c.buf[c.r:c.w]
	if len(b) < 2 {
		return false
	}
	opcode, fin, size := b[0]&0x0f, b[0]&wsFin != 0, uint64(b[1]&0x7f)
	switch {
	case b[0]&0x70 != 0:
		return c.protocol("reserved bits are set")
	case b[1]&0x80 != 0:
		return c.protocol("the server sent a masked frame")
	}
	head := 2
	if opcode >= wsClose {
		if !fin || size > 125 {
			return c.protocol("bad control frame")
		}
		if len(b) < head+int(size) {
			return false
		}
		payload := b[head : head+int(size)]
		switch opcode {
		case wsPing:
			c.answerPing(payload)
		case wsPong:
		case wsClose:
			c.rerr = io.EOF
		default:
			return c.protocol("unknown opcode")
		}
		c.r += head + int(size)
		return true
	}
	switch size {
	case 126:
		if head = 4; len(b) < head {
			return false
		}
		size = uint64(binary.BigEndian.Uint16(b[2:]))
	case 127:
		if head = 10; len(b) < head {
			return false
		}
		if size = binary.BigEndian.Uint64(b[2:]); size>>63 != 0 {
			return c.protocol("bad frame length")
		}
	}
	switch {
	case opcode == wsBinary && !c.fragmented, opcode == wsContinuation && c.fragmented:
		c.fragmented = !fin
	case opcode == wsText:
		return c.protocol("the server sent a text frame")
	default:
		return c.protocol("unexpected frame")
	}
	c.r += head
	c.remaining = size
	return true
}

func (c *wsConn) protocol(why string) bool {
	c.rerr = fmt.Errorf("%w: websocket: %s", ErrProtocol, why)
	return true
}

// answerPing queues the pong on its own goroutine: the reader must not wait for a data frame
// being written, which may itself be waiting for the server to be read from.
func (c *wsConn) answerPing(payload []byte) {
	c.pmu.Lock()
	defer c.pmu.Unlock()
	c.pong = append(c.pong[:0], payload...) // only the newest ping needs an answer
	if !c.ponging {
		c.ponging = true
		go c.sendPong()
	}
}

func (c *wsConn) sendPong() {
	var payload [125]byte
	c.wmu.Lock()
	defer c.wmu.Unlock()
	c.pmu.Lock()
	n := copy(payload[:], c.pong)
	c.ponging = false
	c.pmu.Unlock()
	if err := c.writeFrame(wsPong, payload[:n]); err != nil {
		c.Conn.Close()
	}
}

// Write sends p as one binary message. p is not modified.
func (c *wsConn) Write(p []byte) (int, error) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if err := c.writeFrame(wsBinary, p); err != nil {
		return 0, err
	}
	return len(p), nil
}

// writeFrame writes one masked final frame with one Write. The caller holds wmu.
func (c *wsConn) writeFrame(opcode byte, p []byte) error {
	if c.werr != nil {
		return c.werr
	}
	if c.used == len(c.masks) {
		if _, err := rand.Read(c.masks[:]); err != nil {
			return err
		}
		c.used = 0
	}
	mask := c.masks[c.used : c.used+4]
	c.used += 4

	f := append(c.wbuf[:0], wsFin|opcode)
	switch n := len(p); {
	case n < 126:
		f = append(f, 0x80|byte(n))
	case n <= 0xffff:
		f = binary.BigEndian.AppendUint16(append(f, 0x80|126), uint16(n))
	default:
		f = binary.BigEndian.AppendUint64(append(f, 0x80|127), uint64(n))
	}
	f = append(f, mask...)
	head := len(f)
	if cap(f) < head+len(p) {
		f = append(make([]byte, 0, head+len(p)), f...)
	}
	f = f[:head+len(p)]
	maskBytes(f[head:], p, mask)
	if cap(f) > 1<<20 {
		c.wbuf = nil // release a buffer grown by a big command
	} else {
		c.wbuf = f
	}
	_, err := c.Conn.Write(f)
	c.werr = err
	return err
}

// maskBytes writes src XOR the repeated mask to dst, eight bytes at a time.
func maskBytes(dst, src, mask []byte) {
	m := uint64(binary.LittleEndian.Uint32(mask))
	m |= m << 32
	dst = dst[:len(src)]
	for len(src) >= 8 {
		binary.LittleEndian.PutUint64(dst, binary.LittleEndian.Uint64(src)^m)
		dst, src = dst[8:], src[8:]
	}
	for i := range src {
		dst[i] = src[i] ^ mask[i&3]
	}
}

// Close sends a close frame when that cannot block, then closes the connection.
func (c *wsConn) Close() error {
	c.closeOnce.Do(func() {
		// A writer that holds the lock may be stuck; closing under it releases it.
		if c.wmu.TryLock() {
			c.Conn.SetWriteDeadline(time.Now().Add(wsCloseWait))
			_ = c.writeFrame(wsClose, []byte{0x03, 0xe8}) // 1000, normal closure
			c.wmu.Unlock()
		}
		c.closeErr = c.Conn.Close()
	})
	return c.closeErr
}
