// Copyright (c) 2026 Salih Cantekin. MIT License; see LICENSE.

package ruvio

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"
)

// These tests need the HTTP gateway scripts/run_with_servers.sh starts: RUVIO_WS_URL,
// RUVIO_WSS_URL (with RUVIO_TLS_CA) and RUVIO_WS_PASSWORD. They skip without them.

func wsLive(t *testing.T, urlVar string, o Options) (*Client, context.Context) {
	t.Helper()
	o.WebSocketURL, o.Password = tlsEnv(t, urlVar), tlsEnv(t, "RUVIO_WS_PASSWORD")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	c, err := Connect(ctx, o)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(); cancel() })
	return c, ctx
}

func wsValue(t *testing.T, c *Client, ctx context.Context, key, want string) {
	t.Helper()
	v, ok, err := c.Get(ctx, key)
	if err != nil || !ok || v != want {
		t.Fatalf("Get %s = %d bytes, %v %v; want %d bytes", key, len(v), ok, err, len(want))
	}
}

func TestLiveWebSocketCommandsAndPipeline(t *testing.T) {
	c, ctx := wsLive(t, "RUVIO_WS_URL", Options{})
	noErr(t, c.Set(ctx, "ws:k", "v"))
	wsValue(t, c, ctx, "ws:k", "v")
	vals, err := c.Pipelined(ctx, func(p *Pipeline) {
		p.Set("ws:p", "1")
		p.Incr("ws:p")
		p.Get("ws:p")
	})
	if err != nil || len(vals) != 3 || vals[2].Str() != "2" {
		t.Fatalf("pipeline %v %v", vals, err)
	}
	// Many replies share messages and one value spans several.
	big := strings.Repeat("0123456789", 30_000)
	noErr(t, c.Set(ctx, "ws:big", big))
	for i := 0; i < 3; i++ {
		wsValue(t, c, ctx, "ws:big", big)
	}
	errs := make(chan error, 16)
	for w := 0; w < cap(errs); w++ {
		go func(w int) {
			key := "ws:conc:" + strconv.Itoa(w)
			var err error
			for i := 0; i < 100 && err == nil; i++ {
				want := key + ":" + strconv.Itoa(i)
				if err = c.Set(ctx, key, want); err == nil {
					var got string
					if got, _, err = c.Get(ctx, key); err == nil && got != want {
						err = errors.New("out-of-order reply")
					}
				}
			}
			errs <- err
		}(w)
	}
	for w := 0; w < cap(errs); w++ {
		noErr(t, <-errs)
	}
}

func TestLiveWebSocketTransaction(t *testing.T) {
	c, ctx := wsLive(t, "RUVIO_WS_URL", Options{})
	noErr(t, c.Set(ctx, "ws:tx", "5"))
	res, err := c.Transaction(ctx, func(p *Pipeline) { p.Incr("ws:tx"); p.Get("ws:tx") })
	if err != nil || len(res) != 2 || res[1].Str() != "6" {
		t.Fatalf("transaction %v %v", res, err)
	}
}

func TestLiveWebSocketBlockingPop(t *testing.T) {
	c, ctx := wsLive(t, "RUVIO_WS_URL", Options{})
	_, err := c.Del(ctx, "ws:queue")
	noErr(t, err)
	type popped struct {
		v   KeyValue
		ok  bool
		err error
	}
	got := make(chan popped, 1)
	go func() {
		v, ok, err := c.BLPop(ctx, 10*time.Second, "ws:queue")
		got <- popped{v, ok, err}
	}()
	// The shared connection keeps working while the pop waits on its own one.
	noErr(t, c.Ping(ctx))
	_, err = c.Do(ctx, "RPUSH", "ws:queue", "job")
	noErr(t, err)
	if p := <-got; p.err != nil || !p.ok || p.v.Value != "job" {
		t.Fatalf("BLPOP %+v", p)
	}
}

func TestLiveWebSocketPubSub(t *testing.T) {
	c, ctx := wsLive(t, "RUVIO_WS_URL", Options{})
	ps, err := c.PubSub(ctx, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer ps.Close()
	noErr(t, ps.Subscribe(ctx, "ws:ch"))
	if n, err := c.Publish(ctx, "ws:ch", "hi"); err != nil || n < 1 {
		t.Fatalf("Publish = %d %v", n, err)
	}
	select {
	case m := <-ps.Channel():
		eq(t, m.Payload, "hi")
	case <-ctx.Done():
		t.Fatal("no message")
	}
}

func TestLiveWebSocketWrongPasswordIsAServerError(t *testing.T) {
	url := tlsEnv(t, "RUVIO_WS_URL")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, err := Connect(ctx, Options{WebSocketURL: url, Password: "not-the-password"})
	if err == nil {
		c.Close()
		t.Fatal("connected with a wrong password")
	}
	var reply *Error
	if !errors.As(err, &reply) || IsTransient(err) {
		t.Fatalf("got %T %v", err, err)
	}
	t.Log(err)
}

func TestLiveWebSocketSelectsTheDatabase(t *testing.T) {
	c3, ctx := wsLive(t, "RUVIO_WS_URL", Options{DB: 3, ClientName: "ws-db"})
	c0, _ := wsLive(t, "RUVIO_WS_URL", Options{})
	noErr(t, c3.Set(ctx, "ws:db", "three"))
	wsValue(t, c3, ctx, "ws:db", "three")
	if _, ok, err := c0.Get(ctx, "ws:db"); err != nil || ok {
		t.Fatalf("database 0 sees the key: %v %v", ok, err)
	}
}

func TestLiveWebSocketOverTLS(t *testing.T) {
	c, ctx := wsLive(t, "RUVIO_WSS_URL", Options{TLS: &tls.Config{RootCAs: tlsRoots(t), NextProtos: []string{"h2"}}})
	big := strings.Repeat("s", 300_000)
	noErr(t, c.Set(ctx, "ws:tls", big))
	wsValue(t, c, ctx, "ws:tls", big)

	// The system roots do not know the test CA.
	bad, err := Connect(ctx, Options{WebSocketURL: tlsEnv(t, "RUVIO_WSS_URL"), Password: tlsEnv(t, "RUVIO_WS_PASSWORD")})
	if err == nil {
		bad.Close()
		t.Fatal("connected without the CA")
	}
	if !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("expected a certificate error, got %v", err)
	}
}

func TestLiveWebSocketCustomDialSuppliesTheTCPConnection(t *testing.T) {
	dials := make(chan string, 8)
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials <- network + " " + addr
		var d net.Dialer
		return d.DialContext(ctx, network, addr)
	}
	c, ctx := wsLive(t, "RUVIO_WSS_URL", Options{Dial: dial, TLS: &tls.Config{RootCAs: tlsRoots(t)}})
	noErr(t, c.Ping(ctx))
	if got := <-dials; !strings.HasPrefix(got, "tcp 127.0.0.1:") {
		t.Fatalf("dialed %q", got)
	}
}

func TestLiveWebSocketReconnectsAfterTheConnectionIsKilled(t *testing.T) {
	c, ctx := wsLive(t, "RUVIO_WS_URL", Options{})
	killer, _ := wsLive(t, "RUVIO_WS_URL", Options{})
	noErr(t, c.Set(ctx, "ws:again", "v"))
	id, err := c.Do(ctx, "CLIENT", "ID")
	noErr(t, err)
	old := c.cur.Load()
	n, err := killer.ClientKill(ctx, ClientKillOptions{ID: id.Int})
	if err != nil || n != 1 {
		t.Fatalf("CLIENT KILL = %d %v", n, err)
	}
	// Nothing is pending on it: the close is still noticed.
	for !old.dead.Load() {
		if ctx.Err() != nil {
			t.Fatal("the closed connection was not noticed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	wsValue(t, c, ctx, "ws:again", "v")
	if c.cur.Load() == old {
		t.Fatal("still on the killed connection")
	}
}

func TestLiveWebSocketExpiredCommandLeavesTheConnectionUsable(t *testing.T) {
	c, ctx := wsLive(t, "RUVIO_WS_URL", Options{})
	cn, err := c.Conn(ctx)
	noErr(t, err)
	defer cn.Close()
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if _, err := cn.Do(short, "BLPOP", "ws:nothing", 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("BLPOP = %v", err)
	}
	// The late reply is swallowed and the next command gets its own.
	v, err := cn.Do(ctx, "ECHO", "after")
	noErr(t, err)
	eq(t, v.Str(), "after")
}
