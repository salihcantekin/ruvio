package ruvio

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestWithFallbackRunsForAnOutageOnly(t *testing.T) {
	cases := []struct {
		err    error
		outage bool
	}{
		{&Error{Msg: "LOADING dataset"}, true},
		{&Error{Msg: "MASTERDOWN link"}, true},
		{&Error{Msg: "CLUSTERDOWN down"}, true},
		{context.DeadlineExceeded, true},
		{ErrClosed, true},
		{&Error{Msg: "TRYAGAIN moving"}, false},
		{&Error{Msg: "READONLY replica"}, false},
		{&Error{Msg: "NOREPLICAS"}, false},
		{&Error{Msg: "WRONGTYPE key"}, false},
		{context.Canceled, false},
		{errors.New("other"), false},
	}
	for _, c := range cases {
		got, err := WithFallback(context.Background(),
			func(context.Context) (string, error) { return "", c.err },
			func(context.Context, error) (string, error) { return "fallback", nil })
		if IsOutage(c.err) != c.outage || (got == "fallback") != c.outage || (err == nil) != c.outage {
			t.Fatalf("%v: IsOutage=%v got=%q err=%v", c.err, IsOutage(c.err), got, err)
		}
	}
}

func TestWithFallbackDoesNotRunAfterTheCallerCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := WithFallback(ctx,
		func(context.Context) (int, error) { return 0, ErrClosed },
		func(context.Context, error) (int, error) { t.Fatal("fallback ran"); return 0, nil })
	if !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestWithFallbackForAServerThatDropsTheConnection(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	got, err := WithFallback(ctx,
		func(ctx context.Context) (string, error) {
			c, err := Connect(ctx, Options{Addr: listener.Addr().String()})
			if err != nil {
				return "", err
			}
			defer c.Close()
			value, _, err := c.Get(ctx, "key")
			return value, err
		},
		func(context.Context, error) (string, error) { return "fallback", nil })

	if err != nil || got != "fallback" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestLiveWithFallbackLeavesWrongTypeToTheCaller(t *testing.T) {
	c, ctx := live(t)
	must[int64](t)(c.RPush(ctx, "fallback:list", "a"))

	_, err := WithFallback(ctx,
		func(ctx context.Context) (string, error) {
			value, _, err := c.Get(ctx, "fallback:list")
			return value, err
		},
		func(context.Context, error) (string, error) { t.Fatal("fallback ran"); return "", nil })

	var reply *Error
	if !errors.As(err, &reply) || reply.Prefix() != "WRONGTYPE" {
		t.Fatal(err)
	}
}
