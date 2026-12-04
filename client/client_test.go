package client

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/iwang-1/parallax-kv/proto/kvpb"
)

// electingServer answers "not leader, leader unknown" until `until` has passed, then serves, which is
// what a cluster looks like while it re-elects after the leader is deposed.
type electingServer struct {
	kvpb.UnimplementedKVServiceServer
	until time.Time
	calls atomic.Int64
}

func (s *electingServer) hdr() *kvpb.ResponseHeader {
	s.calls.Add(1)
	return &kvpb.ResponseHeader{NotLeader: time.Now().Before(s.until)}
}

func (s *electingServer) Put(context.Context, *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	return &kvpb.PutResponse{Header: s.hdr(), Version: 1}, nil
}
func (s *electingServer) Get(context.Context, *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	return &kvpb.GetResponse{Header: s.hdr(), Found: true}, nil
}
func (s *electingServer) Delete(context.Context, *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	return &kvpb.DeleteResponse{Header: s.hdr()}, nil
}
func (s *electingServer) Cas(context.Context, *kvpb.CasRequest) (*kvpb.CasResponse, error) {
	return &kvpb.CasResponse{Header: s.hdr()}, nil
}

func startElecting(t *testing.T, electing time.Duration) (*electingServer, *Client) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	es := &electingServer{until: time.Now().Add(electing)}
	kvpb.RegisterKVServiceServer(srv, es)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	// Three entries, as in a 3-node cluster, so the client gets its usual 12 attempts.
	a := lis.Addr().String()
	c, err := Dial([]string{a, a, a})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return es, c
}

// Regression: with no leader hint the client used to retry all its attempts back to back, so a cluster that
// needed a few hundred milliseconds to elect failed the call with "no leader after N attempts" in microseconds.
func TestOperationsWaitOutAnElection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ops := map[string]func(*Client) error{
		"put":    func(c *Client) error { _, err := c.Put(ctx, "k", []byte("v")); return err },
		"get":    func(c *Client) error { _, err := c.Get(ctx, "k"); return err },
		"delete": func(c *Client) error { _, err := c.Delete(ctx, "k"); return err },
		"cas":    func(c *Client) error { _, err := c.Cas(ctx, "k", []byte("a"), []byte("b"), false); return err },
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			_, c := startElecting(t, 250*time.Millisecond)
			if err := op(c); err != nil {
				t.Fatalf("expected the call to outlast a 250ms election, got: %v", err)
			}
		})
	}
}

func TestGivesUpWhenNoLeaderEverAppears(t *testing.T) {
	es, c := startElecting(t, time.Hour)
	if _, err := c.Put(context.Background(), "k", []byte("v")); err == nil {
		t.Fatal("expected an error when no leader is ever elected")
	}
	if got := es.calls.Load(); got != int64(c.maxTry) {
		t.Fatalf("expected exactly %d attempts, made %d", c.maxTry, got)
	}
}

func TestContextCancelStopsTheWait(t *testing.T) {
	_, c := startElecting(t, time.Hour)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := c.Put(ctx, "k", []byte("v")); err == nil {
		t.Fatal("expected an error")
	}
	if time.Since(start) > time.Second {
		t.Fatalf("cancel was not honoured promptly: %v", time.Since(start))
	}
}
