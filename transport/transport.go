// Package transport defines how production nodes exchange raft Messages.
package transport

import "github.com/iwang-1/parallax-kv/raft"

// Transport moves raft messages between peers.
type Transport interface {
	Send(msgs []raft.Message)
	Recv() <-chan raft.Message
}
