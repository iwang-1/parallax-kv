package server

import (
	"context"

	"github.com/iwang-1/parallax-kv/kv"
	"github.com/iwang-1/parallax-kv/proto/kvpb"
	"github.com/iwang-1/parallax-kv/raft"
)

type kvService struct {
	kvpb.UnimplementedKVServiceServer
	s *Server
}

func (k *kvService) redirectHeader(leaderID uint64) *kvpb.ResponseHeader {
	h := &kvpb.ResponseHeader{NotLeader: true, LeaderId: leaderID}
	if addr, ok := k.s.cfg.ClientAddrs[leaderID]; ok {
		h.LeaderAddr = addr
	}
	return h
}

func (k *kvService) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	r, ok := k.s.submit(ctx, &request{kind: reqRead, key: req.GetKey()})
	if !ok {
		return nil, ctx.Err()
	}
	if r.notLeader {
		return &kvpb.GetResponse{Header: k.redirectHeader(r.leaderID)}, nil
	}
	resp := &kvpb.GetResponse{Header: &kvpb.ResponseHeader{}}
	if r.res.Status == kv.StatusOK {
		resp.Found = true
		resp.Value = r.res.Value
		resp.Version = r.res.Version
	}
	return resp, nil
}

func (k *kvService) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	cmd := kv.Command{
		ClientID: req.GetHeader().GetClientId(),
		Seq:      req.GetHeader().GetSeq(),
		Op:       kv.OpPut,
		Key:      req.GetKey(),
		Value:    req.GetValue(),
	}
	r, ok := k.s.submit(ctx, &request{kind: reqPropose, cmd: cmd})
	if !ok {
		return nil, ctx.Err()
	}
	if r.notLeader {
		return &kvpb.PutResponse{Header: k.redirectHeader(r.leaderID)}, nil
	}
	return &kvpb.PutResponse{Header: &kvpb.ResponseHeader{}, Version: r.res.Version}, nil
}

func (k *kvService) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	cmd := kv.Command{
		ClientID: req.GetHeader().GetClientId(),
		Seq:      req.GetHeader().GetSeq(),
		Op:       kv.OpDelete,
		Key:      req.GetKey(),
	}
	r, ok := k.s.submit(ctx, &request{kind: reqPropose, cmd: cmd})
	if !ok {
		return nil, ctx.Err()
	}
	if r.notLeader {
		return &kvpb.DeleteResponse{Header: k.redirectHeader(r.leaderID)}, nil
	}
	return &kvpb.DeleteResponse{Header: &kvpb.ResponseHeader{}, Found: r.res.Status == kv.StatusOK}, nil
}

func (k *kvService) Cas(ctx context.Context, req *kvpb.CasRequest) (*kvpb.CasResponse, error) {
	cmd := kv.Command{
		ClientID: req.GetHeader().GetClientId(),
		Seq:      req.GetHeader().GetSeq(),
		Op:       kv.OpCAS,
		Key:      req.GetKey(),
		Value:    req.GetValue(),
	}
	// Expect_absent selects the create-if-absent variant (nil Expect); an explicit Expect otherwise.
	if !req.GetExpectAbsent() {
		// Preserve nil-vs-empty: an empty non-nil Expect means "current value
		// must be empty bytes", distinct from create-if-absent.
		exp := req.GetExpect()
		if exp == nil {
			exp = []byte{}
		}
		cmd.Expect = exp
	}
	r, ok := k.s.submit(ctx, &request{kind: reqPropose, cmd: cmd})
	if !ok {
		return nil, ctx.Err()
	}
	if r.notLeader {
		return &kvpb.CasResponse{Header: k.redirectHeader(r.leaderID)}, nil
	}
	resp := &kvpb.CasResponse{
		Header:  &kvpb.ResponseHeader{},
		Swapped: r.res.Status == kv.StatusOK,
		Version: r.res.Version,
	}
	if r.res.Status == kv.StatusCASMismatch {
		resp.Current = r.res.Value
	}
	return resp, nil
}

func (k *kvService) Reconfigure(ctx context.Context, req *kvpb.ReconfigureRequest) (*kvpb.ReconfigureResponse, error) {
	op := raft.ConfRemove
	if req.GetAdd() {
		op = raft.ConfAdd
	}
	r, ok := k.s.submit(ctx, &request{kind: reqConf, op: op, node: req.GetNodeId()})
	if !ok {
		return nil, ctx.Err()
	}
	if r.notLeader {
		return &kvpb.ReconfigureResponse{Header: k.redirectHeader(r.leaderID)}, nil
	}
	resp := &kvpb.ReconfigureResponse{Header: &kvpb.ResponseHeader{}}
	if r.err != nil {
		resp.Error = r.err.Error()
	}
	return resp, nil
}
