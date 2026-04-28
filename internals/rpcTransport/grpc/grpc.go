package grpc

import (
	"context"
	"net"

	lg "log"

	interfacecore "github.com/ndbeloved/internals/core/interface_core"
	"github.com/ndbeloved/internals/log"
	rc "github.com/ndbeloved/internals/rpcTransport"
	"github.com/ndbeloved/internals/rpcTransport/pb"
	"google.golang.org/grpc"
)

type GRPCTransport struct {
	pb.UnimplementedRaftServiceServer
	node interfacecore.Node
}

func (t *GRPCTransport) RequestVote(ctx context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	respCh := make(chan rc.RequestVoteResponse)
	rpcCh := t.node.GetChan()

	rpcCh <- rc.RequestVoteRPC{
		Req: rc.RequestVoteRequest{
			Term:         req.Term,
			CandidateId:  req.CandidateId,
			LastLogIndex: req.LastLogIndex,
			LastLogTerm:  req.LastLogTerm,
		},
		Resp: respCh,
	}

	resp := <-respCh

	return &pb.RequestVoteResponse{
		Term:        resp.Term,
		VoteGranted: resp.VoteGranted,
	}, nil
}

func (t *GRPCTransport) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	respCh := make(chan rc.AppendEntriesResponse)
	rpcCh := t.node.GetChan()
	select {
	case rpcCh <- rc.AppendEntriesRPC{Req: convertAppendEntries(req), Resp: respCh}:
	case <-ctx.Done():
		lg.Printf("[DEBUG] AppendEntries: DROPPED - context expired waiting for rpcCh")
		return nil, ctx.Err()
	}
	resp := <-respCh
	return &pb.AppendEntriesResponse{
		Term:    resp.Term,
		Success: resp.Success,
	}, nil
}

func convertAppendEntries(req *pb.AppendEntriesRequest) rc.AppendEntriesRequest {
	entries := make([]log.LogEntry, len(req.Entries))

	for i, e := range req.Entries {
		entries[i] = log.LogEntry{
			Index:   e.Index,
			Term:    e.Term,
			Command: e.Command,
		}
	}

	return rc.AppendEntriesRequest{
		Term:         req.Term,
		LeaderId:     req.LeaderId,
		PrevLogIndex: req.PrevLogIndex,
		PrevLogTerm:  req.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: req.LeaderCommit,
	}
}

func StartServer(node interfacecore.Node, port string) error {
	lis, err := net.Listen("tcp", port)
	if err != nil {
		return err
	}

	server := grpc.NewServer()
	transport := &GRPCTransport{node: node}
	pb.RegisterRaftServiceServer(server, transport)
	return server.Serve(lis)
}
