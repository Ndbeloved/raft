package grpc

import (
	"context"
	"fmt"

	"github.com/ndbeloved/internals/peer"
	rc "github.com/ndbeloved/internals/rpcTransport"
	"github.com/ndbeloved/internals/rpcTransport/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type GRPCClient struct {
	clients map[string]pb.RaftServiceClient
}

func NewGRPCClient(peers []peer.Peer) (*GRPCClient, error) {
	clients := make(map[string]pb.RaftServiceClient)

	for _, p := range peers {
		conn, err := grpc.NewClient(p.Address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return nil, err
		}
		clients[p.Id] = pb.NewRaftServiceClient(conn)
	}
	return &GRPCClient{clients: clients}, nil
}

func (c *GRPCClient) RequestVote(ctx context.Context, peer peer.Peer, req rc.RequestVoteRequest) (rc.RequestVoteResponse, error) {
	client, ok := c.clients[peer.Id]
	if !ok {
		return rc.RequestVoteResponse{}, fmt.Errorf("no client for peer %s\n", peer.Id)
	}
	resp, err := client.RequestVote(ctx, &pb.RequestVoteRequest{
		Term:         req.Term,
		CandidateId:  req.CandidateId,
		LastLogIndex: req.LastLogIndex,
		LastLogTerm:  req.LastLogTerm,
	})
	if err != nil {
		return rc.RequestVoteResponse{}, err
	}
	return rc.RequestVoteResponse{
		Term:        resp.Term,
		VoteGranted: resp.VoteGranted,
	}, nil
}

func (c *GRPCClient) AppendEntries(ctx context.Context, peer peer.Peer, req rc.AppendEntriesRequest) (rc.AppendEntriesResponse, error) {
	client, ok := c.clients[peer.Id]
	if !ok {
		return rc.AppendEntriesResponse{}, fmt.Errorf("no client for peer %s\n", peer.Id)
	}
	resp, err := client.AppendEntries(ctx, toProtoAppendEntries(req))
	if err != nil {
		return rc.AppendEntriesResponse{}, err
	}

	return rc.AppendEntriesResponse{
		Term:    resp.Term,
		Success: resp.Success,
	}, nil
}

func toProtoAppendEntries(req rc.AppendEntriesRequest) *pb.AppendEntriesRequest {
	entries := make([]*pb.LogEntry, len(req.Entries))

	for i, e := range req.Entries {
		entries[i] = &pb.LogEntry{
			Index:   e.Index,
			Term:    e.Term,
			Command: e.Command,
		}
	}

	return &pb.AppendEntriesRequest{
		Term:         req.Term,
		LeaderId:     req.LeaderId,
		PrevLogIndex: req.PrevLogIndex,
		PrevLogTerm:  req.PrevLogTerm,
		Entries:      entries,
		LeaderCommit: req.LeaderCommit,
	}
}
