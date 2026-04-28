package rpctransport

import (
	"context"

	"github.com/ndbeloved/internals/log"
	"github.com/ndbeloved/internals/peer"
)

type RequestVoteRequest struct {
	Term         uint64
	CandidateId  string
	LastLogIndex uint64
	LastLogTerm  uint64
}

type RequestVoteResponse struct {
	Term        uint64
	VoteGranted bool
}

type RequestVoteRPC struct {
	Req  RequestVoteRequest
	Resp chan RequestVoteResponse
}

func (RequestVoteRPC) isRpc() {}

type RequestVoteResult struct {
	Peer peer.Peer
	Resp RequestVoteResponse
}

func (RequestVoteResult) isRpc() {}

type AppendEntriesRequest struct {
	Term         uint64
	LeaderId     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []log.LogEntry
	LeaderCommit uint64
}

type AppendEntriesResponse struct {
	Term    uint64
	Success bool
}

type AppendEntriesRPC struct {
	Req  AppendEntriesRequest
	Resp chan AppendEntriesResponse
}

func (AppendEntriesRPC) isRpc() {}

type AppendEntriesResult struct {
	Peer peer.Peer
	Resp AppendEntriesResponse
}

func (AppendEntriesResult) isRpc() {}

type RPC interface {
	isRpc()
}

type RpcTransport interface {
	RequestVote(ctx context.Context, peer peer.Peer, req RequestVoteRequest) (RequestVoteResponse, error)
	AppendEntries(ctx context.Context, peer peer.Peer, req AppendEntriesRequest) (AppendEntriesResponse, error)
}
