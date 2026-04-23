package rpctransport

import (
	"context"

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

type AppendEntriesRequest[T any] struct {
	Term         uint64
	LeaderId     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []T
	LeaderCommit uint64
}

type AppendEntriesResponse struct {
	Term    uint64
	Success bool
}

type AppendEntriesRPC[T any] struct {
	Req  AppendEntriesRequest[T]
	Resp chan AppendEntriesResponse
}

func (AppendEntriesRPC[T]) isRpc() {}

type AppendEntriesResult[T any] struct {
	Peer peer.Peer
	Resp AppendEntriesResponse
}

func (AppendEntriesResult[T]) isRpc() {}

type RPC interface {
	isRpc()
}

type RpcTransport[T any] interface {
	GetRpcChan() chan RPC
	RequestVote(peer peer.Peer, req RequestVoteRequest) (RequestVoteResult, error)
	AppendEntries(ctx context.Context, peer peer.Peer, req AppendEntriesRequest[T]) (AppendEntriesResponse, error)
}
