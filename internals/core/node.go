package core

import (
	"context"
	"strings"
	"time"

	"github.com/ndbeloved/internals/log"
	"github.com/ndbeloved/internals/peer"
	rpctransport "github.com/ndbeloved/internals/rpcTransport"
	"github.com/ndbeloved/internals/storage"
)

type RaftNode[T any] struct {
	state           *raftState
	log             *log.LogStore[T]
	peers           []peer.Peer
	rpc             rpctransport.RpcTransport[T]
	rpcCh           chan rpctransport.RPC
	electionTimer   *ElectionTimer
	storage         storage.Storage[T]
	heartbeatTicker *time.Ticker
	heatbeatStopCh  chan bool
}

func NewRaftNode[T any](id string, peers []peer.Peer, log *log.LogStore[T], rpc rpctransport.RpcTransport[T], storage storage.Storage[T]) *RaftNode[T] {
	persistedState := storage.LoadState(context.Background())
	raftNode := &RaftNode[T]{
		peers:          peers,
		log:            log,
		rpc:            rpc,
		rpcCh:          make(chan rpctransport.RPC),
		heatbeatStopCh: make(chan bool),
		storage:        storage,
		state: &raftState{
			id:   id,
			role: FOLLOWER,
			persistent: &persistentState{
				currentTerm: persistedState.CurrentTerm,
				votedFor:    persistedState.VotedFor,
			},
			volatile: &volatileState{
				commitIndex: 0,
				lastApplied: 0,
			},
		},
	}
	return raftNode
}

func (rn *RaftNode[T]) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-rn.electionTimer.C():
			rn.startElection()
		case rpc := <-rn.rpcCh:
			rn.handleRpc(rpc)
		}
	}
}

func (rn *RaftNode[T]) handleRequestVote(req rpctransport.RequestVoteRequest) rpctransport.RequestVoteResponse {
	var currentTerm uint64 = rn.state.persistent.currentTerm
	var votedFor string = rn.state.persistent.votedFor
	if req.Term < currentTerm {
		return rpctransport.RequestVoteResponse{
			Term:        rn.state.persistent.currentTerm,
			VoteGranted: false,
		}
	}
	if req.Term > currentTerm {
		currentTerm = req.Term
	}

	lastLog, err := rn.storage.LoadLastLog(context.Background())
	if err != nil {

	}
	if strings.TrimSpace(votedFor) == "" && req.LastLogIndex >= lastLog.Index {
		return rpctransport.RequestVoteResponse{
			Term:        currentTerm,
			VoteGranted: true,
		}
	}

	return rpctransport.RequestVoteResponse{
		Term:        0,
		VoteGranted: false,
	}
}

func (rn *RaftNode[T]) handleAppendEntries(req rpctransport.AppendEntriesRequest[T]) rpctransport.AppendEntriesResponse {
	rn.electionTimer.Reset()
	if rn.state.role != FOLLOWER {
		rn.assignRole(FOLLOWER)
	}
	return rpctransport.AppendEntriesResponse{
		Term:    0,
		Success: false,
	}
}

func (rn *RaftNode[T]) startElection() error {
	nextTerm := rn.state.persistent.currentTerm + 1
	if err := rn.storage.SaveState(context.Background(), nextTerm, rn.state.id); err != nil {
		return err
	}
	rn.state.persistent.currentTerm = nextTerm
	rn.assignRole(CANDIDATE)
	rn.state.persistent.votedFor = rn.state.id
	lastLog, err := rn.storage.LoadLastLog(context.Background())
	if err != nil {
		return err
	}
	voteRequest := rpctransport.RequestVoteRequest{
		Term:         rn.state.persistent.currentTerm,
		CandidateId:  rn.state.id,
		LastLogIndex: lastLog.Index,
		LastLogTerm:  lastLog.Term,
	}
	for _, v := range rn.peers {
		go func() {
			resp, err := rn.rpc.RequestVote(v, voteRequest)
			if err != nil {
				return
			}
			rn.rpcCh <- resp
		}()
	}
	return nil
}

func (rn *RaftNode[T]) handleRpc(msg rpctransport.RPC) {
	switch m := msg.(type) {
	case rpctransport.RequestVoteRPC:
		resp := rn.handleRequestVote(m.Req)
		m.Resp <- resp
	case rpctransport.AppendEntriesRPC[T]:
		resp := rn.handleAppendEntries(m.Req)
		m.Resp <- resp
	case rpctransport.RequestVoteResult:
		rn.handleVoteResult(m)
	}
}

func (rn *RaftNode[T]) assignRole(role NodeRole) {
	rn.state.role = role
	switch role {
	case LEADER:
		rn.startHeartbeat()
	case FOLLOWER:
		rn.heartbeatTicker.Stop()
		rn.electionTimer.Reset()
	}
}

func (rn *RaftNode[T]) startHeartbeat() {
	rn.heartbeatTicker = time.NewTicker(50 * time.Millisecond)
	go func() {
		for {
			select {
			case <-rn.heartbeatTicker.C:
				rn.broadcastHeartbeat()
			case <-rn.heatbeatStopCh:
				rn.heartbeatTicker.Stop()
				return
			}
		}
	}()
}

func (rn *RaftNode[T]) broadcastHeartbeat() {
	for _, peer := range rn.peers {
		go rn.sendHeartbeat(peer)
	}
}

func (rn *RaftNode[T]) sendHeartbeat(peer peer.Peer) {
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	lastLog, err := rn.storage.LoadLastLog(ctx)
	req := rpctransport.AppendEntriesRequest[T]{
		Term:         rn.state.persistent.currentTerm,
		LeaderId:     rn.state.id,
		PrevLogIndex: lastLog.Index,
		PrevLogTerm:  lastLog.Term,
		Entries:      nil,
		LeaderCommit: rn.state.volatile.commitIndex,
	}
	resp, err := rn.rpc.AppendEntries(ctx, peer, req)
	if err != nil {
		return
	}
	rn.rpcCh <- rpctransport.AppendEntriesResult[T]{
		Peer: peer,
		Resp: resp,
	}
}

func (rn *RaftNode[T]) handleVoteResult(rsp rpctransport.RequestVoteResult) {
	if rsp.Resp.Term > rn.state.persistent.currentTerm {
		rn.assignRole(FOLLOWER)
		if err := rn.storage.SaveState(context.Background(), rsp.Resp.Term, ""); err != nil {
			//TODO: what should be done when state wasn't persisted successfully on stepdown
		}
	}

	if rn.state.role != CANDIDATE {
		return
	}

	if rsp.Resp.VoteGranted {
		rn.state.candidateState.votes++
		if rn.state.candidateState.votes > uint16(len(rn.peers)/2) {
			rn.assignRole(LEADER)
		}
	}
}
