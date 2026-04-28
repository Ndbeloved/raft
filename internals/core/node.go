package core

import (
	"context"
	"fmt"
	"sync"
	"time"

	lg "log"

	"github.com/ndbeloved/internals/log"
	sqlitestore "github.com/ndbeloved/internals/log/sqlite_store"
	"github.com/ndbeloved/internals/peer"
	rpctransport "github.com/ndbeloved/internals/rpcTransport"
	"github.com/ndbeloved/internals/rpcTransport/grpc"
	"github.com/ndbeloved/internals/storage"
)

type RaftNode struct {
	mu              sync.Mutex
	state           *raftState
	log             log.LogStore
	peers           []peer.Peer
	rpc             rpctransport.RpcTransport
	inboundRpcCh    chan rpctransport.RPC
	resultCh        chan rpctransport.RPC
	electionTimer   *ElectionTimer
	storage         storage.Storage
	heartbeatTicker *time.Ticker
	heatbeatStopCh  chan bool
	snapshot        chan bool
}

func NewRaftNode(id string, peers []peer.Peer) (*RaftNode, error) {
	rpcClient, err := grpc.NewGRPCClient(peers)
	if err != nil {
		return nil, fmt.Errorf("setting up grpc client: %w", err)
	}
	dbName := fmt.Sprintf("raft-%s.db", id)
	storage, err := storage.NewStorage(dbName)
	if err != nil {
		return nil, fmt.Errorf("setting up persistent layer: %w", err)
	}

	persistedState, err := storage.LoadState(context.Background())
	if err != nil {
		return nil, fmt.Errorf("loading persistent state: %w", err)
	}

	logStore := sqlitestore.NewLogStore()

	raftNode := &RaftNode{
		peers:          peers,
		log:            logStore,
		rpc:            rpcClient,
		inboundRpcCh:   make(chan rpctransport.RPC, len(peers)),
		resultCh:       make(chan rpctransport.RPC, len(peers)),
		heatbeatStopCh: make(chan bool),
		snapshot:       make(chan bool),
		storage:        storage,
		electionTimer:  NewElectionTimer(),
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
			candidateState: &candidateState{votes: 0},
		},
	}
	return raftNode, nil
}

func (rn *RaftNode) Run(ctx context.Context) {
	go rn.takeStateSnapshot(ctx)
	rn.electionTimer.Reset()
	for {
		select {
		case <-ctx.Done():
			return
		case <-rn.electionTimer.C():
			if rn.state.role != LEADER {
				if err := rn.startElection(); err != nil {
					lg.Println("election error:", err)
				}
			}
		// handles RequestVoteRPC, AppendEntriesRPC
		case rpc := <-rn.inboundRpcCh:
			rn.handleRpc(rpc)
		// handles RequestVoteResult, AppendEntriesResult
		case rpc := <-rn.resultCh:
			rn.handleRpc(rpc)
		}
	}
}

func (rn *RaftNode) GetChan() chan rpctransport.RPC {
	return rn.inboundRpcCh
}

func (rn *RaftNode) handleRequestVote(req rpctransport.RequestVoteRequest) rpctransport.RequestVoteResponse {
	var currentTerm uint64 = rn.state.persistent.currentTerm
	if req.Term < currentTerm {
		return rpctransport.RequestVoteResponse{
			Term:        rn.state.persistent.currentTerm,
			VoteGranted: false,
		}
	}
	if req.Term > currentTerm {
		currentTerm = req.Term
		rn.state.persistent.currentTerm = req.Term
		rn.state.persistent.votedFor = ""
		rn.assignRole(FOLLOWER)
	}
	votedFor := rn.state.persistent.votedFor
	canVote := (votedFor == "" || votedFor == req.CandidateId) &&
		req.LastLogIndex >= rn.state.volatile.lastLogIndex

	if canVote {
		rn.state.persistent.votedFor = req.CandidateId
		select {
		case rn.snapshot <- true:
		default:
		}
		rn.electionTimer.Reset()
		return rpctransport.RequestVoteResponse{Term: req.Term, VoteGranted: true}
	}

	return rpctransport.RequestVoteResponse{
		Term:        rn.state.persistent.currentTerm,
		VoteGranted: false,
	}
}

func (rn *RaftNode) handleAppendEntries(req rpctransport.AppendEntriesRequest) rpctransport.AppendEntriesResponse {
	lg.SetFlags(lg.LstdFlags | lg.Lmicroseconds)
	if req.Term < rn.state.persistent.currentTerm {
		return rpctransport.AppendEntriesResponse{Term: rn.state.persistent.currentTerm, Success: false}
	}

	rn.electionTimer.Reset()
	lg.Printf("Append Entries [TERM: %v] from [NODE: %s]\n", rn.state.persistent.currentTerm, req.LeaderId)

	if req.Term >= rn.state.persistent.currentTerm {
		rn.state.persistent.currentTerm = req.Term
		rn.state.persistent.votedFor = ""

		//take snapshot
		select {
		case rn.snapshot <- true:
		default: // already a pending save
		}
		if rn.state.role != FOLLOWER {
			rn.assignRole(FOLLOWER)
		}
	}
	return rpctransport.AppendEntriesResponse{
		Term:    0,
		Success: true,
	}
}

func (rn *RaftNode) startElection() error {
	lg.SetFlags(lg.LstdFlags | lg.Lmicroseconds)
	nextTerm := rn.state.persistent.currentTerm + 1
	lg.Printf("[ELECTION] Node \"%s\" started an Election term %v \n", rn.state.id, nextTerm)
	rn.state.persistent.currentTerm = nextTerm
	rn.assignRole(CANDIDATE)
	rn.state.candidateState.votes = 1
	rn.state.persistent.votedFor = rn.state.id
	select {
	case rn.snapshot <- true:
	default:
	}
	rn.electionTimer.Reset()
	voteRequest := rpctransport.RequestVoteRequest{
		Term:         rn.state.persistent.currentTerm,
		CandidateId:  rn.state.id,
		LastLogIndex: rn.state.volatile.lastLogIndex,
		LastLogTerm:  rn.state.volatile.lastLogTerm,
	}

	voteCtx, _ := context.WithTimeout(context.Background(), 10*time.Second)
	for _, v := range rn.peers {
		if v.Id == rn.state.id {
			continue
		}
		go func(peer peer.Peer) {
			resp, err := rn.rpc.RequestVote(voteCtx, peer, voteRequest)
			if err != nil {
				lg.Println("Vote request err: %w", err)
				return
			}
			select {
			case rn.resultCh <- rpctransport.RequestVoteResult{
				Peer: peer,
				Resp: resp,
			}:
			case <-voteCtx.Done():
				lg.Println("ctx expired before sending vote result from:", peer.Id)
			}
		}(v)
	}
	return nil
}

func (rn *RaftNode) handleRpc(msg rpctransport.RPC) {
	switch m := msg.(type) {
	case rpctransport.RequestVoteRPC:
		resp := rn.handleRequestVote(m.Req)
		m.Resp <- resp
	case rpctransport.AppendEntriesRPC:
		resp := rn.handleAppendEntries(m.Req)
		m.Resp <- resp
	case rpctransport.RequestVoteResult:
		rn.handleVoteResult(m)
	}
}

func (rn *RaftNode) assignRole(role NodeRole) {
	lg.SetFlags(lg.LstdFlags | lg.Lmicroseconds)
	rn.state.role = role
	switch role {
	case LEADER:
		lg.Printf("[ELECTION] Node \"%s\" just won election for term %v\n", rn.state.id, rn.state.persistent.currentTerm)
		rn.electionTimer.Stop()
		rn.startHeartbeat()
	case FOLLOWER:
		if rn.heartbeatTicker != nil {
			rn.heartbeatTicker.Stop()
		}
		rn.electionTimer.Reset()
	case CANDIDATE:
		rn.electionTimer.Reset()
	}
}

func (rn *RaftNode) startHeartbeat() {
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

func (rn *RaftNode) broadcastHeartbeat() {
	term := rn.state.persistent.currentTerm
	leaderId := rn.state.id
	lastLogIndex := rn.state.volatile.lastLogIndex
	lastLogTerm := rn.state.volatile.lastLogTerm
	commitIndex := rn.state.volatile.commitIndex
	for _, peer := range rn.peers {
		if peer.Id == rn.state.id {
			continue
		}
		go rn.sendHeartbeat(peer, term, leaderId, lastLogIndex, lastLogTerm, commitIndex)
	}
}

func (rn *RaftNode) sendHeartbeat(peer peer.Peer, term uint64, leaderId string, lastLogIndex uint64, lastLogTerm uint64, commitIndex uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()
	req := rpctransport.AppendEntriesRequest{
		Term:         term,
		LeaderId:     leaderId,
		PrevLogIndex: lastLogIndex,
		PrevLogTerm:  lastLogTerm,
		Entries:      nil,
		LeaderCommit: rn.state.volatile.commitIndex,
	}
	resp, err := rn.rpc.AppendEntries(ctx, peer, req)
	if err != nil {
		lg.Printf("failed to send heartbeat to %s because Error: %v\n", peer.Id, err)
		return
	}
	select {
	case rn.resultCh <- rpctransport.AppendEntriesResult{Peer: peer, Resp: resp}:
	case <-ctx.Done():
	}
}

func (rn *RaftNode) handleVoteResult(rsp rpctransport.RequestVoteResult) {
	if rsp.Resp.Term > rn.state.persistent.currentTerm {
		rn.state.persistent.currentTerm = rsp.Resp.Term
		rn.state.persistent.votedFor = ""
		rn.assignRole(FOLLOWER)
		select {
		case rn.snapshot <- true:
		default:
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

func (rn *RaftNode) takeStateSnapshot(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-rn.snapshot:
			for {
				select {
				case <-rn.snapshot:
				default:
					goto save
				}
			}
		save:
			term := rn.state.persistent.currentTerm
			votedFor := rn.state.persistent.votedFor
			if err := rn.storage.SaveState(ctx, term, votedFor); err != nil {
				lg.Println("persist state error:", err)
			}
		}
	}
}
