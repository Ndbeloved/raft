package core

type NodeRole string

const (
	FOLLOWER  NodeRole = "FOLLOWER"
	CANDIDATE NodeRole = "CANDIDATE"
	LEADER    NodeRole = "LEADER"
)

type volatileState struct {
	commitIndex  uint64
	lastApplied  uint64
	lastLogIndex uint64
	lastLogTerm  uint64
}

type persistentState struct {
	currentTerm uint64
	votedFor    string
}

type leaderState struct {
	nextIndex  map[string]uint64
	matchIndex map[string]uint64
}

type candidateState struct {
	votes uint16
}

type raftState struct {
	id             string
	role           NodeRole
	persistent     *persistentState
	volatile       *volatileState
	leaderState    *leaderState
	candidateState *candidateState
}
