[x] Define node roles
    [x] Follower
    [x] Candidate
    [x] Leader

[x] Define persistent state
    [x] currentTerm
    [x] votedFor
    [x] log[] (index, term, command)

[x] Define volatile state
    [x] commitIndex
    [x] lastApplied

[x] Define leader-only state
    [x] nextIndex[] (per follower)
    [x] matchIndex[] (per follower)

[x] Define RPC interfaces
    [x] RequestVote RPC
    [x] AppendEntries RPC

[x] Implement election timer
    [x] randomized timeout (e.g. 150–300ms)
    [x] reset on heartbeat

[x] Implement heartbeat mechanism
    [x] leader sends periodic empty AppendEntries

[x] Convert follower → candidate on timeout
    [x] increment currentTerm
    [x] vote for self
    [x] reset election timer

[x] Send RequestVote RPCs to peers

[x] Handle RequestVote (receiver side)
    [x] reject if term < currentTerm
    [x] update term if higher
    [x] grant vote if:
        [x] not voted yet
        [x] candidate log is up-to-date

[ ] Count votes
    [x] if majority → become leader
    [x] if AppendEntries received → step down
    [ ] if timeout → restart election

[ ] On becoming leader
    [ ] initialize nextIndex[] = lastLogIndex + 1
    [ ] initialize matchIndex[] = 0
    [ ] send immediate heartbeat

[x] Define log entry structure
    [x] index
    [x] term
    [x] command

[ ] Handle client request (leader only)
    [ ] append entry to local log
    [ ] send AppendEntries to followers

[x] Implement AppendEntries request structure
    [x] term
    [x] leaderId
    [x] prevLogIndex
    [x] prevLogTerm
    [x] entries[]
    [x] leaderCommit

[ ] Handle AppendEntries (follower side)
    [ ] reject if term < currentTerm
    [ ] check prevLogIndex/term match
    [ ] if mismatch → reject
    [ ] if match:
        [ ] delete conflicting entries
        [ ] append new entries

[ ] Handle AppendEntries failure (leader side)
    [ ] decrement nextIndex[follower]
    [ ] retry until success

[ ] Track replication progress
    [ ] update matchIndex[]
    [ ] update nextIndex[]

[ ] Implement commit logic
    [ ] entry committed when:
        [ ] replicated on majority
        [ ] belongs to current term
    [ ] update commitIndex

[ ] Apply committed entries
    [ ] increment lastApplied
    [ ] apply to state machine in order

[ ] Handle term updates globally
    [ ] if RPC term > currentTerm:
        [ ] update currentTerm
        [ ] become follower
        [ ] reset votedFor

[ ] Persist state before responding to RPC
    [ ] currentTerm
    [ ] votedFor
    [ ] log

[ ] On restart
    [ ] reload persisted state

[ ] Handle client interaction
    [ ] accept requests only on leader
    [ ] redirect clients from followers
    [ ] track clientId + requestId for deduplication

[ ] Enforce safety rules
    [ ] vote only for up-to-date logs
    [ ] leader contains all committed entries
    [ ] maintain log matching property

[ ] Implement snapshotting (log compaction)
    [ ] create snapshot from state machine
    [ ] truncate log

[ ] Implement InstallSnapshot RPC
    [ ] send snapshot to lagging followers

[ ] Implement cluster membership changes
    [ ] joint consensus
    [ ] overlapping majorities

[ ] Test system behavior
    [ ] leader crash
    [ ] network partition
    [ ] split vote
    [ ] slow followers

[ ] Validate guarantees
    [ ] no two leaders in same term
    [ ] logs converge
    [ ] committed entries are never lost