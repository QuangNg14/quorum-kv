package raft

// Entry is one log entry. An entry with empty Data is a no-op that a new
// leader appends to commit entries from earlier terms.
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// HardState is the state Raft must persist before responding to any RPC.
type HardState struct {
	Term uint64
	Vote int // 0 when the node has not voted in Term
}

// Snapshot holds the state machine as of the entry at Index, which had Term.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

type MsgType uint8

const (
	MsgVote     MsgType = iota + 1 // RequestVote
	MsgVoteResp                    // RequestVote response
	MsgApp                         // AppendEntries
	MsgAppResp                     // AppendEntries or InstallSnapshot response
	MsgSnap                        // InstallSnapshot
)

func (t MsgType) String() string {
	switch t {
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgApp:
		return "App"
	case MsgAppResp:
		return "AppResp"
	case MsgSnap:
		return "Snap"
	}
	return "Unknown"
}

// Message is a one-way Raft RPC request or response. Only the fields used by
// its Type are set.
type Message struct {
	Type MsgType
	From int
	To   int
	Term uint64

	// MsgVote: the candidate's last log entry.
	LastIndex uint64
	LastTerm  uint64

	// MsgApp: the entry preceding Entries, the entries and the leader's commit index.
	PrevIndex uint64
	PrevTerm  uint64
	Entries   []Entry
	Commit    uint64

	// MsgSnap
	Snapshot Snapshot

	// MsgVoteResp: vote granted. MsgAppResp: the log matched.
	Success bool
	// MsgAppResp: on success, the highest index known to match the leader's
	// log; on failure, the index the leader should try next.
	Match uint64
}
