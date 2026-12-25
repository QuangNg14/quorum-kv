package raft

// Entry is one log entry: a command in Data or a membership in Config. A new
// leader appends the current membership again to commit earlier terms' entries.
type Entry struct {
	Index  uint64
	Term   uint64
	Data   []byte
	Config *Membership
}

// HardState is the state Raft must persist before responding to any RPC.
type HardState struct {
	Term uint64
	Vote int // 0 when the node has not voted in Term
}

// Snapshot holds the state machine and the membership as of the entry at
// Index, which had Term.
type Snapshot struct {
	Index  uint64
	Term   uint64
	Config Membership
	Data   []byte
}

type MsgType uint8

const (
	MsgVote        MsgType = iota + 1 // RequestVote
	MsgVoteResp                       // RequestVote response
	MsgApp                            // AppendEntries
	MsgAppResp                        // AppendEntries or InstallSnapshot response
	MsgSnap                           // InstallSnapshot
	MsgPreVote                        // would you vote for me in the next term?
	MsgPreVoteResp                    // answer to MsgPreVote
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
	case MsgPreVote:
		return "PreVote"
	case MsgPreVoteResp:
		return "PreVoteResp"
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

	// MsgVote, MsgPreVote: the candidate's last log entry.
	LastIndex uint64
	LastTerm  uint64

	// MsgApp: the entry preceding Entries, the entries and the leader's commit index.
	PrevIndex uint64
	PrevTerm  uint64
	Entries   []Entry
	Commit    uint64

	// MsgSnap
	Snapshot Snapshot

	// MsgApp, MsgSnap: the leader's latest read round. MsgAppResp: the round of
	// the message being answered.
	Round uint64

	// MsgVoteResp, MsgPreVoteResp: vote granted. MsgAppResp: the log matched.
	Success bool
	// MsgAppResp: on success, the highest index known to match the leader's
	// log; on failure, the index the leader should try next.
	Match uint64
}
