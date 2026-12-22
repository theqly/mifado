package node

import "encoding/json"

type LogEntry struct {
	Op      string          `json:"op,omitempty"`
	Term    int             `json:"term"`
	Command json.RawMessage `json:"command"`
}

type RequestVoteArgs struct {
	Term         int `json:"termIn"`
	CandidateId  int `json:"candidateId"`
	LastLogIndex int `json:"lastLogIndex"`
	LastLogTerm  int `json:"lastLogTerm"`
}

type RequestVoteRes struct {
	Term        int  `json:"termOut"`
	VoteGranted bool `json:"voteGranted"`
}

type AppendEntriesArgs struct {
	Term         int        `json:"termIn"`
	LeaderId     int        `json:"leaderId"`
	PrevLogIndex int        `json:"prevLogIndex"`
	PrevLogTerm  int        `json:"prevLogTerm"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int        `json:"leaderCommit"`
}

type AppendEntriesRes struct {
	Term          int  `json:"termOut"`
	Success       bool `json:"success"`
	ConflictIndex int  `json:"conflictIndex,omitempty"`
}

type AddEntryRequest struct {
	Command json.RawMessage `json:"command"`
}

type AddEntryResponse struct {
	Index     int  `json:"index"`
	Term      int  `json:"term"`
	Committed bool `json:"committed"`
}

type LogEntryView struct {
	Op        string          `json:"op,omitempty"`
	Index     int             `json:"index"`
	Term      int             `json:"term"`
	Command   json.RawMessage `json:"command"`
	Committed bool            `json:"committed"`
}

type LogSnapshot struct {
	NodeID       int            `json:"node_id"`
	CurrentTerm  int            `json:"current_term"`
	CommitIndex  int            `json:"commit_index"`
	LastLogIndex int            `json:"last_log_index"`
	Entries      []LogEntryView `json:"entries"`
}

type PersistentState struct {
	CurrentTerm int        `json:"current_term"`
	VotedFor    int        `json:"voted_for"`
	Log         []LogEntry `json:"log"`
}
