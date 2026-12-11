package node

import (
	"context"
	"encoding/json"
	"errors"
	"log"
)

func (n *Node) HandleRequestVote(args RequestVoteArgs) RequestVoteRes {
	n.mu.Lock()
	defer n.mu.Unlock()

	res := RequestVoteRes{
		Term:        n.currentTerm,
		VoteGranted: false,
	}
	if n.storageErr != nil {
		return res
	}

	if args.Term > n.currentTerm {
		if err := n.observeHigherTermLocked(args.Term); err != nil {
			res.Term = n.currentTerm
			return res
		}
	}
	if args.Term < n.currentTerm {
		res.Term = n.currentTerm
		return res
	}

	lastLogIndex := len(n.log)
	lastLogTerm := n.lastLogTermLocked()
	candidateUpToDate := args.LastLogTerm > lastLogTerm ||
		(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)

	if candidateUpToDate && (n.votedFor == noVote || n.votedFor == args.CandidateId) {
		n.votedFor = args.CandidateId
		n.resetElectionTimerLocked()
		if err := n.saveStateLocked(); err != nil {
			res.Term = n.currentTerm
			return res
		}

		res.VoteGranted = true
		log.Printf("[node %d] voted for %d in term %d", n.id, args.CandidateId, n.currentTerm)
	}

	res.Term = n.currentTerm
	return res
}

func (n *Node) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesRes {
	n.mu.Lock()
	defer n.mu.Unlock()

	res := AppendEntriesRes{
		Term:    n.currentTerm,
		Success: false,
	}
	if n.storageErr != nil {
		return res
	}

	if args.Term < n.currentTerm {
		return res
	}
	if args.Term > n.currentTerm {
		if err := n.observeHigherTermLocked(args.Term); err != nil {
			res.Term = n.currentTerm
			return res
		}
	}

	n.role = Follower
	n.resetElectionTimerLocked()
	n.leaderID = args.LeaderId

	prevTerm, ok := n.logTermLocked(args.PrevLogIndex)
	if !ok {
		if args.PrevLogIndex > len(n.log) {
			res.ConflictIndex = len(n.log) + 1
		}

		res.Term = n.currentTerm
		return res
	}

	if prevTerm != args.PrevLogTerm {
		conflictIndex := args.PrevLogIndex

		for conflictIndex > 1 && n.log[conflictIndex-2].Term == prevTerm {
			conflictIndex--
		}

		res.ConflictIndex = conflictIndex
		res.Term = n.currentTerm
		return res
	}

	logChanged := false
	for i, incoming := range args.Entries {
		index := args.PrevLogIndex + i + 1

		if index <= len(n.log) {
			if n.log[index-1].Term == incoming.Term {
				continue
			}

			if index <= n.commitIndex {
				log.Printf("[node %d] rejected AppendEntries: conflict at committed index %d", n.id, index)
				res.Term = n.currentTerm
				return res
			}

			n.log = n.log[:index-1]
			n.log = append(n.log, copyLogEntries(args.Entries[i:])...)
			logChanged = true
			break
		}

		n.log = append(n.log, copyLogEntries(args.Entries[i:])...)
		logChanged = true
		break
	}

	if logChanged {
		if err := n.saveStateLocked(); err != nil {
			res.Term = n.currentTerm
			return res
		}
	}

	lastNewEntryIndex := args.PrevLogIndex + len(args.Entries)
	if args.LeaderCommit > n.commitIndex {
		newCommitIndex := args.LeaderCommit
		if newCommitIndex > lastNewEntryIndex {
			newCommitIndex = lastNewEntryIndex
		}
		if newCommitIndex > n.commitIndex {
			n.commitIndex = newCommitIndex
			n.notifyCommitChangedLocked()
		}
	}

	res.Term = n.currentTerm
	res.Success = true
	return res
}

func (n *Node) Propose(ctx context.Context, command json.RawMessage) (AddEntryResponse, error) {
	if err := ctx.Err(); err != nil {
		return AddEntryResponse{}, err
	}
	if len(command) == 0 || !json.Valid(command) {
		return AddEntryResponse{}, errors.New("command must contain valid JSON")
	}

	n.mu.Lock()
	if n.storageErr != nil {
		err := n.storageErr
		n.mu.Unlock()
		return AddEntryResponse{}, err
	}
	if n.role != Leader {
		n.mu.Unlock()
		return AddEntryResponse{}, ErrNotLeader
	}

	term := n.currentTerm
	entry := LogEntry{
		Term:    term,
		Command: append(json.RawMessage(nil), command...),
	}
	n.log = append(n.log, entry)
	index := len(n.log)
	n.matchIndex[n.id] = index

	if err := n.saveStateLocked(); err != nil {
		n.mu.Unlock()
		return AddEntryResponse{}, err
	}
	//n.advanceCommitIndexLocked()
	//n.notifyReplicationLocked()
	n.mu.Unlock()

	for {
		n.mu.Lock()
		if n.commitIndex >= index {
			n.mu.Unlock()
			return AddEntryResponse{Index: index, Term: term, Committed: true}, nil
		}
		if n.storageErr != nil {
			err := n.storageErr
			n.mu.Unlock()
			return AddEntryResponse{}, err
		}
		if n.role != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return AddEntryResponse{}, ErrNotLeader
		}
		changed := n.commitChanged
		n.mu.Unlock()

		select {
		case <-ctx.Done():
			return AddEntryResponse{}, ctx.Err()
		case <-changed:
		}
	}
}

func (n *Node) GetLog() LogSnapshot {
	n.mu.Lock()
	defer n.mu.Unlock()

	entries := make([]LogEntryView, len(n.log))
	for i, entry := range n.log {
		command := append(json.RawMessage(nil), entry.Command...)
		index := i + 1
		entries[i] = LogEntryView{
			Index:     index,
			Term:      entry.Term,
			Command:   command,
			Committed: index <= n.commitIndex,
		}
	}

	return LogSnapshot{
		NodeID:       n.id,
		CurrentTerm:  n.currentTerm,
		CommitIndex:  n.commitIndex,
		LastLogIndex: len(n.log),
		Entries:      entries,
	}
}

func (n *Node) HandleStatus() map[string]interface{} {
	n.mu.Lock()
	defer n.mu.Unlock()

	var votedFor interface{}
	if n.votedFor != noVote {
		votedFor = n.votedFor
	}

	return map[string]interface{}{
		"id":             n.id,
		"current_term":   n.currentTerm,
		"voted_for":      votedFor,
		"role":           string(n.role),
		"leader_id":      n.leaderID,
		"last_log_index": len(n.log),
		"commit_index":   n.commitIndex,
		"storage_error":  n.storageErr != nil,
	}
}
