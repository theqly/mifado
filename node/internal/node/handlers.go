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

	if n.storageErr != nil || args.Term < n.currentTerm {
		return RequestVoteRes{Term: n.currentTerm}
	}
	newTerm := args.Term > n.currentTerm
	if newTerm {
		n.stepDownLocked(args.Term)
	}

	lastTerm := n.lastLogTermLocked()
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= len(n.log))
	grant := upToDate && (n.votedFor == noVote || n.votedFor == args.CandidateId)
	newVote := grant && n.votedFor == noVote
	if newVote {
		n.votedFor = args.CandidateId
	}
	// Even a rejected vote may advance currentTerm. A duplicate vote needs no I/O.
	if newTerm || newVote {
		if err := n.saveStateLocked(); err != nil {
			return RequestVoteRes{Term: n.currentTerm}
		}
	}
	if grant {
		n.resetElectionTimerLocked()
		log.Printf("[node %d] voted for %d in term %d", n.id, args.CandidateId, n.currentTerm)
	}
	return RequestVoteRes{Term: n.currentTerm, VoteGranted: grant}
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
	if n.leaderID != args.LeaderId {
		n.leaderID = args.LeaderId
		n.notifyCommitChangedLocked()
	}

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
			n.notifyCommitChangedLocked()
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
	if len(command) == 0 || !json.Valid(command) {
		return AddEntryResponse{}, errors.New("command must contain valid JSON")
	}
	entry := LogEntry{Command: append(json.RawMessage(nil), command...)}
	return n.propose(ctx, entry)
}

// The writer owns the proposal until it closes done. Each caller waits for
// its own log position, even when several entries share a durable write.
type proposal struct {
	ctx   context.Context
	entry LogEntry
	done  chan struct{}
	index int
	err   error
}

func (n *Node) propose(ctx context.Context, entry LogEntry) (AddEntryResponse, error) {
	p := &proposal{ctx: ctx, entry: entry, done: make(chan struct{})}
	select {
	case n.proposals <- p:
	case <-ctx.Done():
		return AddEntryResponse{}, ctx.Err()
	case <-n.stopCh:
		return AddEntryResponse{}, context.Canceled
	}
	select {
	case <-p.done:
	case <-ctx.Done():
		return AddEntryResponse{}, ctx.Err()
	case <-n.stopCh:
		return AddEntryResponse{}, context.Canceled
	}
	if p.err != nil {
		return AddEntryResponse{}, p.err
	}
	if err := n.waitForEntry(ctx, p.index, p.entry.Term, p.entry.Op == opPut); err != nil {
		return AddEntryResponse{}, err
	}
	return AddEntryResponse{Index: p.index, Term: p.entry.Term, Committed: true}, nil
}

func (n *Node) runProposals() {
	for {
		select {
		case <-n.stopCh:
			return
		case first := <-n.proposals:
			// Only this goroutine consumes proposals. Drain what is already
			// queued without delaying isolated requests to fill a batch.
			batch := []*proposal{first}
			for count := min(len(n.proposals), maxEntriesPerAppend-1); count > 0; count-- {
				batch = append(batch, <-n.proposals)
			}
			n.appendBatch(batch)
			for _, p := range batch {
				close(p.done)
			}
		}
	}
}

func (n *Node) appendBatch(batch []*proposal) {
	n.mu.Lock()
	defer n.mu.Unlock()
	before := len(n.log)
	for _, p := range batch {
		switch {
		case p.ctx.Err() != nil:
			p.err = p.ctx.Err()
		case n.ctx.Err() != nil:
			p.err = context.Canceled
		case n.storageErr != nil:
			p.err = n.storageErr
		case n.role != Leader:
			p.err = ErrNotLeader
		default:
			p.entry.Term = n.currentTerm
			n.log = append(n.log, p.entry)
			p.index = len(n.log)
		}
	}
	if len(n.log) == before {
		return
	}
	if err := n.saveStateLocked(); err != nil {
		for _, p := range batch {
			if p.index != 0 {
				p.err = err
			}
		}
		return
	}
	n.matchIndex[n.id] = len(n.log)
	n.advanceCommitIndexLocked()
	n.notifyReplicationLocked()
}

// /entries waits for commit. A PUT must also reach the local state machine.
func (n *Node) waitForEntry(ctx context.Context, index, term int, waitApply bool) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	for {
		if n.storageErr != nil {
			return n.storageErr
		}
		// Log Matching (§5.3) identifies a command by (index, term).
		if current, ok := n.logTermLocked(index); !ok || current != term {
			return ErrEntryLost
		}
		if n.lastApplied >= index || (!waitApply && n.commitIndex >= index) {
			return nil
		}
		if !waitApply && (n.role != Leader || n.currentTerm != term) {
			return ErrNotLeader
		}
		if err := n.waitForChangeLocked(ctx); err != nil {
			return err
		}
	}
}

// Capture the channel under the same lock as the caller's condition check.
func (n *Node) waitForChangeLocked(ctx context.Context) error {
	changed := n.commitChanged
	n.mu.Unlock()
	defer n.mu.Lock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopCh:
		return context.Canceled
	case <-changed:
		return nil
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
			Op:        entry.Op,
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
		"last_applied":   n.lastApplied,
		"storage_error":  n.storageErr != nil,
	}
}
