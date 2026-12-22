package node

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type Role string

const (
	Follower  Role = "follower"
	Candidate Role = "candidate"
	Leader    Role = "leader"
)

const (
	noVote = -1

	minElectionTimeout = 600 * time.Millisecond
	maxElectionTimeout = 750 * time.Millisecond
	electionCheckEvery = 10 * time.Millisecond
	heartbeatInterval  = 50 * time.Millisecond
	rpcTimeout         = 50 * time.Millisecond

	maxEntriesPerAppend = 10
)

var (
	ErrNotLeader = errors.New("node is not the leader")
	ErrEntryLost = errors.New("log entry was replaced or removed")
)

type Node struct {
	mu sync.Mutex

	id    int
	peers map[int]string

	currentTerm int
	votedFor    int
	log         []LogEntry

	role             Role
	leaderID         int
	commitIndex      int
	lastApplied      int
	leaderStartIndex int

	kvMu sync.RWMutex
	kv   map[string]json.RawMessage

	nextIndex  map[int]int
	matchIndex map[int]int

	electionTimer   time.Time
	electionTimeout time.Duration

	client   *http.Client
	ctx      context.Context
	cancel   context.CancelFunc
	stopCh   chan struct{}
	stopOnce sync.Once

	proposals     chan *proposal
	replicateCh   map[int]chan struct{}
	commitChanged chan struct{}

	statePath  string
	storageErr error
}

func NewNode(id int, peers map[int]string) (*Node, error) {
	ctx, cancel := context.WithCancel(context.Background())

	statePath := os.Getenv("RAFT_STATE_PATH")
	if statePath == "" {
		statePath = fmt.Sprintf("raft-state-node-%d.json", id)
	}

	n := &Node{
		id:            id,
		peers:         peers,
		kv:            make(map[string]json.RawMessage),
		currentTerm:   0,
		votedFor:      noVote,
		log:           make([]LogEntry, 0),
		role:          Follower,
		client:        &http.Client{Timeout: rpcTimeout},
		ctx:           ctx,
		cancel:        cancel,
		stopCh:        make(chan struct{}),
		proposals:     make(chan *proposal, maxEntriesPerAppend),
		commitChanged: make(chan struct{}),
		statePath:     statePath,
	}

	if err := n.loadPersistentState(); err != nil {
		cancel()
		return nil, err
	}

	return n, nil
}

func (n *Node) Start() {
	n.mu.Lock()
	n.resetElectionTimerLocked()
	n.mu.Unlock()

	log.Printf("[node %d] election=%s..%s heartbeat=%s rpc=%s", n.id,
		minElectionTimeout, maxElectionTimeout, heartbeatInterval, rpcTimeout)
	go n.runProposals()
	go n.runApplier()
	n.runElectionTimer()
}

func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopCh)
		n.cancel()
	})
}

func (n *Node) resetElectionTimerLocked() {
	span := maxElectionTimeout - minElectionTimeout
	steps := int(span / time.Millisecond)
	n.electionTimeout = minElectionTimeout + time.Duration(rand.Intn(steps))*time.Millisecond
	n.electionTimer = time.Now()
}

func (n *Node) runElectionTimer() {
	ticker := time.NewTicker(electionCheckEvery)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.mu.Lock()
			if n.storageErr == nil && n.role != Leader && n.electionTimeout > 0 &&
				time.Since(n.electionTimer) >= n.electionTimeout {
				n.startElectionLocked()
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) startElectionLocked() {
	n.currentTerm++
	n.role = Candidate
	n.leaderID = 0
	n.votedFor = n.id

	if err := n.saveStateLocked(); err != nil {
		log.Printf("[node %d] cannot persist election state: %v", n.id, err)
		return
	}

	n.resetElectionTimerLocked()
	term := n.currentTerm
	lastLogIndex := len(n.log)
	lastLogTerm := n.lastLogTermLocked()
	votes := 1
	majority := len(n.peers)/2 + 1

	log.Printf("[node %d] starting election for term %d", n.id, term)

	if votes >= majority {
		n.becomeLeaderLocked(term)
		return
	}

	for peerId, peerURL := range n.peers {
		if peerId == n.id {
			continue
		}

		go func(id int, url string) {
			args := RequestVoteArgs{
				Term:         term,
				CandidateId:  n.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			var res RequestVoteRes
			if err := n.sendRPC(url+"/raft/request_vote", args, &res); err != nil {
				if n.ctx.Err() == nil {
					log.Printf("[node %d] RequestVote peer=%d term=%d: %v", n.id, id, term, err)
				}
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()

			if res.Term > n.currentTerm {
				if err := n.observeHigherTermLocked(res.Term); err != nil {
					log.Printf("[node %d] cannot persist higher term: %v", n.id, err)
				}
				return
			}

			if n.role != Candidate || n.currentTerm != term || res.Term != term || n.storageErr != nil {
				return
			}

			if res.VoteGranted {
				votes++
				if votes >= majority {
					n.becomeLeaderLocked(term)
				}
			}
		}(peerId, peerURL)
	}
}

func (n *Node) becomeLeaderLocked(term int) {
	if n.role != Candidate || n.currentTerm != term {
		return
	}

	next := len(n.log) + 1
	if n.commitIndex < len(n.log) {
		n.log = append(n.log, LogEntry{Term: term, Op: "noop", Command: json.RawMessage("null")})
		if err := n.saveStateLocked(); err != nil {
			return
		}
	}
	n.leaderStartIndex = len(n.log)
	n.role = Leader
	n.leaderID = n.id
	n.notifyCommitChangedLocked()
	log.Printf("[node %d] elected leader for term %d", n.id, term)
	n.startHeartbeats(term, next)
	n.advanceCommitIndexLocked()
}

func (n *Node) startHeartbeats(term, next int) {
	n.nextIndex = make(map[int]int, len(n.peers))
	n.matchIndex = make(map[int]int, len(n.peers))
	n.replicateCh = make(map[int]chan struct{}, len(n.peers))

	for peerId, peerURL := range n.peers {
		if peerId == n.id {
			continue
		}

		n.nextIndex[peerId] = next
		n.matchIndex[peerId] = 0
		wake := make(chan struct{}, 1)
		n.replicateCh[peerId] = wake
		go n.runHeartbeatPeer(peerId, peerURL, term, wake)
	}

	n.matchIndex[n.id] = len(n.log)
}

func (n *Node) runHeartbeatPeer(peerId int, url string, term int, wake <-chan struct{}) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	n.replicatePeer(peerId, url, term)

	for {
		n.mu.Lock()
		stillLeader := n.storageErr == nil && n.role == Leader && n.currentTerm == term
		n.mu.Unlock()
		if !stillLeader {
			return
		}

		select {
		case <-n.stopCh:
			return
		case <-wake:
			n.replicatePeer(peerId, url, term)
		case <-ticker.C:
			n.replicatePeer(peerId, url, term)
		}
	}
}

func (n *Node) replicatePeer(peerId int, url string, term int) {
	for {
		n.mu.Lock()
		if n.storageErr != nil || n.role != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}

		next := n.nextIndex[peerId]
		if next < 1 || next > len(n.log)+1 {
			next = len(n.log) + 1
			n.nextIndex[peerId] = next
		}
		prevLogIndex := next - 1
		prevLogTerm, ok := n.logTermLocked(prevLogIndex)
		if !ok {
			n.mu.Unlock()
			return
		}

		start := next - 1
		end := start + maxEntriesPerAppend

		if end > len(n.log) {
			end = len(n.log)
		}

		entries := copyLogEntries(n.log[start:end])
		args := AppendEntriesArgs{
			Term:         n.currentTerm,
			LeaderId:     n.id,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entries,
			LeaderCommit: n.commitIndex,
		}
		n.mu.Unlock()

		var res AppendEntriesRes
		if err := n.sendRPC(url+"/raft/append_entries", args, &res); err != nil {
			if n.ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
				log.Printf("[node %d] AppendEntries peer=%d term=%d timed out (%s)", n.id, peerId, term, rpcTimeout)
			}
			return
		}

		n.mu.Lock()
		if res.Term > n.currentTerm {
			if err := n.observeHigherTermLocked(res.Term); err != nil {
				log.Printf("[node %d] cannot persist higher term: %v", n.id, err)
			}
			n.mu.Unlock()
			return
		}
		if n.storageErr != nil || n.role != Leader || n.currentTerm != term || res.Term != term {
			n.mu.Unlock()
			return
		}

		if !res.Success {
			n.nextIndex[peerId] = res.ConflictIndex
			n.matchIndex[peerId] = 0
			n.mu.Unlock()
			return
		}

		acknowledgedIndex := args.PrevLogIndex + len(args.Entries)
		if acknowledgedIndex > n.matchIndex[peerId] {
			n.matchIndex[peerId] = acknowledgedIndex
		}
		if n.nextIndex[peerId] < acknowledgedIndex+1 {
			n.nextIndex[peerId] = acknowledgedIndex + 1
		}

		n.advanceCommitIndexLocked()
		moreEntries := n.nextIndex[peerId] <= len(n.log)
		n.mu.Unlock()

		if !moreEntries {
			return
		}
	}
}

func (n *Node) lastLogTermLocked() int {
	if len(n.log) == 0 {
		return 0
	}
	return n.log[len(n.log)-1].Term
}

func (n *Node) logTermLocked(index int) (int, bool) {
	if index == 0 {
		return 0, true
	}
	if index < 0 || index > len(n.log) {
		return 0, false
	}
	return n.log[index-1].Term, true
}

func (n *Node) advanceCommitIndexLocked() {
	majority := len(n.peers)/2 + 1
	for index := len(n.log); index > n.commitIndex; index-- {
		if n.log[index-1].Term != n.currentTerm {
			continue
		}

		replicated := 0
		for peerID := range n.peers {
			if peerID == n.id {
				if len(n.log) >= index {
					replicated++
				}
			} else if n.matchIndex[peerID] >= index {
				replicated++
			}
		}

		if replicated >= majority {
			n.commitIndex = index
			n.notifyCommitChangedLocked()
			n.notifyReplicationLocked()
			return
		}
	}
}

func (n *Node) notifyReplicationLocked() {
	for _, wake := range n.replicateCh {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

// Wake waiters on log, application or leadership changes. They recheck under n.mu.
func (n *Node) notifyCommitChangedLocked() {
	if n.commitChanged != nil {
		close(n.commitChanged)
	}
	n.commitChanged = make(chan struct{})
}

func (n *Node) observeHigherTermLocked(term int) error {
	if term <= n.currentTerm {
		return nil
	}

	n.stepDownLocked(term)
	return n.saveStateLocked()
}

// The caller persists the higher term and any vote together before unlocking.
func (n *Node) stepDownLocked(term int) {
	n.currentTerm = term
	n.votedFor = noVote
	n.role = Follower
	n.leaderID = 0
	n.notifyCommitChangedLocked()
}

func (n *Node) sendRPC(url string, body interface{}, result interface{}) error {
	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal rpc request: %w", err)
	}

	req, err := http.NewRequestWithContext(n.ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("create rpc request for %s: %w", url, err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := n.client.Do(req)
	if err != nil {
		return fmt.Errorf("send rpc to %s: %w", url, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("rpc %s returned http status %s", url, resp.Status)
	}
	if err := json.NewDecoder(resp.Body).Decode(result); err != nil {
		return fmt.Errorf("decode rpc response from %s: %w", url, err)
	}

	return nil
}

func (n *Node) saveStateLocked() error {
	started := time.Now()
	defer func() {
		if elapsed := time.Since(started); elapsed >= rpcTimeout/2 {
			log.Printf("[node %d] slow storage term=%d entries=%d elapsed=%s", n.id, n.currentTerm, len(n.log), elapsed)
		}
	}()
	if n.storageErr != nil {
		return n.storageErr
	}

	state := PersistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         copyLogEntries(n.log),
	}
	data, err := json.Marshal(state)
	if err != nil {
		return n.failStorageLocked(err)
	}

	dir := filepath.Dir(n.statePath)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return n.failStorageLocked(err)
	}

	tmp, err := os.CreateTemp(dir, ".raft-state-*")
	if err != nil {
		return n.failStorageLocked(err)
	}
	tmpName := tmp.Name()
	keepTemp := false
	defer func() {
		if !keepTemp {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return n.failStorageLocked(err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return n.failStorageLocked(err)
	}
	if err := tmp.Close(); err != nil {
		return n.failStorageLocked(err)
	}
	if err := os.Rename(tmpName, n.statePath); err != nil {
		return n.failStorageLocked(err)
	}
	keepTemp = true

	dirFile, err := os.Open(dir)
	if err != nil {
		return n.failStorageLocked(err)
	}
	if err := dirFile.Sync(); err != nil {
		_ = dirFile.Close()
		return n.failStorageLocked(err)
	}
	if err := dirFile.Close(); err != nil {
		return n.failStorageLocked(err)
	}

	return nil
}

func (n *Node) failStorageLocked(err error) error {
	if n.storageErr == nil {
		n.storageErr = fmt.Errorf("persistent storage failure: %w", err)
		n.role = Follower
		n.notifyCommitChangedLocked()
		log.Printf("[node %d] %v", n.id, n.storageErr)
	}
	return n.storageErr
}

func (n *Node) loadPersistentState() error {
	if err := os.MkdirAll(filepath.Dir(n.statePath), 0o700); err != nil {
		return fmt.Errorf("create state directory: %w", err)
	}

	data, err := os.ReadFile(n.statePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read persistent state: %w", err)
	}

	var state PersistentState
	if err := json.Unmarshal(data, &state); err != nil {
		return fmt.Errorf("decode persistent state: %w", err)
	}

	n.currentTerm = state.CurrentTerm
	n.votedFor = state.VotedFor
	n.log = copyLogEntries(state.Log)
	if n.log == nil {
		n.log = make([]LogEntry, 0)
	}
	return nil
}

func copyLogEntries(entries []LogEntry) []LogEntry {
	if len(entries) == 0 {
		return []LogEntry{}
	}

	copied := make([]LogEntry, len(entries))
	for i, entry := range entries {
		copied[i] = entry
		if entry.Command != nil {
			copied[i].Command = append([]byte(nil), entry.Command...)
		}
	}
	return copied
}
