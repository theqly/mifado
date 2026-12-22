package node

import (
	"context"
	"encoding/json"
)

const opPut = "put"

type putCommand struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

func (n *Node) Put(ctx context.Context, key string, value json.RawMessage) (int, error) {
	command, err := json.Marshal(putCommand{Key: key, Value: value})
	if err != nil {
		return 0, err
	}
	result, err := n.propose(ctx, LogEntry{Op: opPut, Command: command})
	return result.Index, err
}

func (n *Node) Leader() (id int, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID, n.role == Leader
}

func (n *Node) LeaderForRead(ctx context.Context) (id int, ready bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	// When elections overlap a GET, allow one election window for discovery.
	// The existing request deadline still bounds the wait for application.
	discovery, cancel := context.WithTimeout(ctx, maxElectionTimeout)
	defer cancel()
	for n.storageErr == nil {
		wait := discovery
		if n.role == Leader {
			if n.lastApplied >= n.leaderStartIndex {
				return n.id, true
			}
			wait = ctx
		} else if n.leaderID != 0 {
			return n.leaderID, false
		}
		if err := n.waitForChangeLocked(wait); err != nil {
			return 0, false
		}
	}
	return 0, false
}

func (n *Node) Get(key string) (json.RawMessage, bool) {
	n.kvMu.RLock()
	defer n.kvMu.RUnlock()
	value, ok := n.kv[key]
	return append(json.RawMessage(nil), value...), ok
}

func (n *Node) runApplier() {
	for {
		n.mu.Lock()
		if n.storageErr != nil || n.ctx.Err() != nil {
			n.mu.Unlock()
			return
		}
		if n.lastApplied == n.commitIndex {
			err := n.waitForChangeLocked(n.ctx)
			n.mu.Unlock()
			if err != nil {
				return
			}
			continue
		}
		entry := n.log[n.lastApplied]
		n.mu.Unlock()

		if entry.Op == opPut {
			var put putCommand
			if err := json.Unmarshal(entry.Command, &put); err != nil {
				n.mu.Lock()
				n.failStorageLocked(err)
				n.mu.Unlock()
				return
			}
			n.kvMu.Lock()
			n.kv[put.Key] = put.Value
			n.kvMu.Unlock()
		}

		n.mu.Lock()
		n.lastApplied++
		n.notifyCommitChangedLocked()
		n.mu.Unlock()
	}
}
