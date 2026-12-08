package main

import (
	"context"
	"log"
	"slices"
	"time"
)

func (n *Node) Fetch(_ context.Context, req *FetchRequest) (*FetchResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	response := &FetchResponse{Term: n.store.Meta.Term}
	if _, known := n.peers[req.GetFollowerId()]; !known {
		return response, nil
	}
	n.observeTermLocked(req.GetTerm())
	response.Term = n.store.Meta.Term
	response.LeaderId = n.leaderID

	if n.role != leader || req.GetTerm() != response.Term {
		return response, nil
	}
	n.lastSeen[req.GetFollowerId()] = time.Now()
	index := req.GetPrevIndex()
	previousTerm, found := n.termAtLocked(index)
	if !found || previousTerm != req.GetPrevTerm() {
		return response, nil
	}

	n.matchIndex[req.GetFollowerId()] = max(n.matchIndex[req.GetFollowerId()], index)
	n.advanceCommitLocked()
	response.CommitIndex = n.store.Committed.Index
	response.Match = true
	for _, entry := range n.store.Log[index:] {
		response.Entries = append(response.Entries, &ReplicatedEntry{
			Index: entry.Index, Term: entry.Term, Op: entry.Op, Key: entry.Key, Value: entry.Value,
		})
	}
	return response, nil
}

func (n *Node) advanceCommitLocked() {
	for i := len(n.store.Log) - 1; i >= 0; i-- {
		entry := n.store.Log[i]
		if entry.Index <= n.store.Committed.Index {
			return
		}
		if entry.Term != n.store.Meta.Term {
			continue
		}
		copies := 1
		for _, index := range n.matchIndex {
			if index >= entry.Index {
				copies++
			}
		}
		if copies >= quorum {
			n.applyLocked(entry.Index)
			return
		}
	}
}

func (n *Node) applyLocked(index uint64) {
	if index <= n.store.Committed.Index {
		return
	}
	n.persist(n.store.Apply(index))
	n.notifyLocked()
	log.Printf("node=%s term=%d commit=%d", n.id, n.store.Meta.Term, index)
}

func (n *Node) fetchRound(ctx context.Context) {
	n.mu.Lock()
	if n.role == leader {
		n.mu.Unlock()
		return
	}
	term, found := n.termAtLocked(n.probeIndex)
	if !found {
		n.probeIndex, term = n.lastPositionLocked()
	}
	request := &FetchRequest{
		FollowerId: n.id, Term: n.store.Meta.Term, PrevIndex: n.probeIndex, PrevTerm: term,
	}
	knownLeader := n.leaderID
	n.mu.Unlock()

	rpcContext, cancel := context.WithTimeout(ctx, fetchTimeout)
	defer cancel()
	type result struct {
		id       string
		response *FetchResponse
	}
	replies := make(chan result, len(n.peers))
	calls := 0
	for id, peer := range n.peers {
		if knownLeader != "" && id != knownLeader {
			continue
		}
		calls++
		go func() {
			response, _ := peer.Fetch(rpcContext, request)
			replies <- result{id: id, response: response}
		}()
	}

	heardLeader := false
	for i := 0; i < calls; i++ {
		select {
		case <-rpcContext.Done():
			i = calls
		case reply := <-replies:
			if reply.response != nil {
				if n.useFetchReply(reply.id, request, reply.response) {
					heardLeader = true
				}
			}
		}
	}
	if knownLeader != "" && !heardLeader {
		n.mu.Lock()
		if n.role != leader && n.leaderID == knownLeader {
			n.leaderID = ""
		}
		n.mu.Unlock()
	}
}

func (n *Node) useFetchReply(peerID string, req *FetchRequest, reply *FetchResponse) bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.observeTermLocked(reply.GetTerm())
	if n.role == leader || reply.GetTerm() != n.store.Meta.Term || reply.GetLeaderId() != peerID {
		return false
	}

	if n.leaderID != "" && n.leaderID != peerID {
		return false
	}
	n.role = follower
	n.leaderID = peerID
	n.resetElectionLocked()
	if req.GetTerm() != reply.GetTerm() {
		return true
	}

	anchor := req.GetPrevIndex()
	if !reply.GetMatch() {
		if anchor > 0 {
			n.probeIndex = anchor - 1
		}
		return true
	}
	if term, found := n.termAtLocked(anchor); !found || term != req.GetPrevTerm() {
		return true
	}

	suffix := make([]Entry, 0, len(reply.GetEntries()))
	for _, entry := range reply.GetEntries() {
		if entry.GetIndex() != anchor+uint64(len(suffix))+1 {
			return true
		}
		suffix = append(suffix, Entry{
			Index: entry.GetIndex(), Term: entry.GetTerm(), Op: entry.GetOp(),
			Key: entry.GetKey(), Value: entry.GetValue(),
		})
	}
	if !slices.Equal(suffix, n.store.Log[anchor:]) {
		n.persist(n.store.ReplaceFrom(anchor+1, suffix))
	}
	n.applyLocked(min(reply.GetCommitIndex(), anchor+uint64(len(suffix))))
	n.probeIndex = anchor + uint64(len(suffix))
	return true
}
