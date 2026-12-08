package main

import (
	"context"
	"log"
	"time"
)

func (n *Node) RequestVote(_ context.Context, req *VoteRequest) (*VoteResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	response := &VoteResponse{Term: n.store.Meta.Term}
	if _, known := n.peers[req.GetCandidateId()]; !known {
		return response, nil
	}
	n.observeTermLocked(req.GetTerm())
	response.Term = n.store.Meta.Term
	if req.GetTerm() != response.Term {
		return response, nil
	}
	votedFor := n.store.Meta.VotedFor
	if votedFor != "" && votedFor != req.GetCandidateId() {
		return response, nil
	}
	lastIndex, lastTerm := n.lastPositionLocked()
	if req.GetLastTerm() < lastTerm || (req.GetLastTerm() == lastTerm && req.GetLastIndex() < lastIndex) {
		return response, nil
	}

	if votedFor != req.GetCandidateId() {
		n.persist(n.store.SaveMeta(Meta{Term: response.Term, VotedFor: req.GetCandidateId()}))
	}
	n.resetElectionLocked()
	response.Granted = true
	return response, nil
}

func (n *Node) campaign(ctx context.Context) {
	n.mu.Lock()
	if n.role == leader || time.Now().Before(n.electionDeadline) {
		n.mu.Unlock()
		return
	}

	term := n.store.Meta.Term + 1
	n.persist(n.store.SaveMeta(Meta{Term: term, VotedFor: n.id}))
	n.role = candidate
	n.leaderID = ""
	n.resetElectionLocked()
	lastIndex, lastTerm := n.lastPositionLocked()
	log.Printf("node=%s role=%s term=%d", n.id, n.role, term)
	n.mu.Unlock()

	request := &VoteRequest{
		CandidateId: n.id, Term: term, LastIndex: lastIndex, LastTerm: lastTerm,
	}
	rpcContext, cancel := context.WithTimeout(ctx, voteTimeout)
	defer cancel()

	replies := make(chan *VoteResponse, len(n.peers))
	for _, peer := range n.peers {
		go func() {
			response, _ := peer.RequestVote(rpcContext, request)
			replies <- response
		}()
	}
	votes := 1
	for range n.peers {
		select {
		case <-rpcContext.Done():
			return
		case response := <-replies:
			if response == nil {
				continue
			}
			n.mu.Lock()
			n.observeTermLocked(response.GetTerm())
			if n.role != candidate || n.store.Meta.Term != term {
				n.mu.Unlock()
				return
			}
			if response.GetGranted() && response.GetTerm() == term {
				votes++
			}
			if votes >= quorum {
				n.role = leader
				n.leaderID = n.id
				clear(n.lastSeen)
				clear(n.matchIndex)
				log.Printf("node=%s role=%s term=%d", n.id, n.role, term)
				n.mu.Unlock()
				return
			}
			n.mu.Unlock()
		}
	}
}
