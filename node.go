package main

import (
	"context"
	"log"
	"math/rand/v2"
	"sync"
	"time"
)

const (
	follower  = "follower"
	candidate = "candidate"
	leader    = "leader"
	quorum    = 3

	fetchInterval = 100 * time.Millisecond
	fetchTimeout  = 80 * time.Millisecond
	voteTimeout   = 160 * time.Millisecond
	peerTimeout   = 450 * time.Millisecond
)

type Node struct {
	UnimplementedClusterServer

	mu    sync.Mutex
	id    string
	peers map[string]ClusterClient
	store *Store

	role             string
	leaderID         string
	electionDeadline time.Time
	probeIndex       uint64
	lastSeen         map[string]time.Time
	matchIndex       map[string]uint64
	changed          chan struct{}
}

func NewNode(id string, peers map[string]ClusterClient, state *Store) *Node {
	n := &Node{
		id: id, peers: peers, store: state, role: follower,
		lastSeen: make(map[string]time.Time), matchIndex: make(map[string]uint64),
		changed: make(chan struct{}),
	}
	n.probeIndex, _ = n.lastPositionLocked()
	n.resetElectionLocked()
	return n
}

func (n *Node) Run(ctx context.Context) {
	ticker := time.NewTicker(fetchInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n.mu.Lock()
			role := n.role
			expired := time.Now().After(n.electionDeadline)
			n.mu.Unlock()
			if role == leader {
				continue
			}
			if expired {
				n.campaign(ctx)
			} else {
				n.fetchRound(ctx)
			}
		}
	}
}

func (n *Node) Status(ctx context.Context, status *StatusRequest) (*StatusResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return &StatusResponse{
		Id: n.id, Role: n.role, Term: n.store.Meta.Term,
		CommitIndex: n.store.Committed.Index, LeaderId: n.leaderID,
	}, nil
}

func (n *Node) resetElectionLocked() {
	n.electionDeadline = time.Now().Add(time.Duration(450+rand.IntN(450)) * time.Millisecond)
}

func (n *Node) observeTermLocked(term uint64) {
	if term <= n.store.Meta.Term {
		return
	}
	n.persist(n.store.SaveMeta(Meta{Term: term}))
	n.role = follower
	n.leaderID = ""
	n.probeIndex, _ = n.lastPositionLocked()
	n.notifyLocked()
	log.Printf("node=%s role=%s term=%d", n.id, n.role, term)
}

func (n *Node) lastPositionLocked() (uint64, uint64) {
	size := len(n.store.Log)
	if size == 0 {
		return 0, 0
	}
	return n.store.Log[size-1].Index, n.store.Log[size-1].Term
}

func (n *Node) termAtLocked(index uint64) (uint64, bool) {
	if index > uint64(len(n.store.Log)) {
		return 0, false
	}
	if index == 0 {
		return 0, true
	}
	return n.store.Log[index-1].Term, true
}

func (n *Node) notifyLocked() {
	close(n.changed)
	n.changed = make(chan struct{})
}

func (n *Node) persist(err error) {
	if err != nil {
		log.Fatalf("node=%s persistence: %v", n.id, err)
	}
}
