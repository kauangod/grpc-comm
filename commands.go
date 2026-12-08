package main

import (
	"context"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (n *Node) Set(ctx context.Context, req *CommandRequest) (*CommandResponse, error) {
	return n.command(ctx, "SET", req)
}

func (n *Node) Add(ctx context.Context, req *CommandRequest) (*CommandResponse, error) {
	return n.command(ctx, "ADD", req)
}

func (n *Node) Get(_ context.Context, req *ReadRequest) (*ReadResponse, error) {
	if strings.TrimSpace(req.GetKey()) == "" {
		return nil, status.Error(codes.InvalidArgument, "chave obrigatória")
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	value, found := n.store.Committed.Values[req.GetKey()]
	return &ReadResponse{Value: value, Found: found, CommitIndex: n.store.Committed.Index}, nil
}

func (n *Node) command(ctx context.Context, operation string, req *CommandRequest) (*CommandResponse, error) {
	if strings.TrimSpace(req.GetKey()) == "" {
		return nil, status.Error(codes.InvalidArgument, "chave obrigatória")
	}

	n.mu.Lock()
	if n.role != leader {
		response := &CommandResponse{LeaderId: n.leaderID}
		n.mu.Unlock()
		return response, nil
	}
	if err := ctx.Err(); err != nil {
		n.mu.Unlock()
		return nil, status.FromContextError(err).Err()
	}
	now := time.Now()
	active := 1
	for _, last := range n.lastSeen {
		if now.Sub(last) <= peerTimeout {
			active++
		}
	}
	if active < quorum {
		n.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "sem quórum ativo, comando não gravado")
	}
	lastIndex, _ := n.lastPositionLocked()
	term := n.store.Meta.Term
	entry := Entry{
		Index: lastIndex + 1, Term: term, Op: operation, Key: req.GetKey(), Value: req.GetValue(),
	}
	n.persist(n.store.ReplaceFrom(entry.Index, []Entry{entry}))
	n.mu.Unlock()

	return n.waitForCommit(ctx, term, entry.Index)
}

func (n *Node) waitForCommit(ctx context.Context, term, index uint64) (*CommandResponse, error) {
	for {
		n.mu.Lock()
		if n.role != leader || n.store.Meta.Term != term {
			n.mu.Unlock()
			return nil, status.Error(codes.Aborted, "liderança mudou após gravar, resultado desconhecido")
		}
		if n.store.Committed.Index >= index {
			n.mu.Unlock()
			return &CommandResponse{LeaderId: n.id, CommitIndex: index}, nil
		}
		change := n.changed
		n.mu.Unlock()

		select {
		case <-ctx.Done():
			return nil, status.Error(status.FromContextError(ctx.Err()).Code(),
				"conexão encerrada após gravar, resultado desconhecido")
		case <-change:
		}
	}
}
