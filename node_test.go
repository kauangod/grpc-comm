package main

import (
	"context"
	"testing"
)

func testNode(t *testing.T, id string, term uint64, entries ...Entry) (*Node, *Store, string) {
	t.Helper()
	dir := t.TempDir()
	state, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.SaveMeta(Meta{Term: term}); err != nil {
		t.Fatal(err)
	}
	if err := state.ReplaceFrom(1, entries); err != nil {
		t.Fatal(err)
	}
	peers := map[string]ClusterClient{"n1": nil, "n2": nil, "n3": nil, "n4": nil}
	delete(peers, id)
	return NewNode(id, peers, state), state, dir
}

func TestVotePersistsAndRejectsOlderLog(t *testing.T) {
	ctx := context.Background()
	node, _, dir := testNode(t, "n1", 2, Entry{Index: 1, Term: 2, Op: "SET", Key: "a", Value: 1})

	vote := func(candidate string, term, lastTerm, lastIndex uint64) bool {
		t.Helper()
		reply, err := node.RequestVote(ctx, &VoteRequest{
			CandidateId: candidate, Term: term, LastTerm: lastTerm, LastIndex: lastIndex,
		})
		if err != nil {
			t.Fatal(err)
		}
		return reply.Granted
	}

	if vote("n2", 3, 1, 10) || vote("n2", 3, 2, 0) {
		t.Fatal("voto concedido a candidato com log anterior")
	}
	if !vote("n3", 3, 2, 1) {
		t.Fatal("candidato atualizado não recebeu voto")
	}

	reopened, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	node = NewNode("n1", node.peers, reopened)
	if vote("n2", 3, 2, 1) || vote("n3", 2, 2, 1) || !vote("n3", 3, 2, 1) {
		t.Fatal("o termo e o voto deveriam sobreviver ao reinício")
	}
}

func TestCommitRequiresMatchingQuorumInCurrentTerm(t *testing.T) {
	ctx := context.Background()
	first := Entry{Index: 1, Term: 1, Op: "SET", Key: "a", Value: 1}
	old := Entry{Index: 2, Term: 1, Op: "SET", Key: "b", Value: 2}
	current := Entry{Index: 3, Term: 3, Op: "ADD", Key: "b", Value: 3}
	primary, primaryState, _ := testNode(t, "n1", 3, first, old, current)
	replica2, state2, _ := testNode(t, "n2", 3, first, old)
	replica3, state3, _ := testNode(t, "n3", 3, first, old)

	for _, state := range []*Store{primaryState, state2, state3} {
		if err := state.Apply(1); err != nil {
			t.Fatal(err)
		}
	}
	primary.role, primary.leaderID = leader, "n1"

	fetch := func(id string, index, term uint64) (*FetchRequest, *FetchResponse) {
		t.Helper()
		req := &FetchRequest{FollowerId: id, Term: 3, PrevIndex: index, PrevTerm: term}
		reply, err := primary.Fetch(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return req, reply
	}
	receive := func(replica *Node, index, term uint64) {
		t.Helper()
		req, reply := fetch(replica.id, index, term)
		if !reply.Match {
			t.Fatalf("esperava prefixo correspondente para %s no índice %d", replica.id, index)
		}
		replica.useFetchReply("n1", req, reply)
	}

	receive(replica2, 2, 1)
	receive(replica3, 2, 1)
	if primaryState.Committed.Index != 1 {
		t.Fatal("um quórum de entradas do termo anterior não autoriza commit direto")
	}
	if _, visible := state2.Committed.Values["b"]; visible || len(state2.Log) != 3 {
		t.Fatalf("b deveria existir só no log: banco=%v, log=%v", state2.Committed, state2.Log)
	}

	fetch("n2", 3, 3)
	if _, reply := fetch("n4", 3, 1); reply.Match || primaryState.Committed.Index != 1 {
		t.Fatal("um ACK com termo divergente não deve completar o quórum")
	}
	fetch("n3", 3, 3)
	receive(replica2, 3, 3)
	if primaryState.Committed.Index != 3 || state2.Committed.Values["b"] != 5 || len(state2.Log) != 3 {
		t.Fatalf("esperava ambos os comandos consolidados: banco=%v, log=%v", state2.Committed, state2.Log)
	}

	// Um nó novo, com o log vazio, recebe o log inteiro e o índice de commit.
	fresh, freshState, _ := testNode(t, "n4", 3)
	req, reply := fetch("n4", 0, 0)
	if !reply.Match || len(reply.Entries) != 3 {
		t.Fatalf("esperava o log completo para a réplica vazia: %v", reply)
	}
	fresh.useFetchReply("n1", req, reply)
	if freshState.Committed.Index != 3 || freshState.Committed.Values["b"] != 5 || len(freshState.Log) != 3 {
		t.Fatalf("esperava a réplica vazia atualizada: banco=%v, log=%v", freshState.Committed, freshState.Log)
	}
}

func TestFetchTruncatesDivergentSuffix(t *testing.T) {
	ctx := context.Background()
	common := Entry{Index: 1, Term: 1, Op: "SET", Key: "a", Value: 1}
	conflict := Entry{Index: 2, Term: 2, Op: "SET", Key: "b", Value: 9}
	accepted := Entry{Index: 2, Term: 3, Op: "SET", Key: "c", Value: 2}
	primary, _, _ := testNode(t, "n1", 3, common, accepted)
	replica, state, _ := testNode(t, "n2", 3, common, conflict)
	primary.role, primary.leaderID = leader, "n1"

	req := &FetchRequest{FollowerId: "n2", Term: 3, PrevIndex: 2, PrevTerm: 2}
	reply, err := primary.Fetch(ctx, req)
	if err != nil || reply.Match {
		t.Fatalf("esperava divergência sem correspondência: %v, %v", reply, err)
	}
	replica.useFetchReply("n1", req, reply)

	req = &FetchRequest{FollowerId: "n2", Term: 3, PrevIndex: 1, PrevTerm: 1}
	reply, err = primary.Fetch(ctx, req)
	if err != nil || !reply.Match || len(reply.Entries) != 1 {
		t.Fatalf("esperava correspondência no prefixo comum e o sufixo do líder: %v, %v", reply, err)
	}
	replica.useFetchReply("n1", req, reply)
	if len(state.Log) != 2 || state.Log[0] != common || state.Log[1] != accepted || state.Committed.Index != 0 {
		t.Fatalf("esperava a entrada divergente truncada e o sufixo do líder no lugar: %v, %v", state.Log, state.Committed)
	}
}

func TestGetAnswersFromCommittedState(t *testing.T) {
	ctx := context.Background()
	pending := Entry{Index: 1, Term: 1, Op: "SET", Key: "a", Value: 7}
	node, state, _ := testNode(t, "n1", 1, pending)

	read := func(key string) *ReadResponse {
		t.Helper()
		reply, err := node.Get(ctx, &ReadRequest{Key: key})
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}

	if reply := read("a"); reply.Found || reply.Value != 0 || reply.CommitIndex != 0 {
		t.Fatalf("entrada pendente vazou para a leitura: %v", reply)
	}
	if err := state.Apply(1); err != nil {
		t.Fatal(err)
	}
	if reply := read("a"); !reply.Found || reply.Value != 7 || reply.CommitIndex != 1 {
		t.Fatalf("esperava o valor consolidado: %v", reply)
	}
	if reply := read("ausente"); reply.Found {
		t.Fatalf("chave inexistente devolvida como encontrada: %v", reply)
	}
}
