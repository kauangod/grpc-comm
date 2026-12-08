package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestCommittedPersistsLastAppliedTerm(t *testing.T) {
	dir := t.TempDir()
	state, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "committed.json")
	assertSnapshot := func(index, term uint64, value int64) {
		t.Helper()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var snapshot struct {
			Index  uint64           `json:"index"`
			Term   *uint64          `json:"term"`
			Values map[string]int64 `json:"values"`
		}
		if err := json.Unmarshal(data, &snapshot); err != nil {
			t.Fatal(err)
		}
		if snapshot.Index != index || snapshot.Term == nil || *snapshot.Term != term || snapshot.Values["a"] != value {
			t.Fatalf("committed.json = %s, esperado índice=%d termo=%d valor de a=%d", data, index, term, value)
		}
	}
	assertSnapshot(0, 0, 0)

	if err := state.SaveMeta(Meta{Term: 5}); err != nil {
		t.Fatal(err)
	}
	if err := state.ReplaceFrom(1, []Entry{
		{Index: 1, Term: 2, Op: "SET", Key: "a", Value: 10},
		{Index: 2, Term: 3, Op: "ADD", Key: "a", Value: 5},
		{Index: 3, Term: 4, Op: "ADD", Key: "a", Value: 20},
	}); err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(2); err != nil {
		t.Fatal(err)
	}
	assertSnapshot(2, 3, 15)

	legacy := []byte(`{"index":2,"values":{"a":15}}`)
	if err := os.WriteFile(path, legacy, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); err != nil {
		t.Fatal(err)
	}
	assertSnapshot(2, 3, 15)
	state, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if state.Committed.Term != 3 {
		t.Fatalf("termo consolidado após reabrir = %d, esperado 3", state.Committed.Term)
	}
	if err := state.Apply(2); err != nil {
		t.Fatal(err)
	}
	assertSnapshot(2, 3, 15)
}
