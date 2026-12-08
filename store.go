package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
)

type Entry struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value int64  `json:"value"`
}

type Meta struct {
	Term     uint64 `json:"term"`
	VotedFor string `json:"voted_for"`
}

type Committed struct {
	Index  uint64           `json:"index"`
	Term   uint64           `json:"term"`
	Values map[string]int64 `json:"values"`
}

type Store struct {
	dir       string
	Meta      Meta
	Committed Committed
	Log       []Entry
}

func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	state := &Store{
		dir: dir,
		Committed: Committed{
			Values: make(map[string]int64),
		},
		Log: []Entry{},
	}
	if err := state.loadOrCreate("meta.json", &state.Meta); err != nil {
		return nil, err
	}
	if err := state.loadOrCreate("log.json", &state.Log); err != nil {
		return nil, err
	}
	if err := state.loadCommitted(); err != nil {
		return nil, err
	}
	return state, nil
}

func (s *Store) loadCommitted() error {
	const name = "committed.json"
	data, err := os.ReadFile(filepath.Join(s.dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return s.save(name, s.Committed)
	}
	if err != nil {
		return err
	}

	// A pointer distinguishes an older file from one with an explicit zero term.
	snapshot := struct {
		*Committed
		Term *uint64 `json:"term"`
	}{Committed: &s.Committed}
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	if s.Committed.Values == nil {
		s.Committed.Values = make(map[string]int64)
	}
	if snapshot.Term != nil {
		s.Committed.Term = *snapshot.Term
		return nil
	}

	index := s.Committed.Index
	if index > 0 {
		if index > uint64(len(s.Log)) || s.Log[index-1].Index != index {
			return fmt.Errorf("%s: entrada consolidada %d ausente no log", name, index)
		}
		s.Committed.Term = s.Log[index-1].Term
	}
	return s.save(name, s.Committed)
}

func (s *Store) SaveMeta(meta Meta) error {
	if err := s.save("meta.json", meta); err != nil {
		return err
	}
	s.Meta = meta
	return nil
}

func (s *Store) ReplaceFrom(index uint64, entries []Entry) error {
	if index <= s.Committed.Index || index > uint64(len(s.Log)+1) {
		return fmt.Errorf("não é possível escrever no índice %d do log", index)
	}
	log := append(slices.Clone(s.Log[:index-1]), entries...)

	if err := s.save("log.json", log); err != nil {
		return err
	}
	s.Log = log
	return nil
}

func (s *Store) Apply(index uint64) error {
	if index <= s.Committed.Index {
		return nil
	}
	if index > uint64(len(s.Log)) {
		return fmt.Errorf("commit %d além do log local", index)
	}

	committed := s.Committed
	committed.Values = maps.Clone(committed.Values)
	for _, entry := range s.Log[committed.Index:index] {
		switch entry.Op {
		case "SET":
			committed.Values[entry.Key] = entry.Value
		case "ADD":
			committed.Values[entry.Key] += entry.Value
		default:
			return fmt.Errorf("operação inválida no índice %d: %q", entry.Index, entry.Op)
		}
	}
	committed.Index = index
	committed.Term = s.Log[index-1].Term
	if err := s.save("committed.json", committed); err != nil {
		return err
	}
	s.Committed = committed
	return nil
}

func (s *Store) loadOrCreate(name string, value any) error {
	data, err := os.ReadFile(filepath.Join(s.dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return s.save(name, value)
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, value); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

func (s *Store) save(name string, value any) error {
	file, err := os.CreateTemp(s.dir, ".state-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()

	if err := json.NewEncoder(file).Encode(value); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), filepath.Join(s.dir, name)); err != nil {
		return err
	}

	dir, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
