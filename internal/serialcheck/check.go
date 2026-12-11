// Package serialcheck decides whether a transaction history is serializable by looking for a cycle in its direct serialization graph (Adya).
package serialcheck

import (
	"fmt"
	"slices"
	"sort"
)

// Edge kinds of the direct serialization graph.
const (
	WriteDependency         = "ww"
	ReadDependency          = "wr"
	AntiDependency          = "rw"
	PredicateAntiDependency = "rw-scan"
)

// Read is a point read of Key that saw the value written by transaction Saw ("" means the key did not exist yet).
type Read struct {
	Key string
	Saw string
}

// Scan read every key in [Start, End); Saw maps each key it returned to the transaction whose value it saw.
type Scan struct {
	Start string
	End   string
	Saw   map[string]string
}

// Txn is one transaction: every value it writes names it, Deletes lists the Writes that were deletes, a read-only one is Committed with no Writes.
// With Snapshot set, a key it found absent read the newest version at or below Snapshot (which must be a delete); without, the initial "does not exist".
type Txn struct {
	ID        string
	Committed bool
	CommitTs  uint64
	Snapshot  uint64
	Reads     []Read
	Scans     []Scan
	Writes    []string
	Deletes   []string
}

// Edge says From must come before To in any serial order.
type Edge struct {
	From string
	To   string
	Kind string
	Key  string
}

func (edge Edge) String() string {
	return fmt.Sprintf("%s -%s(%s)-> %s", edge.From, edge.Kind, edge.Key, edge.To)
}

type version struct {
	writer  string
	ts      uint64
	deleted bool
}

type graph struct {
	versions map[string][]version
	edges    map[string][]Edge
}

func (graph *graph) add(from, to, kind, key string) {
	if from == "" || to == "" || from == to {
		return
	}
	graph.edges[from] = append(graph.edges[from], Edge{From: from, To: to, Kind: kind, Key: key})
}

func (graph *graph) read(reader Txn, key, saw, kind string) error {
	if saw == reader.ID {
		return nil
	}
	versions := graph.versions[key]
	if len(versions) == 0 {
		versions = []version{{deleted: true}}
	}
	position := slices.IndexFunc(versions, func(candidate version) bool { return candidate.writer == saw })
	if saw == "" && reader.Snapshot > 0 {
		position = 0
		for index, candidate := range versions {
			if candidate.ts <= reader.Snapshot {
				position = index
			}
		}
		if !versions[position].deleted {
			return fmt.Errorf("serialcheck: %s found %s absent at %d, but %s's value was visible", reader.ID, key, reader.Snapshot, versions[position].writer)
		}
	}
	switch {
	case position < 0:
		return fmt.Errorf("serialcheck: %s read %s written by %s, which did not commit", reader.ID, key, saw)
	case saw != "" && versions[position].deleted:
		return fmt.Errorf("serialcheck: %s read a value of %s from %s, which deleted it", reader.ID, key, saw)
	}
	graph.add(versions[position].writer, reader.ID, ReadDependency, key)
	if position+1 < len(versions) {
		graph.add(reader.ID, versions[position+1].writer, kind, key)
	}
	return nil
}

// Check returns the edges of one cycle among the committed transactions, or nil when the history is serializable.
func Check(history []Txn) ([]Edge, error) {
	committed := []Txn{}
	for _, txn := range history {
		if txn.Committed {
			committed = append(committed, txn)
		}
	}
	writers := slices.Clone(committed)
	sort.Slice(writers, func(first, second int) bool { return writers[first].CommitTs < writers[second].CommitTs })
	built := &graph{versions: map[string][]version{}, edges: map[string][]Edge{}}
	for _, writer := range writers {
		for _, key := range writer.Writes {
			if len(built.versions[key]) == 0 {
				built.versions[key] = []version{{deleted: true}}
			}
			versions := built.versions[key]
			built.add(versions[len(versions)-1].writer, writer.ID, WriteDependency, key)
			built.versions[key] = append(versions, version{writer: writer.ID, ts: writer.CommitTs, deleted: slices.Contains(writer.Deletes, key)})
		}
	}
	for _, txn := range committed {
		for _, read := range txn.Reads {
			if err := built.read(txn, read.Key, read.Saw, AntiDependency); err != nil {
				return nil, err
			}
		}
		for _, scan := range txn.Scans {
			for key := range built.versions {
				if key < scan.Start || key >= scan.End {
					continue
				}
				if err := built.read(txn, key, scan.Saw[key], PredicateAntiDependency); err != nil {
					return nil, err
				}
			}
			for key, saw := range scan.Saw {
				if _, written := built.versions[key]; !written && saw != txn.ID {
					return nil, fmt.Errorf("serialcheck: %s scanned %s written by %s, which did not commit", txn.ID, key, saw)
				}
			}
		}
	}
	return built.findCycle(committed), nil
}

func (graph *graph) findCycle(txns []Txn) []Edge {
	const (
		unvisited = iota
		onPath
		finished
	)
	state := map[string]int{}
	var path []Edge
	var visit func(id string) []Edge
	visit = func(id string) []Edge {
		state[id] = onPath
		for _, edge := range graph.edges[id] {
			switch state[edge.To] {
			case onPath:
				cycle := append(slices.Clone(path), edge)
				for index, step := range cycle {
					if step.From == edge.To {
						return cycle[index:]
					}
				}
			case unvisited:
				path = append(path, edge)
				if cycle := visit(edge.To); cycle != nil {
					return cycle
				}
				path = path[:len(path)-1]
			}
		}
		state[id] = finished
		return nil
	}
	for _, txn := range txns {
		if state[txn.ID] == unvisited {
			if cycle := visit(txn.ID); cycle != nil {
				return cycle
			}
		}
	}
	return nil
}
