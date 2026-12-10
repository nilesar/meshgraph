package traversal

import (
	"context"
	"errors"
	"slices"
	"strings"

	"meshgraph/internal/graph/model"
)

// ErrCycleDetected is returned by TopoSort when the induced subgraph contains a cycle.
var ErrCycleDetected = errors.New("cycle detected in graph")

// GraphReader is the minimal read contract required by traversal algorithms.
// Day 1's storage.Store (and *storage.MemoryStore) satisfies this implicitly.
type GraphReader interface {
	GetVertex(ctx context.Context, id string) (model.Vertex, error)
	GetNeighbors(ctx context.Context, vertexID string, dir model.Direction, relation string) ([]model.Edge, error)
}

// Options configures bounded BFS traversal behavior.
type Options struct {
	Direction      model.Direction
	MaxDepth       int    // <= 0 means unlimited depth
	MaxResults     int    // <= 0 means unlimited vertices
	RelationFilter string // empty means traverse all edge relations
}

// Step represents a single discovered vertex during traversal.
type Step struct {
	VertexID  string
	Depth     int
	ViaEdgeID string
}

// BFS performs a bounded breadth-first traversal starting from startID.
func BFS(ctx context.Context, g GraphReader, startID string, opts Options) ([]Step, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := g.GetVertex(ctx, startID); err != nil {
		return nil, err
	}

	visited := make(map[string]struct{}, 64)
	visited[startID] = struct{}{}

	queue := make([]Step, 0, 64)
	queue = append(queue, Step{VertexID: startID, Depth: 0})

	var results []Step

	for head := 0; head < len(queue); head++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		curr := queue[head]
		results = append(results, curr)

		if opts.MaxResults > 0 && len(results) >= opts.MaxResults {
			break
		}
		if opts.MaxDepth > 0 && curr.Depth >= opts.MaxDepth {
			continue
		}

		edges, err := g.GetNeighbors(ctx, curr.VertexID, opts.Direction, opts.RelationFilter)
		if err != nil {
			return nil, err
		}

		for _, e := range edges {
			nextID := neighborID(curr.VertexID, e, opts.Direction)
			if _, seen := visited[nextID]; seen {
				continue
			}
			visited[nextID] = struct{}{}
			queue = append(queue, Step{
				VertexID:  nextID,
				Depth:     curr.Depth + 1,
				ViaEdgeID: e.ID,
			})
		}
	}

	return results, nil
}

// BlastRadius traverses incoming DEPENDS_ON edges from failedVertexID to find all
// directly and transitively impacted services.
// Depth 0 is failedVertexID; Depth 1 are direct dependents; Depth >= 2 are transitive.
func BlastRadius(ctx context.Context, g GraphReader, failedVertexID string, maxDepth int) ([]Step, error) {
	return BFS(ctx, g, failedVertexID, Options{
		Direction:      model.DirectionIn,
		MaxDepth:       maxDepth,
		RelationFilter: "DEPENDS_ON",
	})
}

// HasCycle checks the induced subgraph of vertexIDs for directed cycles using 3-color DFS.
// When a cycle exists, it returns the closed vertex path (e.g. ["B", "D", "B"]) and true.
func HasCycle(ctx context.Context, g GraphReader, vertexIDs []string, dir model.Direction, relation string) ([]string, bool, error) {
	ids, vertexSet := normalizeVertexSet(vertexIDs)

	const (
		unvisited uint8 = 0
		visiting  uint8 = 1
		visited   uint8 = 2
	)

	color := make(map[string]uint8, len(ids))
	stackPos := make(map[string]int, len(ids))
	stack := make([]string, 0, len(ids))

	var dfs func(u string) ([]string, bool, error)
	dfs = func(u string) ([]string, bool, error) {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}

		color[u] = visiting
		stackPos[u] = len(stack)
		stack = append(stack, u)

		edges, err := g.GetNeighbors(ctx, u, dir, relation)
		if err != nil {
			return nil, false, err
		}

		for _, e := range edges {
			v := neighborID(u, e, dir)
			if _, inSubgraph := vertexSet[v]; !inSubgraph {
				continue
			}

			switch color[v] {
			case visiting:
				cycle := append(slices.Clone(stack[stackPos[v]:]), v)
				return cycle, true, nil
			case unvisited:
				if cycle, found, err := dfs(v); err != nil || found {
					return cycle, found, err
				}
			}
		}

		stack = stack[:len(stack)-1]
		delete(stackPos, u)
		color[u] = visited
		return nil, false, nil
	}

	for _, id := range ids {
		if color[id] != unvisited {
			continue
		}
		if cycle, found, err := dfs(id); err != nil || found {
			return cycle, found, err
		}
	}

	return nil, false, nil
}

// TopoSort computes a topological ordering of vertexIDs using Kahn's algorithm.
// With DirectionOut, edge u -> v places u before v (workflow execution order).
// With DirectionIn, edge u -> v (u depends on v) places v before u (startup/recovery order).
func TopoSort(ctx context.Context, g GraphReader, vertexIDs []string, dir model.Direction, relation string) ([]string, error) {
	ids, vertexSet := normalizeVertexSet(vertexIDs)
	if len(ids) == 0 {
		return nil, nil
	}

	adj := make(map[string][]string, len(ids))
	inDegree := make(map[string]int, len(ids))
	for _, id := range ids {
		inDegree[id] = 0
	}

	for _, u := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		edges, err := g.GetNeighbors(ctx, u, dir, relation)
		if err != nil {
			return nil, err
		}
		for _, e := range edges {
			v := neighborID(u, e, dir)
			if _, inSubgraph := vertexSet[v]; !inSubgraph {
				continue
			}
			adj[u] = append(adj[u], v)
			inDegree[v]++
		}
	}

	ready := make([]string, 0, len(ids))
	for _, id := range ids {
		if inDegree[id] == 0 {
			ready = append(ready, id)
		}
	}
	slices.Sort(ready)

	order := make([]string, 0, len(ids))
	for len(ready) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		curr := ready[0]
		ready = ready[1:]
		order = append(order, curr)

		added := false
		for _, next := range adj[curr] {
			inDegree[next]--
			if inDegree[next] == 0 {
				ready = append(ready, next)
				added = true
			}
		}
		if added {
			slices.Sort(ready)
		}
	}

	if len(order) != len(ids) {
		return nil, ErrCycleDetected
	}
	return order, nil
}

func neighborID(currentID string, e model.Edge, dir model.Direction) string {
	switch dir {
	case model.DirectionOut:
		return e.TargetID
	case model.DirectionIn:
		return e.SourceID
	default:
		if e.SourceID == currentID {
			return e.TargetID
		}
		return e.SourceID
	}
}

func normalizeVertexSet(vertexIDs []string) ([]string, map[string]struct{}) {
	set := make(map[string]struct{}, len(vertexIDs))
	unique := make([]string, 0, len(vertexIDs))
	for _, id := range vertexIDs {
		if _, exists := set[id]; !exists {
			set[id] = struct{}{}
			unique = append(unique, id)
		}
	}
	slices.SortFunc(unique, strings.Compare)
	return unique, set
}
