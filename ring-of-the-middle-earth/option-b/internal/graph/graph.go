package graph

import (
	"container/heap"
	"math"

	"rotr/option-b/internal/config"
)

type Graph struct {
	adj     map[string][]edge
	paths map[string]config.PathDef
}

type edge struct {
	to     string
	pathID string
	cost   int
}

func New(m *config.MapFile) *Graph {
	g := &Graph{
		adj:     make(map[string][]edge),
		paths:   make(map[string]config.PathDef, len(m.Paths)),
	}
	for _, p := range m.Paths {
		g.paths[p.ID] = p
		e := edge{to: p.To, pathID: p.ID, cost: p.Cost}
		rev := edge{to: p.From, pathID: p.ID, cost: p.Cost}
		g.adj[p.From] = append(g.adj[p.From], e)
		g.adj[p.To] = append(g.adj[p.To], rev)
	}
	return g
}

// HopDistance is the minimum number of path edges between regions.
func (g *Graph) HopDistance(from, to string) int {
	if from == to {
		return 0
	}
	type qn struct{ id string; d int }
	q := []qn{{from, 0}}
	seen := map[string]bool{from: true}
	for len(q) > 0 {
		cur := q[0]
		q = q[1:]
		for _, e := range g.adj[cur.id] {
			if seen[e.to] {
				continue
			}
			seen[e.to] = true
			nd := cur.d + 1
			if e.to == to {
				return nd
			}
			q = append(q, qn{e.to, nd})
		}
	}
	return math.MaxInt32
}

// WeightedTurns returns minimum sum of path costs (turns) between regions.
func (g *Graph) WeightedTurns(from, to string) int {
	if from == to {
		return 0
	}
	dist := map[string]int{from: 0}
	pq := &minHeap{{from, 0}}
	heap.Init(pq)
	for pq.Len() > 0 {
		cur := heap.Pop(pq).(heapNode)
		if cur.id == to {
			return cur.dist
		}
		if d, ok := dist[cur.id]; ok && cur.dist > d {
			continue
		}
		for _, e := range g.adj[cur.id] {
			nd := cur.dist + e.cost
			if prev, ok := dist[e.to]; !ok || nd < prev {
				dist[e.to] = nd
				heap.Push(pq, heapNode{e.to, nd})
			}
		}
	}
	return math.MaxInt32
}

// RegionsWithinHops returns all region IDs within maxHops (inclusive) of start.
func (g *Graph) RegionsWithinHops(start string, maxHops int) map[string]struct{} {
	out := map[string]struct{}{start: {}}
	frontier := []string{start}
	for hop := 0; hop < maxHops; hop++ {
		var next []string
		for _, r := range frontier {
			for _, e := range g.adj[r] {
				if _, ok := out[e.to]; ok {
					continue
				}
				out[e.to] = struct{}{}
				next = append(next, e.to)
			}
		}
		frontier = next
	}
	return out
}

// RouteRegions returns ordered list of regions visited when following pathIds from startRegion.
// SumPathCosts returns total traversal cost (turns) for the given path IDs in order.
func (g *Graph) SumPathCosts(pathIDs []string) int {
	sum := 0
	for _, pid := range pathIDs {
		p, ok := g.paths[pid]
		if !ok {
			return 0
		}
		sum += p.Cost
	}
	return sum
}

func (g *Graph) RouteRegions(startRegion string, pathIDs []string) ([]string, error) {
	cur := startRegion
	regions := []string{startRegion}
	for _, pid := range pathIDs {
		p, ok := g.paths[pid]
		if !ok {
			return nil, errInvalid("unknown path " + pid)
		}
		var nxt string
		switch {
		case p.From == cur:
			nxt = p.To
		case p.To == cur:
			nxt = p.From
		default:
			return nil, errInvalid("path not adjacent")
		}
		regions = append(regions, nxt)
		cur = nxt
	}
	return regions, nil
}

type routeErr struct{ msg string }

func (e routeErr) Error() string { return e.msg }
func errInvalid(msg string) error { return routeErr{msg} }

type heapNode struct {
	id   string
	dist int
}

type minHeap []heapNode

func (h minHeap) Len() int            { return len(h) }
func (h minHeap) Less(i, j int) bool  { return h[i].dist < h[j].dist }
func (h minHeap) Swap(i, j int)       { h[i], h[j] = h[j], h[i] }

func (h *minHeap) Push(x any) { *h = append(*h, x.(heapNode)) }
func (h *minHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[0 : n-1]
	return x
}

// NazgulProximityCount counts Nazgul whose region is within maxHops graph hops of any region in routeRegions.
func NazgulProximityCount(g *Graph, routeRegions []string, nazgulRegions []string, maxHops int) int {
	near := map[string]struct{}{}
	for _, r := range routeRegions {
		for reg := range g.RegionsWithinHops(r, maxHops) {
			near[reg] = struct{}{}
		}
	}
	cnt := 0
	for _, nr := range nazgulRegions {
		if _, ok := near[nr]; ok {
			cnt++
		}
	}
	return cnt
}
