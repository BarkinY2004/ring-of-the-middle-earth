package pipeline

import (
	"context"
	"sync"
	"time"

	"rotr/option-b/internal/config"
	"rotr/option-b/internal/graph"
)

type PathRiskInput struct {
	G            *graph.Graph
	Regions      map[string]config.RegionDef
	Paths        map[string]PathRiskPath
	RoutePathIDs []string
	StartRegion  string
	NazgulUnits  []struct{ Region string }
}

type PathRiskPath struct {
	Status            string
	SurveillanceLevel int
}

// RouteRiskScore implements Topology 2 / engine analysis formula (spec §12, §32).
func RouteRiskScore(in PathRiskInput) (int, error) {
	regionsVisited, err := in.G.RouteRegions(in.StartRegion, in.RoutePathIDs)
	if err != nil {
		return 0, err
	}
	sumThreat := 0
	sumSurv := 0
	threatened := 0
	blocked := 0
	seenDest := map[string]struct{}{}
	for i := 1; i < len(regionsVisited); i++ {
		dest := regionsVisited[i]
		if _, ok := seenDest[dest]; ok {
			continue
		}
		seenDest[dest] = struct{}{}
		if r, ok := in.Regions[dest]; ok {
			sumThreat += r.StartThreat
		}
	}
	for _, pid := range in.RoutePathIDs {
		p := in.Paths[pid]
		sumSurv += p.SurveillanceLevel
		switch p.Status {
		case "THREATENED":
			threatened++
		case "BLOCKED":
			blocked++
		}
	}
	nazRegs := make([]string, 0, len(in.NazgulUnits))
	for _, n := range in.NazgulUnits {
		nazRegs = append(nazRegs, n.Region)
	}
	npc := graph.NazgulProximityCount(in.G, regionsVisited, nazRegs, 2)
	return sumThreat + sumSurv*3 + threatened*2 + blocked*5 + npc*2, nil
}

type RankedRoute struct {
	PathIDs []string
	Score   int
}

type RankedRouteList struct {
	Routes       []RankedRoute `json:"routes"`
	Recommended  int           `json:"recommended"`
	Warnings     []string      `json:"warnings"`
	Partial      bool          `json:"partial"`
}

// RunRoutePipeline runs worker pool pattern (spec §32) with cancellation and timeout.
func RunRoutePipeline(ctx context.Context, candidates [][]string, worker func(ctx context.Context, route []string) (RankedRoute, error)) (RankedRouteList, error) {
	type res struct {
		idx int
		rr  RankedRoute
		err error
	}
	const buf = 20
	jobs := make(chan int, buf)
	results := make(chan res, buf)
	var wg sync.WaitGroup
	workerCount := 4
	if len(candidates) < workerCount {
		workerCount = len(candidates)
		if workerCount == 0 {
			workerCount = 1
		}
	}
	for w := 0; w < workerCount; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				select {
				case <-ctx.Done():
					return
				default:
				}
				rr, err := worker(ctx, candidates[idx])
				select {
				case results <- res{idx: idx, rr: rr, err: err}:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	go func() {
		for i := range candidates {
			select {
			case jobs <- i:
			case <-ctx.Done():
				close(jobs)
				return
			}
		}
		close(jobs)
	}()
	go func() {
		wg.Wait()
		close(results)
	}()
	out := make([]RankedRoute, len(candidates))
	received := 0
	deadline := time.After(2 * time.Second)
loop:
	for received < len(candidates) {
		select {
		case <-ctx.Done():
			return RankedRouteList{Routes: out, Partial: true}, ctx.Err()
		case <-deadline:
			return RankedRouteList{Routes: out, Partial: true, Warnings: []string{"timeout"}}, nil
		case r, ok := <-results:
			if !ok {
				break loop
			}
			if r.err == nil {
				out[r.idx] = r.rr
			}
			received++
		}
	}
	best := 0
	for i := 1; i < len(out); i++ {
		if out[i].Score < out[best].Score && len(out[i].PathIDs) > 0 {
			best = i
		}
	}
	return RankedRouteList{Routes: out, Recommended: best}, nil
}

type InterceptPlan struct {
	ByUnit []InterceptEntry `json:"byUnit"`
}

type InterceptEntry struct {
	UnitID        string  `json:"unitId"`
	TargetRegion  string  `json:"targetRegion"`
	Score         float64 `json:"score"`
}

// InterceptScore implements spec §33.
func InterceptScore(rbTurnsToReach, turnsToIntercept, routeLen int) float64 {
	if routeLen <= 0 {
		return 0
	}
	window := rbTurnsToReach - turnsToIntercept
	if window < 0 {
		return 0
	}
	return 1.0 - (float64(turnsToIntercept) / float64(routeLen))
}

// InterceptFlatJob is one (Nazgul, route-candidate) pair for §33 worker pool.
type InterceptFlatJob struct {
	UnitID         string
	FromRegion     string
	PathIDs        []string
	TargetRegion   string
}

// RunInterceptPipeline runs §33 pattern: buffer cap 30, 4 workers, 2s deadline (same as route pipeline timeout).
func RunInterceptPipeline(ctx context.Context, gr *graph.Graph, jobs []InterceptFlatJob) ([]InterceptEntry, error) {
	n := len(jobs)
	if n == 0 {
		return nil, nil
	}
	type res struct {
		idx   int
		score float64
	}
	const buf = 30
	jobsCh := make(chan int, buf)
	results := make(chan res, buf)
	workerCount := 4
	if n < workerCount {
		workerCount = n
		if workerCount < 1 {
			workerCount = 1
		}
	}
	var wg sync.WaitGroup
	for w := 0; w < workerCount; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobsCh {
				select {
				case <-ctx.Done():
					return
				default:
				}
				j := jobs[idx]
				rb := gr.SumPathCosts(j.PathIDs)
				nTurns := gr.WeightedTurns(j.FromRegion, j.TargetRegion)
				routeLen := rb
				if routeLen <= 0 {
					routeLen = 1
				}
				sc := InterceptScore(rb, nTurns, routeLen)
				select {
				case results <- res{idx: idx, score: sc}:
				case <-ctx.Done():
					return
				}
			}
		}()
	}
	go func() {
		for i := 0; i < n; i++ {
			select {
			case jobsCh <- i:
			case <-ctx.Done():
				close(jobsCh)
				return
			}
		}
		close(jobsCh)
	}()
	go func() {
		wg.Wait()
		close(results)
	}()
	scoreAtIdx := make(map[int]float64, n)
	received := 0
	deadline := time.After(2 * time.Second)
loop:
	for received < n {
		select {
		case <-ctx.Done():
			return mergeInterceptEntries(jobs, scoreAtIdx), ctx.Err()
		case <-deadline:
			break loop
		case r, ok := <-results:
			if !ok {
				break loop
			}
			scoreAtIdx[r.idx] = r.score
			received++
		}
	}
	return mergeInterceptEntries(jobs, scoreAtIdx), nil
}

func mergeInterceptEntries(jobs []InterceptFlatJob, scoreAtIdx map[int]float64) []InterceptEntry {
	best := map[string]float64{}
	for i, j := range jobs {
		sc, ok := scoreAtIdx[i]
		if !ok {
			continue
		}
		if sc > best[j.UnitID] {
			best[j.UnitID] = sc
		}
	}
	var order []string
	for _, j := range jobs {
		dup := false
		for _, u := range order {
			if u == j.UnitID {
				dup = true
				break
			}
		}
		if !dup {
			order = append(order, j.UnitID)
		}
	}
	tgt := ""
	if len(jobs) > 0 {
		tgt = jobs[0].TargetRegion
	}
	out := make([]InterceptEntry, 0, len(order))
	for _, uid := range order {
		out = append(out, InterceptEntry{UnitID: uid, TargetRegion: tgt, Score: best[uid]})
	}
	return out
}
