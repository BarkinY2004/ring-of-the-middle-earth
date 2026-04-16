package pipeline

import (
	"testing"

	"rotr/option-b/internal/config"
	"rotr/option-b/internal/graph"
)

func TestRouteRiskKnownValues(t *testing.T) {
	m := &config.MapFile{
		Regions: []config.RegionDef{
			{ID: "a", StartThreat: 2},
			{ID: "b", StartThreat: 3},
		},
		Paths: []config.PathDef{
			{ID: "p1", From: "a", To: "b", Cost: 1},
		},
	}
	g := graph.New(m)
	in := PathRiskInput{
		G: g,
		Regions: map[string]config.RegionDef{
			"a": {ID: "a", StartThreat: 2},
			"b": {ID: "b", StartThreat: 3},
		},
		Paths: map[string]PathRiskPath{
			"p1": {Status: "OPEN", SurveillanceLevel: 1},
		},
		RoutePathIDs: []string{"p1"},
		StartRegion:  "a",
		NazgulUnits:  nil,
	}
	score, err := RouteRiskScore(in)
	if err != nil {
		t.Fatal(err)
	}
	// threat on destination b only: 3 + surv*3 (1*3)=6 => 9
	want := 3 + 1*3
	if score != want {
		t.Fatalf("want %d got %d", want, score)
	}
}

func TestNazgulProximityAdds(t *testing.T) {
	m := &config.MapFile{
		Regions: []config.RegionDef{{ID: "a"}, {ID: "b"}, {ID: "c"}},
		Paths: []config.PathDef{
			{ID: "p1", From: "a", To: "b", Cost: 1},
			{ID: "p2", From: "b", To: "c", Cost: 1},
		},
	}
	g := graph.New(m)
	in := PathRiskInput{
		G: g,
		Regions: map[string]config.RegionDef{
			"a": {}, "b": {}, "c": {},
		},
		Paths: map[string]PathRiskPath{
			"p1": {Status: "OPEN", SurveillanceLevel: 0},
			"p2": {Status: "OPEN", SurveillanceLevel: 0},
		},
		RoutePathIDs: []string{"p1", "p2"},
		StartRegion:  "a",
		NazgulUnits: []struct{ Region string }{
			{Region: "c"},
		},
	}
	score, err := RouteRiskScore(in)
	if err != nil {
		t.Fatal(err)
	}
	if score < 2 {
		t.Fatalf("expected proximity bump, got %d", score)
	}
}
