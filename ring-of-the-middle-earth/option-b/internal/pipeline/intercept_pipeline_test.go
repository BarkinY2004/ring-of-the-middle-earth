package pipeline

import (
	"context"
	"testing"

	"rotr/option-b/internal/config"
	"rotr/option-b/internal/graph"
)

func TestRunInterceptPipelineAggregatesMaxPerUnit(t *testing.T) {
	m := &config.MapFile{
		Regions: []config.RegionDef{{ID: "a"}, {ID: "b"}},
		Paths: []config.PathDef{
			{ID: "p1", From: "a", To: "b", Cost: 1},
		},
	}
	g := graph.New(m)
	jobs := []InterceptFlatJob{
		{UnitID: "n1", FromRegion: "a", PathIDs: []string{"p1"}, TargetRegion: "b"},
		{UnitID: "n1", FromRegion: "a", PathIDs: []string{"p1"}, TargetRegion: "b"},
	}
	out, err := RunInterceptPipeline(context.Background(), g, jobs)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || out[0].UnitID != "n1" {
		t.Fatalf("%#v", out)
	}
}
