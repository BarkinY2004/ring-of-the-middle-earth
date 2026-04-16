package game

import (
	"testing"

	"rotr/option-b/internal/config"
)

func newTestGame(t *testing.T) *Game {
	t.Helper()
	mf := &config.MapFile{
		Regions: []config.RegionDef{{ID: "a"}, {ID: "b"}, {ID: "c"}},
		Paths: []config.PathDef{
			{ID: "p1", From: "a", To: "b", Cost: 1},
			{ID: "p2", From: "b", To: "c", Cost: 1},
		},
		HiddenUntilTurn: 0,
		MaxTurns:        40,
	}
	uc := map[string]config.UnitDef{
		"ring-bearer": {ID: "ring-bearer", Class: "RingBearer", Side: "FREE_PEOPLES", Start: "a"},
		"n1":          {ID: "n1", Class: "Nazgul", Side: "SHADOW", Start: "b", DetectionRange: 1},
	}
	g, err := NewGame(mf, uc)
	if err != nil {
		t.Fatal(err)
	}
	g.SetPlayers("light", "dark")
	g.RingBearerRegion = "b"
	g.Units["n1"].Region = "a"
	g.Turn = 4
	return g
}

func TestDetectionOneHop(t *testing.T) {
	g := newTestGame(t)
	g.runDetection()
	if !g.Exposed {
		t.Fatal("expected exposed at 1 hop")
	}
}

func TestDetectionTwoHopsWithRange1(t *testing.T) {
	g := newTestGame(t)
	g.RingBearerRegion = "a"
	g.Units["n1"].Region = "c"
	g.Exposed = false
	g.runDetection()
	if g.Exposed {
		t.Fatal("range 1 should not reach 2 hops")
	}
}

func TestDetectionRange2(t *testing.T) {
	g := newTestGame(t)
	g.UnitCfg["n1"] = config.UnitDef{ID: "n1", Class: "Nazgul", Side: "SHADOW", Start: "b", DetectionRange: 2}
	g.Units["n1"].Region = "c"
	g.RingBearerRegion = "a"
	g.Exposed = false
	g.runDetection()
	if !g.Exposed {
		t.Fatal("range 2 should reach across 2 hops")
	}
}

func TestSauronAmplifies(t *testing.T) {
	mf := &config.MapFile{
		Regions: []config.RegionDef{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "mordor"}},
		Paths: []config.PathDef{
			{ID: "p1", From: "a", To: "b", Cost: 1},
			{ID: "p2", From: "b", To: "c", Cost: 1},
			{ID: "pm", From: "c", To: "mordor", Cost: 1},
		},
		HiddenUntilTurn: 0,
		MaxTurns:        40,
	}
	uc := map[string]config.UnitDef{
		"ring-bearer": {ID: "ring-bearer", Class: "RingBearer", Side: "FREE_PEOPLES", Start: "a"},
		"n1":          {ID: "n1", Class: "Nazgul", Side: "SHADOW", Start: "b", DetectionRange: 1},
		"sauron":      {ID: "sauron", Class: "Maia", Side: "SHADOW", Start: "mordor", Maia: true},
	}
	g, err := NewGame(mf, uc)
	if err != nil {
		t.Fatal(err)
	}
	g.SetPlayers("light", "dark")
	g.RingBearerRegion = "a"
	g.Units["n1"].Region = "c"
	g.Units["sauron"].Region = "mordor"
	g.Turn = 4
	g.runDetection()
	if !g.Exposed {
		t.Fatal("Sauron should amplify nazgul range to 2")
	}
}
