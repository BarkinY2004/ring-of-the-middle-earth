package combat

import "testing"

func TestTiePlains(t *testing.T) {
	a := []Unit{{ID: "a1", Side: "SHADOW", BaseStrength: 5}}
	d := []Unit{{ID: "d1", Side: "FREE_PEOPLES", BaseStrength: 5}}
	r := Region{Terrain: "PLAINS", Fortified: false, Controller: "FREE_PEOPLES"}
	o := Resolve(a, d, r)
	if o.AttackerWon {
		t.Fatalf("expected defender to hold (tie)")
	}
	if o.AttackerStrengthLoss["a1"] != 1 {
		t.Fatalf("expected attacker to lose 1 strength, got %#v", o.AttackerStrengthLoss)
	}
}

func TestFortressDefenderWins(t *testing.T) {
	a := []Unit{{ID: "a1", Side: "SHADOW", BaseStrength: 5}}
	d := []Unit{{ID: "d1", Side: "FREE_PEOPLES", BaseStrength: 5}}
	r := Region{Terrain: "FORTRESS", Fortified: false, Controller: "FREE_PEOPLES"}
	o := Resolve(a, d, r)
	if o.AttackerWon {
		t.Fatalf("expected defender to win 5 vs 7")
	}
}

func TestUrukIgnoresFortressTerrain(t *testing.T) {
	a := []Unit{{ID: "u", Side: "SHADOW", BaseStrength: 5, IgnoresFortress: true}}
	d := []Unit{{ID: "d1", Side: "FREE_PEOPLES", BaseStrength: 5}}
	r := Region{Terrain: "FORTRESS", Fortified: false, Controller: "FREE_PEOPLES"}
	o := Resolve(a, d, r)
	if o.AttackerWon {
		t.Fatalf("expected tie 5 vs 5")
	}
}

func TestUrukVsFortified(t *testing.T) {
	a := []Unit{{ID: "u", Side: "SHADOW", BaseStrength: 5, IgnoresFortress: true}}
	d := []Unit{{ID: "d1", Side: "FREE_PEOPLES", BaseStrength: 5}}
	r := Region{Terrain: "FORTRESS", Fortified: true, Controller: "FREE_PEOPLES"}
	o := Resolve(a, d, r)
	if o.AttackerWon {
		t.Fatalf("expected defender to win")
	}
}

func TestLeadershipBonus(t *testing.T) {
	aragorn := Unit{ID: "aragorn", Side: "FREE_PEOPLES", BaseStrength: 5, Leadership: true, LeadershipBonus: 1}
	gimli := Unit{ID: "gimli", Side: "FREE_PEOPLES", BaseStrength: 3}
	def := Unit{ID: "u", Side: "SHADOW", BaseStrength: 5}
	r := Region{Terrain: "PLAINS", Fortified: false, Controller: "SHADOW"}
	o := Resolve([]Unit{aragorn, gimli}, []Unit{def}, r)
	if !o.AttackerWon {
		t.Fatalf("expected attackers to win with leadership stacking")
	}
}

func TestIndestructibleFloorsAtOne(t *testing.T) {
	u := Unit{ID: "wk", Side: "SHADOW", BaseStrength: 5, Indestructible: true}
	s, st := ApplyFatalResult(u, -10)
	if s != 1 || st != "ACTIVE" {
		t.Fatalf("expected indestructible floor 1 ACTIVE, got %d %s", s, st)
	}
}

func TestRespawningUnitAtZeroStrength(t *testing.T) {
	u := Unit{ID: "n2", Side: "SHADOW", BaseStrength: 3, Respawns: true, RespawnTurns: 3}
	s, st := ApplyFatalResult(u, 0)
	if st != "RESPAWNING" || s != 0 {
		t.Fatalf("want RESPAWNING/0 got %s/%d", st, s)
	}
}

func TestNonRespawningDestroyed(t *testing.T) {
	u := Unit{ID: "x", Side: "SHADOW", BaseStrength: 2, Respawns: false}
	_, st := ApplyFatalResult(u, 0)
	if st != "DESTROYED" {
		t.Fatalf("want DESTROYED got %s", st)
	}
}
