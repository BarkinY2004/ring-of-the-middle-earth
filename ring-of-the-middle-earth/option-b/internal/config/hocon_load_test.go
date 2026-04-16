package config

import (
	"path/filepath"
	"runtime"
	"testing"
)

func TestLoadUnitsJSONStillWorks(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Skip("no caller")
	}
	root := filepath.Join(filepath.Dir(file), "..", "..", "..", "config", "units.conf")
	u, err := LoadUnits(root)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := u["ring-bearer"]; !ok {
		t.Fatal("expected ring-bearer")
	}
}

func TestLoadUnitsHOCONInline(t *testing.T) {
	const h = `
units = [
  {
    id = ho-test
    name = "HOCON Test"
    class = FellowshipGuard
    side = FREE_PEOPLES
    start = bree
    strength = 2
    leadership = false
    leadershipBonus = 0
    indestructible = false
    detectionRange = 0
    respawns = false
    respawnTurns = 0
    maia = false
    maiaAbilityPaths = []
    ignoresFortress = false
    canFortify = false
    cooldown = 0
  }
]
`
	m, err := unitsFromHOCONString(h)
	if err != nil {
		t.Fatal(err)
	}
	u, ok := m["ho-test"]
	if !ok || u.Strength != 2 || u.Start != "bree" {
		t.Fatalf("%#v", u)
	}
}
