package combat

import "strings"

type Unit struct {
	ID                string
	Side              string
	BaseStrength      int
	Leadership        bool
	LeadershipBonus   int
	Indestructible    bool
	IgnoresFortress   bool
	Respawns          bool
	RespawnTurns      int
}

type Region struct {
	Terrain     string
	Fortified   bool
	Controller  string
}

type Outcome struct {
	AttackerWon          bool
	AttackerStrengthLoss map[string]int
	DefenderStrengthLoss map[string]int
	NewController        string
}

func terrainBonus(terrain string) int {
	switch strings.ToUpper(terrain) {
	case "FORTRESS":
		return 2
	case "MOUNTAINS":
		return 1
	default:
		return 0
	}
}

func effectiveStrength(u Unit, sideUnits []Unit) int {
	if u.Leadership {
		return u.BaseStrength
	}
	bonus := 0
	for _, l := range sideUnits {
		if l.Leadership && l.Side == u.Side && l.ID != u.ID {
			bonus += l.LeadershipBonus
		}
	}
	return u.BaseStrength + bonus
}

// Resolve runs the spec combat formula for one region battle.
func Resolve(attackers []Unit, defenders []Unit, region Region) Outcome {
	atkPower := 0
	for _, u := range attackers {
		atkPower += effectiveStrength(u, attackers)
	}

	defTerrain := terrainBonus(region.Terrain)
	fortBonus := 0
	if region.Fortified {
		fortBonus = 2
	}

	ignores := false
	for _, u := range attackers {
		if u.IgnoresFortress {
			ignores = true
			break
		}
	}

	defPower := 0
	for _, u := range defenders {
		defPower += effectiveStrength(u, defenders)
	}
	if !ignores {
		defPower += defTerrain
	}
	defPower += fortBonus

	out := Outcome{
		AttackerStrengthLoss: map[string]int{},
		DefenderStrengthLoss: map[string]int{},
	}

	if atkPower > defPower {
		damage := atkPower - defPower
		out.AttackerWon = true
		out.NewController = attackers[0].Side
		applyDefenderDamage(defenders, damage, out.DefenderStrengthLoss)
		return out
	}

	for _, u := range attackers {
		out.AttackerStrengthLoss[u.ID] = 1
	}
	return out
}

func applyDefenderDamage(defenders []Unit, damage int, losses map[string]int) {
	if len(defenders) == 0 {
		return
	}
	remaining := damage
	for _, u := range defenders {
		if remaining <= 0 {
			break
		}
		// Simple model: distribute damage in order; spec focuses on attacker loss on tie / defender on win.
		// For attacker win, damage applies to defenders pooled — use same as reducing strongest first.
		take := remaining
		if u.BaseStrength < take {
			take = u.BaseStrength
		}
		losses[u.ID] = take
		remaining -= take
	}
}

// ApplyFatalResult applies indestructible / respawn semantics for a defender reduced to 0 or below.
func ApplyFatalResult(u Unit, newStrength int) (strength int, status string) {
	if u.Indestructible {
		if newStrength <= 0 {
			return 1, "ACTIVE"
		}
		return newStrength, "ACTIVE"
	}
	if newStrength <= 0 {
		if u.Respawns {
			return 0, "RESPAWNING"
		}
		return 0, "DESTROYED"
	}
	return newStrength, "ACTIVE"
}
