package game

import "encoding/json"

// HydrateSessionJSON applies a compacted game.session value (leader recovery).
func (g *Game) HydrateSessionJSON(b []byte) error {
	var m struct {
		Turn            int    `json:"turn"`
		LightPlayerID   string `json:"lightPlayerId"`
		DarkPlayerID    string `json:"darkPlayerId"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if m.Turn > 0 {
		g.Turn = m.Turn
	}
	g.LightPlayer = m.LightPlayerID
	g.DarkPlayer = m.DarkPlayerID
	return nil
}

// HydrateUnitJSON merges one game.events.unit record into engine state.
func (g *Game) HydrateUnitJSON(unitID string, b []byte) error {
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	u, ok := g.Units[unitID]
	if !ok {
		return nil
	}
	if v, ok := m["strength"].(float64); ok {
		u.Strength = int(v)
	}
	if v, ok := m["status"].(string); ok && v != "" {
		u.Status = v
	}
	if v, ok := m["cooldown"].(float64); ok {
		u.Cooldown = int(v)
	}
	if v, ok := m["respawnTurns"].(float64); ok {
		u.RespawnTurns = int(v)
	}
	if v, ok := m["routeIdx"].(float64); ok {
		u.RouteIdx = int(v)
	}
	if arr, ok := m["route"].([]any); ok {
		route := make([]string, 0, len(arr))
		for _, x := range arr {
			if s, ok := x.(string); ok {
				route = append(route, s)
			}
		}
		u.Route = route
	}
	c, _ := g.cfg(unitID)
	if c.Class == "RingBearer" {
		u.Region = ""
	} else if reg, ok := m["region"].(string); ok {
		u.Region = reg
	}
	return nil
}

// HydratePathJSON merges game.events.path.
func (g *Game) HydratePathJSON(pathID string, b []byte) error {
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	p, ok := g.Paths[pathID]
	if !ok {
		return nil
	}
	if v, ok := m["status"].(string); ok && v != "" {
		p.Status = v
	}
	if v, ok := m["surveillanceLevel"].(float64); ok {
		p.Surveillance = int(v)
	}
	if v, ok := m["tempOpenTurns"].(float64); ok {
		p.TempOpenTurns = int(v)
	}
	if v, ok := m["blockedByUnit"].(string); ok {
		p.BlockedByUnit = v
	}
	return nil
}

// HydrateRegionJSON merges game.events.region.
func (g *Game) HydrateRegionJSON(regionID string, b []byte) error {
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	r, ok := g.Regions[regionID]
	if !ok {
		return nil
	}
	if v, ok := m["controlledBy"].(string); ok && v != "" {
		r.ControlledBy = v
	}
	if v, ok := m["threatLevel"].(float64); ok {
		r.ThreatLevel = int(v)
	}
	if v, ok := m["fortified"].(bool); ok {
		r.Fortified = v
	}
	if v, ok := m["fortifyTurns"].(float64); ok {
		r.FortifyTurns = int(v)
	}
	return nil
}

// HydrateRingPositionJSON sets hidden Ring Bearer region from game.ring.position.
func (g *Game) HydrateRingPositionJSON(b []byte) error {
	var m struct {
		TrueRegion string `json:"trueRegion"`
	}
	if err := json.Unmarshal(b, &m); err != nil {
		return err
	}
	if m.TrueRegion == "" {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.RingBearerRegion = m.TrueRegion
	return nil
}
