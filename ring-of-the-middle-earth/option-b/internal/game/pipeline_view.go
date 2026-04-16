package game

import "rotr/option-b/internal/pipeline"

func (g *Game) CopyPathRiskView() map[string]pipeline.PathRiskPath {
	g.mu.RLock()
	defer g.mu.RUnlock()
	out := make(map[string]pipeline.PathRiskPath, len(g.Paths))
	for id, p := range g.Paths {
		out[id] = pipeline.PathRiskPath{Status: p.Status, SurveillanceLevel: p.Surveillance}
	}
	return out
}

func (g *Game) NazgulPositions() []struct{ Region string } {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var naz []struct{ Region string }
	for id, u := range g.Units {
		c, ok := g.UnitCfg[id]
		if !ok || c.Class != "Nazgul" || u.Status != StatusActive {
			continue
		}
		naz = append(naz, struct{ Region string }{Region: u.Region})
	}
	return naz
}

// NazgulInterceptRows is used by Dark Side intercept API (locked snapshot).
func (g *Game) NazgulInterceptRows() []struct{ UnitID, Region string } {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var out []struct{ UnitID, Region string }
	for id, u := range g.Units {
		c, ok := g.UnitCfg[id]
		if !ok || c.Class != "Nazgul" || u.Status != StatusActive {
			continue
		}
		out = append(out, struct{ UnitID, Region string }{UnitID: id, Region: u.Region})
	}
	return out
}
