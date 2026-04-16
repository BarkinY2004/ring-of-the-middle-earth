package game

import (
	"encoding/json"
	"sort"
	"strings"

	"rotr/option-b/internal/combat"
	"rotr/option-b/internal/config"
)

// ProcessTurn runs §6 turn end pipeline. Orders must be de-duplicated by unit and match current turn.
func (g *Game) ProcessTurn(orders []OrderEnvelope) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ClearEvents()
	g.DestroyRingThisTurn = false
	g.Exposed = false

	byUnit := map[string]struct{}{}
	for _, o := range orders {
		if _, dup := byUnit[o.UnitID]; dup {
			return VErr("DUPLICATE_UNIT_ORDER")
		}
		byUnit[o.UnitID] = struct{}{}
	}

	var assign, redirect, block, search, reinf, deploy, fort, maia, attack []OrderEnvelope
	var destroy *OrderEnvelope
	for i := range orders {
		o := orders[i]
		switch strings.ToUpper(strings.ReplaceAll(o.OrderType, "-", "_")) {
		case "ASSIGN_ROUTE":
			assign = append(assign, o)
		case "REDIRECT_UNIT":
			redirect = append(redirect, o)
		case "BLOCK_PATH":
			block = append(block, o)
		case "SEARCH_PATH":
			search = append(search, o)
		case "REINFORCE_REGION":
			reinf = append(reinf, o)
		case "DEPLOY_NAZGUL":
			deploy = append(deploy, o)
		case "FORTIFY_REGION":
			fort = append(fort, o)
		case "MAIA_ABILITY":
			maia = append(maia, o)
		case "ATTACK_REGION":
			attack = append(attack, o)
		case "DESTROY_RING":
			cp := o
			destroy = &cp
		default:
			// ignore unknown
		}
	}

	skipAdvance := map[string]bool{}

	// Step 2
	for _, o := range assign {
		g.applyAssignRoute(o)
	}
	for _, o := range redirect {
		g.applyRedirect(o)
	}

	// Step 3
	for _, o := range block {
		if g.applyBlockPath(o) {
			pid := o.PathID
			for uid, u := range g.Units {
				if g.routeContainsFromIdx(u, pid) {
					skipAdvance[uid] = true
					g.appendEvent("RouteCompromised", map[string]any{"unitId": uid, "pathId": pid})
				}
			}
		}
	}
	for _, o := range search {
		g.applySearchPath(o)
	}
	g.revertPathsIfBlockerLeft()

	// Step 4
	for _, o := range reinf {
		g.applyReinforce(o)
	}
	for _, o := range deploy {
		g.applyDeployNazgul(o)
	}

	// Step 5
	for _, o := range fort {
		g.applyFortify(o)
	}

	// Step 6
	for _, o := range maia {
		g.applyMaiaAbility(o)
	}

	// Step 7
	for _, u := range g.sortedUnits() {
		if skipAdvance[u.ID] {
			continue
		}
		g.autoAdvanceUnit(u)
	}

	// Step 8
	for _, o := range attack {
		g.applyAttack(o)
	}
	g.checkIsengardFall()

	// Step 9
	for _, p := range g.Paths {
		if p.Status == PathTempOpen && p.TempOpenTurns > 0 {
			p.TempOpenTurns--
			if p.TempOpenTurns == 0 {
				if p.BlockedByUnit != "" && g.blockerAtEndpoint(p) {
					p.Status = PathBlocked
				} else {
					p.Status = PathOpen
					p.BlockedByUnit = ""
				}
			}
		}
	}

	// Step 10
	for _, r := range g.Regions {
		if r.FortifyTurns > 0 {
			r.FortifyTurns--
			if r.FortifyTurns == 0 {
				r.Fortified = false
				g.appendEvent("FortificationExpired", map[string]any{"regionId": r.ID})
			}
		}
	}

	// Step 11
	for id, u := range g.Units {
		c, ok := g.cfg(id)
		if !ok {
			continue
		}
		if u.Cooldown > 0 {
			u.Cooldown--
		}
		if u.Status == StatusRespawning && u.RespawnTurns > 0 {
			u.RespawnTurns--
			if u.RespawnTurns == 0 {
				u.Status = StatusActive
				u.Strength = c.Strength
				u.Region = c.Start
				if c.Class == "RingBearer" {
					g.setRingBearerRegion(c.Start)
					u.Region = ""
				}
				g.appendEvent("UnitRespawned", map[string]any{"unitId": id})
			}
		}
	}

	// Step 12 detection
	if g.Turn > g.HiddenTurn {
		g.runDetection()
	}

	// Destroy ring
	if destroy != nil {
		g.tryDestroyRing(*destroy)
	}

	// Step 13 win
	g.evaluateWin(destroy)
	g.Exposed = false
	if !g.GameOver {
		g.Turn++
	}
	return nil
}

func (g *Game) sortedUnits() []*UnitState {
	var ids []string
	for id := range g.Units {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var out []*UnitState
	for _, id := range ids {
		out = append(out, g.Units[id])
	}
	return out
}

func (g *Game) routeContainsFromIdx(u *UnitState, pathID string) bool {
	for i := u.RouteIdx; i < len(u.Route); i++ {
		if u.Route[i] == pathID {
			return true
		}
	}
	return false
}

func (g *Game) applyAssignRoute(o OrderEnvelope) {
	u, c, ok := g.unitOrderActive(o.UnitID)
	if !ok || len(o.PathIDs) == 0 {
		return
	}
	start := g.unitRegion(u)
	if _, err := g.Graph.RouteRegions(start, o.PathIDs); err != nil {
		return
	}
	u.Route = append([]string(nil), o.PathIDs...)
	u.RouteIdx = 0
	g.appendEvent("RouteAssigned", map[string]any{"unitId": u.ID, "pathIds": u.Route})
	_ = c
}

func (g *Game) applyRedirect(o OrderEnvelope) {
	u, _, ok := g.unitOrderActive(o.UnitID)
	if !ok || len(o.NewPathIDs) == 0 {
		return
	}
	start := g.unitRegion(u)
	if _, err := g.Graph.RouteRegions(start, o.NewPathIDs); err != nil {
		return
	}
	u.Route = append([]string(nil), o.NewPathIDs...)
	u.RouteIdx = 0
	g.appendEvent("RouteRedirected", map[string]any{"unitId": u.ID})
}

func (g *Game) unitOrderActive(id string) (*UnitState, config.UnitDef, bool) {
	u, ok := g.Units[id]
	if !ok || u.Status != StatusActive {
		return nil, config.UnitDef{}, false
	}
	c, ok := g.cfg(id)
	return u, c, ok
}

func (g *Game) applyBlockPath(o OrderEnvelope) bool {
	u, c, ok := g.unitOrderActive(o.UnitID)
	if !ok {
		return false
	}
	p := g.Paths[o.PathID]
	if p == nil {
		return false
	}
	if !g.unitAtPathEndpoint(u, p) {
		return false
	}
	if g.fellowshipBlocksNazgulBlock(c, p) {
		return false
	}
	p.Status = PathBlocked
	p.BlockedByUnit = u.ID
	g.appendEvent("PathStatusChanged", map[string]any{"pathId": p.ID, "status": p.Status})
	return true
}

func (g *Game) fellowshipBlocksNazgulBlock(blockerCfg config.UnitDef, p *PathState) bool {
	if blockerCfg.Class != "Nazgul" {
		return false
	}
	for _, u := range g.Units {
		if u.Status != StatusActive {
			continue
		}
		c, ok := g.cfg(u.ID)
		if !ok || c.Class != "FellowshipGuard" || c.Side != SideFree {
			continue
		}
		if u.Region == p.From || u.Region == p.To {
			return true
		}
	}
	return false
}

func (g *Game) unitAtPathEndpoint(u *UnitState, p *PathState) bool {
	r := g.unitRegion(u)
	return r == p.From || r == p.To
}

func (g *Game) blockerAtEndpoint(p *PathState) bool {
	bu, ok := g.Units[p.BlockedByUnit]
	if !ok || bu.Status != StatusActive {
		return false
	}
	return g.unitAtPathEndpoint(bu, p)
}

func (g *Game) revertPathsIfBlockerLeft() {
	for _, p := range g.Paths {
		if p.Status != PathBlocked {
			continue
		}
		if p.BlockedByUnit == "" {
			continue
		}
		if !g.blockerAtEndpoint(p) {
			p.Status = PathOpen
			p.BlockedByUnit = ""
			g.appendEvent("PathStatusChanged", map[string]any{"pathId": p.ID, "status": p.Status})
		}
	}
}

func (g *Game) applySearchPath(o OrderEnvelope) {
	u, c, ok := g.unitOrderActive(o.UnitID)
	if !ok || c.Side != SideShadow {
		return
	}
	p := g.Paths[o.PathID]
	if p == nil || !g.unitAtPathEndpoint(u, p) {
		return
	}
	if p.Surveillance < 3 {
		p.Surveillance++
	}
	g.appendEvent("PathStatusChanged", map[string]any{"pathId": p.ID, "surveillanceLevel": p.Surveillance})
}

func (g *Game) applyReinforce(o OrderEnvelope) {
	u, c, ok := g.unitOrderActive(o.UnitID)
	if !ok || c.Side != SideFree {
		return
	}
	if g.Graph.HopDistance(g.unitRegion(u), o.TargetRegion) != 1 {
		return
	}
	u.Region = o.TargetRegion
	g.appendEvent("UnitMoved", map[string]any{"unitId": u.ID, "to": o.TargetRegion})
}

func (g *Game) applyDeployNazgul(o OrderEnvelope) {
	u, c, ok := g.unitOrderActive(o.UnitID)
	if !ok || c.Class != "Nazgul" {
		return
	}
	if g.Graph.HopDistance(g.unitRegion(u), o.TargetRegion) != 1 {
		return
	}
	reg := g.Regions[o.TargetRegion]
	if reg == nil || (reg.ControlledBy != c.Side && reg.ControlledBy != "NEUTRAL") {
		return
	}
	u.Region = o.TargetRegion
	g.appendEvent("UnitMoved", map[string]any{"unitId": u.ID, "to": o.TargetRegion})
}

func (g *Game) applyFortify(o OrderEnvelope) {
	u, c, ok := g.unitOrderActive(o.UnitID)
	if !ok || !c.CanFortify {
		return
	}
	r := g.Regions[g.unitRegion(u)]
	if r == nil {
		return
	}
	r.Fortified = true
	r.FortifyTurns = 2
	g.appendEvent("RegionFortified", map[string]any{"regionId": r.ID})
}

func (g *Game) applyMaiaAbility(o OrderEnvelope) {
	u, c, ok := g.unitOrderActive(o.UnitID)
	if !ok || !c.Maia {
		return
	}
	if u.Cooldown > 0 {
		return
	}
	if g.SarumanDisabled && len(c.MaiaAbilityPaths) > 0 {
		return
	}
	p := g.Paths[o.TargetPathID]
	if p == nil || !g.unitAtPathEndpoint(u, p) {
		return
	}
	if len(c.MaiaAbilityPaths) > 0 {
		allowed := false
		for _, ap := range c.MaiaAbilityPaths {
			if ap == p.ID {
				allowed = true
				break
			}
		}
		if !allowed {
			return
		}
		p.Surveillance = 3
		g.appendEvent("PathCorrupted", map[string]any{"pathId": p.ID})
		u.Cooldown = max(1, c.Cooldown)
		return
	}
	if c.Side == SideFree {
		if p.Status != PathBlocked {
			return
		}
		p.Status = PathTempOpen
		p.TempOpenTurns = 2
		u.Cooldown = max(1, c.Cooldown)
		g.appendEvent("PathStatusChanged", map[string]any{"pathId": p.ID, "status": p.Status})
	}
}

func (g *Game) pathTraversable(p *PathState) bool {
	switch p.Status {
	case PathOpen, PathThreatened, PathTempOpen:
		return true
	case PathBlocked:
		return false
	default:
		return false
	}
}

func (g *Game) autoAdvanceUnit(u *UnitState) {
	c, ok := g.cfg(u.ID)
	if !ok || u.Status != StatusActive {
		return
	}
	if c.Class == "RingBearer" && c.Strength <= 0 {
		return
	}
	if len(u.Route) == 0 || u.RouteIdx >= len(u.Route) {
		return
	}
	pid := u.Route[u.RouteIdx]
	p := g.Paths[pid]
	if p == nil || !g.pathTraversable(p) {
		g.appendEvent("RouteBlocked", map[string]any{"unitId": u.ID, "pathId": pid})
		return
	}
	cur := g.unitRegion(u)
	next := otherEndpoint(p, cur)
	if c.Class == "RingBearer" {
		if p.Surveillance >= 1 && g.Turn > g.HiddenTurn {
			g.Exposed = true
			g.appendEvent("RingBearerSpotted", map[string]any{"pathId": pid})
		}
		g.setRingBearerRegion(next)
		g.appendEvent("RingBearerMoved", map[string]any{"trueRegion": next})
	} else {
		u.Region = next
		g.appendEvent("UnitMoved", map[string]any{"unitId": u.ID, "to": next})
	}
	u.RouteIdx++
	if u.RouteIdx >= len(u.Route) {
		g.appendEvent("RouteComplete", map[string]any{"unitId": u.ID})
	}
}

func otherEndpoint(p *PathState, from string) string {
	if from == p.From {
		return p.To
	}
	return p.From
}

func (g *Game) applyAttack(o OrderEnvelope) {
	attacker, c, ok := g.unitOrderActive(o.UnitID)
	if !ok {
		return
	}
	if c.Class == "RingBearer" {
		return
	}
	from := g.unitRegion(attacker)
	if g.Graph.HopDistance(from, o.TargetRegion) != 1 {
		return
	}
	defRegion := g.Regions[o.TargetRegion]
	if defRegion == nil {
		return
	}
	if defRegion.ControlledBy == c.Side || defRegion.ControlledBy == "NEUTRAL" {
		return
	}
	var atkUnits, defUnits []*UnitState
	for _, u := range g.Units {
		if u.Status != StatusActive || g.unitRegion(u) != from {
			continue
		}
		cfg, ok := g.cfg(u.ID)
		if !ok || cfg.Side != c.Side {
			continue
		}
		atkUnits = append(atkUnits, u)
	}
	for _, u := range g.Units {
		if u.Status != StatusActive || g.unitRegion(u) != o.TargetRegion {
			continue
		}
		cfg, ok := g.cfg(u.ID)
		if !ok || cfg.Side == c.Side {
			continue
		}
		defUnits = append(defUnits, u)
	}
	if len(atkUnits) == 0 || len(defUnits) == 0 {
		return
	}
	if g.unitRegion(attacker) != from {
		return
	}
	var atkC, defC []combat.Unit
	for _, u := range atkUnits {
		atkC = append(atkC, g.unitCombat(u))
	}
	for _, u := range defUnits {
		defC = append(defC, g.unitCombat(u))
	}
	cr := combat.Region{
		Terrain:    defRegion.Terrain,
		Fortified:  defRegion.Fortified,
		Controller: defRegion.ControlledBy,
	}
	out := combat.Resolve(atkC, defC, cr)
	if out.AttackerWon {
		defRegion.ControlledBy = c.Side
		for _, u := range defUnits {
			loss := out.DefenderStrengthLoss[u.ID]
			g.applyDamageToUnit(u, loss)
		}
		g.appendEvent("BattleResolved", map[string]any{"regionId": o.TargetRegion, "attackerWon": true})
	} else {
		for _, u := range atkUnits {
			if d := out.AttackerStrengthLoss[u.ID]; d > 0 {
				g.applyDamageToUnit(u, d)
			}
		}
		g.appendEvent("BattleResolved", map[string]any{"regionId": o.TargetRegion, "attackerWon": false})
	}
}

func (g *Game) applyDamageToUnit(u *UnitState, dmg int) {
	if dmg <= 0 {
		return
	}
	c, ok := g.cfg(u.ID)
	if !ok {
		return
	}
	newStr := u.Strength - dmg
	if c.Indestructible {
		if newStr <= 0 {
			u.Strength = 1
		} else {
			u.Strength = newStr
		}
		return
	}
	if newStr <= 0 {
		if c.Respawns {
			u.Status = StatusRespawning
			u.Strength = 0
			u.RespawnTurns = c.RespawnTurns
			u.Region = ""
			if c.Class == "RingBearer" {
				g.setRingBearerRegion(c.Start)
			}
		} else {
			u.Status = StatusDestroyed
			u.Strength = 0
		}
	} else {
		u.Strength = newStr
	}
}

func (g *Game) checkIsengardFall() {
	r := g.Regions["isengard"]
	if r != nil && r.ControlledBy == SideFree {
		g.SarumanDisabled = true
	}
}

func (g *Game) runDetection() {
	for id, u := range g.Units {
		c, ok := g.cfg(id)
		if !ok || c.Class != "Nazgul" || u.Status != StatusActive {
			continue
		}
		rng := c.DetectionRange
		if g.sauronAmplifiesNazgul() {
			rng++
		}
		d := g.Graph.HopDistance(g.unitRegion(u), g.RingBearerRegion)
		if d <= rng {
			g.Exposed = true
			g.appendEvent("RingBearerDetected", map[string]any{"regionId": g.RingBearerRegion})
			break
		}
	}
}

func (g *Game) tryDestroyRing(o OrderEnvelope) {
	if g.sideOfPlayer(o.PlayerID) != SideFree {
		return
	}
	c, ok := g.cfg(o.UnitID)
	if !ok || c.Class != "RingBearer" {
		return
	}
	if g.RingBearerRegion != "mount-doom" {
		return
	}
	for _, u := range g.Units {
		cfg, ok := g.cfg(u.ID)
		if !ok || u.Status != StatusActive {
			continue
		}
		if cfg.Side == SideShadow && g.unitRegion(u) == "mount-doom" {
			return
		}
	}
	g.DestroyRingThisTurn = true
}

func (g *Game) evaluateWin(destroy *OrderEnvelope) {
	shadowAtDoom := false
	for _, u := range g.Units {
		cfg, ok := g.cfg(u.ID)
		if !ok || u.Status != StatusActive {
			continue
		}
		if cfg.Side == SideShadow && g.unitRegion(u) == "mount-doom" {
			shadowAtDoom = true
			break
		}
	}
	if destroy != nil && g.DestroyRingThisTurn && g.RingBearerRegion == "mount-doom" && !shadowAtDoom {
		g.GameOver = true
		g.Winner = SideFree
		g.WinnerCause = "RING_DESTROYED"
		g.appendEvent("GameOver", map[string]any{"winner": g.Winner, "cause": g.WinnerCause})
		return
	}
	if g.darkVictory() {
		g.GameOver = true
		g.Winner = SideShadow
		g.WinnerCause = "RING_BEARER_CAPTURED"
		g.appendEvent("GameOver", map[string]any{"winner": g.Winner, "cause": g.WinnerCause})
		return
	}
	if g.Turn >= g.MaxTurns {
		g.GameOver = true
		g.Winner = "DRAW"
		g.WinnerCause = "MAX_TURNS"
		g.appendEvent("GameOver", map[string]any{"winner": g.Winner, "cause": g.WinnerCause})
	}
}

func (g *Game) darkVictory() bool {
	if !g.Exposed {
		return false
	}
	rbReg := g.RingBearerRegion
	for _, u := range g.Units {
		c, ok := g.cfg(u.ID)
		if !ok || c.Class != "Nazgul" || u.Status != StatusActive {
			continue
		}
		if g.unitRegion(u) == rbReg {
			return true
		}
	}
	return false
}

func (g *Game) snapshotPayload(forDark bool) map[string]any {
	type U struct {
		ID            string   `json:"id"`
		CurrentRegion string   `json:"currentRegion"`
		Strength      int      `json:"strength"`
		Status        string   `json:"status"`
		Route         []string `json:"route,omitempty"`
		RouteIdx      int      `json:"routeIdx,omitempty"`
		Cooldown      int      `json:"cooldown,omitempty"`
	}
	var units []U
	for id, u := range g.Units {
		c, _ := g.cfg(id)
		cr := u.Region
		if c.Class == "RingBearer" {
			if forDark {
				cr = ""
			} else {
				cr = g.RingBearerRegion
			}
		}
		units = append(units, U{
			ID: id, CurrentRegion: cr, Strength: u.Strength, Status: u.Status,
			Route: u.Route, RouteIdx: u.RouteIdx, Cooldown: u.Cooldown,
		})
	}
	sort.Slice(units, func(i, j int) bool { return units[i].ID < units[j].ID })
	var regions []RegionState
	for _, r := range g.Regions {
		regions = append(regions, *r)
	}
	sort.Slice(regions, func(i, j int) bool { return regions[i].ID < regions[j].ID })
	var paths []PathState
	for _, p := range g.Paths {
		paths = append(paths, *p)
	}
	sort.Slice(paths, func(i, j int) bool { return paths[i].ID < paths[j].ID })
	return map[string]any{
		"turn": g.Turn, "units": units, "regions": regions, "paths": paths,
		"gameOver": g.GameOver, "winner": g.Winner,
	}
}

// MarshalPublicJSON snapshot; forDark hides Ring Bearer true region (§1.4).
func (g *Game) MarshalPublicJSON(forDark bool) ([]byte, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return json.Marshal(g.snapshotPayload(forDark))
}

// MarshalSnapshots returns JSON for light and dark views with one lock (SSE broadcast).
func (g *Game) MarshalSnapshots() (turn int, light []byte, dark []byte, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	turn = g.Turn
	light, err = json.Marshal(g.snapshotPayload(false))
	if err != nil {
		return
	}
	dark, err = json.Marshal(g.snapshotPayload(true))
	return
}
