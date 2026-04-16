package game

import (
	"strings"
)

// ValidateOrder checks rules before enqueue / engine (player, turn, unit state).
func (g *Game) ValidateOrder(o OrderEnvelope) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if o.Turn != g.Turn {
		return VErr("WRONG_TURN")
	}
	c, ok := g.cfg(o.UnitID)
	if !ok {
		return VErr("NOT_YOUR_UNIT")
	}
	ps := g.sideOfPlayer(o.PlayerID)
	if ps == "" || c.Side != ps {
		return VErr("NOT_YOUR_UNIT")
	}
	u := g.Units[o.UnitID]
	if u == nil {
		return VErr("NOT_YOUR_UNIT")
	}
	if u.Status != StatusActive && !strings.EqualFold(o.OrderType, "DESTROY_RING") {
		return VErr("INVALID_TARGET")
	}
	if u.Cooldown > 0 && strings.EqualFold(o.OrderType, "MAIA_ABILITY") {
		return VErr("ABILITY_ON_COOLDOWN")
	}
	if strings.EqualFold(o.OrderType, "MAIA_ABILITY") && g.SarumanDisabled && len(c.MaiaAbilityPaths) > 0 {
		return VErr("MAIA_DISABLED")
	}
	if strings.EqualFold(o.OrderType, "FORTIFY_REGION") && !c.CanFortify {
		return VErr("INVALID_TARGET")
	}
	if strings.EqualFold(o.OrderType, "SEARCH_PATH") && c.Side != SideShadow {
		return VErr("INVALID_TARGET")
	}
	if strings.EqualFold(o.OrderType, "DEPLOY_NAZGUL") && c.Class != "Nazgul" {
		return VErr("INVALID_TARGET")
	}
	if strings.EqualFold(o.OrderType, "DESTROY_RING") && c.Class != "RingBearer" {
		return VErr("DESTROY_CONDITION_NOT_MET")
	}
	if strings.EqualFold(o.OrderType, "DESTROY_RING") {
		if err := g.validateDestroyRingLocked(); err != nil {
			return err
		}
	}
	if strings.EqualFold(o.OrderType, "ASSIGN_ROUTE") || strings.EqualFold(o.OrderType, "REDIRECT_UNIT") {
		if err := g.validateRouteOrderLocked(o); err != nil {
			return err
		}
	}
	if strings.EqualFold(o.OrderType, "BLOCK_PATH") || strings.EqualFold(o.OrderType, "SEARCH_PATH") {
		if err := g.validatePathEndpointLocked(o); err != nil {
			return err
		}
	}
	if strings.EqualFold(o.OrderType, "ATTACK_REGION") {
		if err := g.validateAttackLocked(o); err != nil {
			return err
		}
	}
	if strings.EqualFold(o.OrderType, "REINFORCE_REGION") {
		if err := g.validateReinforceDeployLocked(o, SideFree); err != nil {
			return err
		}
	}
	if strings.EqualFold(o.OrderType, "DEPLOY_NAZGUL") {
		if err := g.validateReinforceDeployLocked(o, SideShadow); err != nil {
			return err
		}
	}
	if strings.EqualFold(o.OrderType, "MAIA_ABILITY") {
		if err := g.validateMaiaPathLocked(o); err != nil {
			return err
		}
	}
	return nil
}

func (g *Game) validateDestroyRingLocked() error {
	if g.RingBearerRegion != "mount-doom" {
		return VErr("DESTROY_CONDITION_NOT_MET")
	}
	for _, u := range g.Units {
		cfg, ok := g.cfg(u.ID)
		if !ok || u.Status != StatusActive {
			continue
		}
		if cfg.Side == SideShadow && g.unitRegion(u) == "mount-doom" {
			return VErr("DESTROY_CONDITION_NOT_MET")
		}
	}
	return nil
}

func (g *Game) validateRouteOrderLocked(o OrderEnvelope) error {
	c, _ := g.cfg(o.UnitID)
	paths := o.PathIDs
	if strings.EqualFold(o.OrderType, "REDIRECT_UNIT") {
		paths = o.NewPathIDs
	}
	if len(paths) == 0 {
		return VErr("INVALID_PATH")
	}
	start := g.unitRegion(g.Units[o.UnitID])
	if c.Class == "RingBearer" {
		start = g.RingBearerRegion
	}
	if _, err := g.Graph.RouteRegions(start, paths); err != nil {
		return VErr("INVALID_PATH")
	}
	if c.Class == "RingBearer" && len(paths) > 0 {
		p := g.Paths[paths[0]]
		if p != nil && p.Status == PathBlocked {
			return VErr("PATH_BLOCKED")
		}
	}
	return nil
}

func (g *Game) validatePathEndpointLocked(o OrderEnvelope) error {
	pid := o.PathID
	if pid == "" {
		pid = o.TargetPathID
	}
	p := g.Paths[pid]
	if p == nil {
		return VErr("INVALID_PATH")
	}
	u := g.Units[o.UnitID]
	if u == nil {
		return VErr("NOT_YOUR_UNIT")
	}
	r := g.unitRegion(u)
	if r != p.From && r != p.To {
		return VErr("UNIT_NOT_ADJACENT")
	}
	return nil
}

func (g *Game) validateAttackLocked(o OrderEnvelope) error {
	u := g.Units[o.UnitID]
	c, _ := g.cfg(o.UnitID)
	if c.Class == "RingBearer" {
		return VErr("INVALID_TARGET")
	}
	from := g.unitRegion(u)
	if g.Graph.HopDistance(from, o.TargetRegion) != 1 {
		return VErr("INVALID_TARGET")
	}
	def := g.Regions[o.TargetRegion]
	if def == nil || def.ControlledBy == c.Side || def.ControlledBy == "NEUTRAL" {
		return VErr("INVALID_TARGET")
	}
	return nil
}

func (g *Game) validateReinforceDeployLocked(o OrderEnvelope, wantSide string) error {
	c, _ := g.cfg(o.UnitID)
	if c.Side != wantSide {
		return VErr("INVALID_TARGET")
	}
	if wantSide == SideFree && c.Class == "RingBearer" {
		return VErr("INVALID_TARGET")
	}
	if wantSide == SideShadow && c.Class != "Nazgul" {
		return VErr("INVALID_TARGET")
	}
	u := g.Units[o.UnitID]
	if o.TargetRegion == "" {
		return VErr("INVALID_TARGET")
	}
	from := g.unitRegion(u)
	if g.Graph.HopDistance(from, o.TargetRegion) != 1 {
		return VErr("INVALID_TARGET")
	}
	if wantSide == SideShadow {
		reg := g.Regions[o.TargetRegion]
		if reg == nil || (reg.ControlledBy != SideShadow && reg.ControlledBy != "NEUTRAL") {
			return VErr("INVALID_TARGET")
		}
	}
	return nil
}

func (g *Game) validateMaiaPathLocked(o OrderEnvelope) error {
	u := g.Units[o.UnitID]
	c, _ := g.cfg(o.UnitID)
	if !c.Maia {
		return VErr("INVALID_TARGET")
	}
	p := g.Paths[o.TargetPathID]
	if p == nil {
		return VErr("INVALID_PATH")
	}
	r := g.unitRegion(u)
	if r != p.From && r != p.To {
		return VErr("UNIT_NOT_ADJACENT")
	}
	if len(c.MaiaAbilityPaths) > 0 {
		for _, ap := range c.MaiaAbilityPaths {
			if ap == p.ID {
				return nil
			}
		}
		return VErr("INVALID_PATH")
	}
	if c.Side == SideFree && p.Status != PathBlocked {
		return VErr("INVALID_TARGET")
	}
	return nil
}
