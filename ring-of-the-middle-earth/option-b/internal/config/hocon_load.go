package config

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/gurkankaymak/hocon"
)

func mapFromHOCONString(s string) (*MapFile, error) {
	root, err := hocon.ParseString(s)
	if err != nil {
		return nil, fmt.Errorf("map config: not valid JSON or HOCON: %w", err)
	}
	m := &MapFile{}
	m.HiddenUntilTurn = firstInt(root, "hidden-until-turn", "hiddenUntilTurn")
	m.MaxTurns = firstInt(root, "max-turns", "maxTurns")
	m.TurnDurationSeconds = firstInt(root, "turn-duration-seconds", "turnDurationSeconds")

	for i := 0; ; i++ {
		p := fmt.Sprintf("regions.%d.id", i)
		id := strAt(root, p)
		if id == "" {
			if i == 0 {
				return nil, fmt.Errorf("hocon map: missing regions")
			}
			break
		}
		pref := fmt.Sprintf("regions.%d", i)
		m.Regions = append(m.Regions, RegionDef{
			ID:           id,
			Name:         strAt(root, pref+".name"),
			Terrain:      strAt(root, pref+".terrain"),
			SpecialRole:  strAt(root, pref+".specialRole"),
			StartControl: strAt(root, pref+".startControl"),
			StartThreat:  intAt(root, pref+".startThreat"),
		})
	}

	for i := 0; ; i++ {
		p := fmt.Sprintf("paths.%d.id", i)
		id := strAt(root, p)
		if id == "" {
			if i == 0 {
				return nil, fmt.Errorf("hocon map: missing paths")
			}
			break
		}
		pref := fmt.Sprintf("paths.%d", i)
		m.Paths = append(m.Paths, PathDef{
			ID:   id,
			From: strAt(root, pref+".from"),
			To:   strAt(root, pref+".to"),
			Cost: intAt(root, pref+".cost"),
		})
	}
	return m, nil
}

func unitsFromHOCONString(s string) (map[string]UnitDef, error) {
	root, err := hocon.ParseString(s)
	if err != nil {
		return nil, fmt.Errorf("units config: not valid JSON or HOCON: %w", err)
	}
	var list []UnitDef
	for i := 0; ; i++ {
		pref := fmt.Sprintf("units.%d", i)
		id := strAt(root, pref+".id")
		if id == "" {
			if i == 0 {
				return nil, fmt.Errorf("hocon units: missing units")
			}
			break
		}
		paths := root.GetStringSlice(pref + ".maiaAbilityPaths")
		if len(paths) == 0 {
			paths = root.GetStringSlice(pref + ".maia-ability-paths")
		}
		u := UnitDef{
			ID:               id,
			Name:             strAt(root, pref+".name"),
			Class:            strAt(root, pref+".class"),
			Side:             strAt(root, pref+".side"),
			Start:            firstStrAt(root, pref+".start", pref+".startRegion"),
			Strength:         intAt(root, pref+".strength"),
			Leadership:       boolAt(root, pref+".leadership"),
			LeadershipBonus:  intAt(root, pref+".leadershipBonus"),
			Indestructible:   boolAt(root, pref+".indestructible"),
			DetectionRange:   intAt(root, pref+".detectionRange"),
			Respawns:         boolAt(root, pref+".respawns"),
			RespawnTurns:     intAt(root, pref+".respawnTurns"),
			Maia:             boolAt(root, pref+".maia"),
			MaiaAbilityPaths: paths,
			IgnoresFortress:  boolAt(root, pref+".ignoresFortress"),
			CanFortify:       boolAt(root, pref+".canFortify"),
			Cooldown:         intAt(root, pref+".cooldown"),
		}
		list = append(list, u)
	}
	return unitsMapFromFile(UnitsFile{Units: list}), nil
}

func strAt(c *hocon.Config, path string) string {
	return trimQuotes(c.GetString(path))
}

func firstStrAt(c *hocon.Config, paths ...string) string {
	for _, p := range paths {
		if v := strAt(c, p); v != "" {
			return v
		}
	}
	return ""
}

func intAt(c *hocon.Config, path string) int {
	v := c.Get(path)
	if v == nil {
		return 0
	}
	s := trimQuotes(v.String())
	n, err := strconv.Atoi(s)
	if err != nil {
		f, err2 := strconv.ParseFloat(s, 64)
		if err2 != nil {
			return 0
		}
		return int(f)
	}
	return n
}

func boolAt(c *hocon.Config, path string) bool {
	v := c.Get(path)
	if v == nil {
		return false
	}
	s := strings.ToLower(trimQuotes(v.String()))
	switch s {
	case "true", "yes", "on", "1":
		return true
	default:
		return false
	}
}

func firstInt(root *hocon.Config, keys ...string) int {
	for _, k := range keys {
		if root.Get(k) != nil {
			return intAt(root, k)
		}
	}
	return 0
}

func trimQuotes(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return s
}
