package graph

import (
	"path/filepath"
	"runtime"
	"testing"

	"rotr/option-b/internal/config"
)

// Same four canonical routes as cmd/rotr/main.go (spec §2.3).
var canonicalRingRoutes = [][]string{
	{
		"shire-to-bree", "bree-to-weathertop", "weathertop-to-rivendell", "rivendell-to-moria",
		"moria-to-lothlorien", "lothlorien-to-emyn-muil", "emyn-muil-to-ithilien",
		"ithilien-to-cirith-ungol", "cirith-ungol-to-mount-doom",
	},
	{
		"shire-to-bree", "bree-to-rivendell", "rivendell-to-lothlorien", "lothlorien-to-emyn-muil",
		"emyn-muil-to-dead-marshes", "dead-marshes-to-ithilien", "ithilien-to-cirith-ungol",
		"cirith-ungol-to-mount-doom",
	},
	{
		"shire-to-bree", "bree-to-rivendell", "rivendell-to-lothlorien", "lothlorien-to-emyn-muil",
		"emyn-muil-to-dead-marshes", "dead-marshes-to-mordor", "mordor-to-mount-doom",
	},
	{
		"shire-to-tharbad", "tharbad-to-fords-of-isen", "fords-of-isen-to-edoras", "edoras-to-minas-tirith",
		"minas-tirith-to-osgiliath", "osgiliath-to-minas-morgul", "minas-morgul-to-cirith-ungol",
		"cirith-ungol-to-mount-doom",
	},
}

func TestCanonicalRoutesReachMountDoom(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Skip("no caller")
	}
	mapPath := filepath.Join(filepath.Dir(file), "..", "..", "..", "config", "map.conf")
	mf, err := config.LoadMap(mapPath)
	if err != nil {
		t.Fatal(err)
	}
	for ri, route := range canonicalRingRoutes {
		cur := "the-shire"
		for _, pid := range route {
			p := mf.Paths
			var def *config.PathDef
			for i := range p {
				if p[i].ID == pid {
					def = &p[i]
					break
				}
			}
			if def == nil {
				t.Fatalf("route %d: unknown path %q", ri, pid)
			}
			var next string
			switch cur {
			case def.From:
				next = def.To
			case def.To:
				next = def.From
			default:
				t.Fatalf("route %d: region %q not endpoint of path %q", ri, cur, pid)
			}
			cur = next
		}
		if cur != "mount-doom" {
			t.Fatalf("route %d: end at %q want mount-doom", ri, cur)
		}
	}
	_ = New(mf)
}
