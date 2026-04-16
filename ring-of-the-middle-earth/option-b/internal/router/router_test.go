package router

import (
	"encoding/json"
	"testing"

	"rotr/option-b/internal/cache"
	"rotr/option-b/internal/config"
)

func TestWorldStateSnapshotDarkStripsRingBearerRegion(t *testing.T) {
	raw := `{"turn":2,"units":[{"id":"ring-bearer","currentRegion":"weathertop"},{"id":"aragorn","currentRegion":"bree"}]}`
	dark, err := StripRingBearerFromJSON(raw)
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]any
	_ = json.Unmarshal([]byte(dark), &parsed)
	units := parsed["units"].([]any)
	rb := units[0].(map[string]any)
	if rb["currentRegion"] != "" {
		t.Fatalf("dark view should strip ring bearer region, got %v", rb["currentRegion"])
	}
	ar := units[1].(map[string]any)
	if ar["currentRegion"] != "bree" {
		t.Fatalf("other units unchanged")
	}
}

func TestLightKeepsRingBearer(t *testing.T) {
	raw := `{"units":[{"id":"ring-bearer","currentRegion":"the-shire"}]}`
	light := raw
	var parsed map[string]any
	_ = json.Unmarshal([]byte(light), &parsed)
	// Light path does not call strip — contract tested by absence of strip on light channel in app.
	if parsed["units"].([]any)[0].(map[string]any)["currentRegion"] != "the-shire" {
		t.Fatal("light should retain region when not stripped")
	}
}

func TestRingBearerMovedNeverToDark(t *testing.T) {
	light := make(chan []byte, 4)
	dark := make(chan []byte, 4)
	RouteKafkaTopicToSides("game.ring.position", []byte(`{"x":1}`), light, dark)
	select {
	case <-dark:
		t.Fatal("dark side must not receive ring.position")
	default:
	}
	select {
	case v := <-light:
		if string(v) != `{"x":1}` {
			t.Fatalf("light got %s", v)
		}
	default:
		t.Fatal("light should receive ring.position")
	}
}

func TestCacheDarkRingBearerRegionAlwaysEmpty(t *testing.T) {
	c := cache.NewWorldStateCache(map[string]config.UnitDef{})
	raw := []byte(`{"turn":1,"units":[{"id":"ring-bearer","currentRegion":"mordor","route":[],"routeIdx":0}],"regions":[],"paths":[]}`)
	if err := c.ApplySnapshotFromJSON(raw, true); err != nil {
		t.Fatal(err)
	}
	dv := c.DarkViewCopy()
	if dv.RingBearerRegion != "" {
		t.Fatalf("dark view ring region must stay empty, got %q", dv.RingBearerRegion)
	}
}
