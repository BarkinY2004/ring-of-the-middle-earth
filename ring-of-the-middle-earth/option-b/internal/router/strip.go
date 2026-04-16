package router

import (
	"encoding/json"
	"strings"
)

// StripRingBearerFromJSON returns a deep-copied JSON string where ring-bearer currentRegion is cleared.
// Works on snapshot objects containing a "units" array with objects that have "id" and "currentRegion".
func StripRingBearerFromJSON(raw string) (string, error) {
	var root any
	if err := json.Unmarshal([]byte(raw), &root); err != nil {
		return "", err
	}
	stripValue(root)
	out, err := json.Marshal(root)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func stripValue(v any) {
	switch t := v.(type) {
	case map[string]any:
		if id, ok := t["id"].(string); ok && id == "ring-bearer" {
			t["currentRegion"] = ""
		}
		for _, vv := range t {
			stripValue(vv)
		}
	case []any:
		for _, it := range t {
			stripValue(it)
		}
	}
}

// StripRingBearerFromSnapshotBytes handles nested {"units":[...]} shape.
func StripRingBearerFromSnapshotBytes(b []byte) ([]byte, error) {
	s := strings.TrimSpace(string(b))
	if s == "" {
		return b, nil
	}
	out, err := StripRingBearerFromJSON(s)
	if err != nil {
		return nil, err
	}
	return []byte(out), nil
}
