package mappings

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"sort"
)

// mappings.json is derived from the rtl_433_mqtt_hass.py example shipped with
// rtl_433 25.02 (Debian Trixie). Value templates have been adapted from scalar
// state topics (value) to rtl2hass's single JSON state topic (value_json).
//
//go:embed mappings.json
var rawMappings []byte

type MappingDef struct {
	DeviceType   string         `json:"device_type"`
	ObjectSuffix string         `json:"object_suffix"`
	Config       map[string]any `json:"config"`
}

type Bundle struct {
	SkipKeys      []string                `json:"skip_keys"`
	Mappings      map[string]MappingDef   `json:"mappings"`
	ExtraMappings map[string][]MappingDef `json:"extra_mappings"`

	skipSet map[string]bool
}

type EntityDef struct {
	Field   string
	Mapping MappingDef
}

func Load() (*Bundle, error) {
	var b Bundle
	if err := json.Unmarshal(rawMappings, &b); err != nil {
		return nil, fmt.Errorf("decode embedded mappings: %w", err)
	}
	b.skipSet = make(map[string]bool, len(b.SkipKeys))
	for _, k := range b.SkipKeys {
		b.skipSet[k] = true
	}
	return &b, nil
}

func (b *Bundle) Mapping(field string) (MappingDef, bool) {
	def, ok := b.Mappings[field]
	return def, ok
}

func (b *Bundle) Extras(trigger string) []MappingDef {
	return b.ExtraMappings[trigger]
}

func (b *Bundle) IsSkip(field string) bool {
	return b.skipSet[field]
}

// EntitiesFor returns all mapped entity definitions whose source field is
// present in data, in deterministic order.
func (b *Bundle) EntitiesFor(data map[string]any) []EntityDef {
	keys := make([]string, 0, len(data))
	for k := range data {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var out []EntityDef
	for _, key := range keys {
		if def, ok := b.Mappings[key]; ok {
			out = append(out, EntityDef{Field: key, Mapping: def})
		}
	}
	extras := make([]string, 0, len(b.ExtraMappings))
	for k := range b.ExtraMappings {
		extras = append(extras, k)
	}
	sort.Strings(extras)
	for _, trigger := range extras {
		if _, ok := data[trigger]; !ok {
			continue
		}
		for _, def := range b.ExtraMappings[trigger] {
			out = append(out, EntityDef{Field: trigger, Mapping: def})
		}
	}
	return out
}

// EntitiesForField returns the mapped entity definitions associated with a
// field regardless of whether the field is present in the latest payload.
func (b *Bundle) EntitiesForField(field string) []EntityDef {
	var out []EntityDef
	if def, ok := b.Mappings[field]; ok {
		out = append(out, EntityDef{Field: field, Mapping: def})
	}
	for _, def := range b.ExtraMappings[field] {
		out = append(out, EntityDef{Field: field, Mapping: def})
	}
	return out
}

func CloneConfig(in map[string]any) map[string]any {
	out := make(map[string]any, len(in)+8)
	for k, v := range in {
		out[k] = v
	}
	return out
}
