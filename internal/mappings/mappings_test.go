package mappings

import (
	"regexp"
	"strings"
	"testing"
)

func TestEmbeddedMappingsAdaptedForJSON(t *testing.T) {
	b, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Mappings) < 50 {
		t.Fatalf("expected the rtl_433 mapping table, got %d entries", len(b.Mappings))
	}
	re := regexp.MustCompile(`\bvalue\b`)
	for key, def := range b.Mappings {
		tpl, _ := def.Config["value_template"].(string)
		if tpl == "" {
			t.Errorf("mapping %q has no value_template", key)
			continue
		}
		if !strings.Contains(tpl, "value_json['"+key+"']") {
			t.Errorf("mapping %q template does not extract field: %q", key, tpl)
		}
		if re.MatchString(tpl) {
			t.Errorf("mapping %q still references scalar value: %q", key, tpl)
		}
	}
	if defs := b.Extras("secret_knock"); len(defs) != 2 {
		t.Fatalf("expected 2 secret_knock mappings, got %d", len(defs))
	}
	temp, ok := b.Mapping("temperature_C")
	if !ok {
		t.Fatal("temperature_C mapping missing")
	}
	if temp.Config["unit_of_measurement"] != "°C" {
		t.Fatalf("temperature unit = %q", temp.Config["unit_of_measurement"])
	}
}
