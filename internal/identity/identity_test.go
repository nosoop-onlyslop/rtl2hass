package identity

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestLegacyObjectIDMatchesScriptTokens(t *testing.T) {
	id := Identity{
		Receiver: "receiver1",
		Model:    "Acurite-986",
		Channel:  "1R",
		ID:       "12345",
	}
	got := LegacyObjectID(id)
	want := "Acurite-986-1R-12345"
	if got != want {
		t.Fatalf("LegacyObjectID() = %q, want %q", got, want)
	}
}

func TestFromDataAndSanitize(t *testing.T) {
	dec := json.NewDecoder(strings.NewReader(`{"model":"Prologue-TH","subtype":5,"channel":"3","id":42}`))
	dec.UseNumber()
	var data map[string]any
	if err := dec.Decode(&data); err != nil {
		t.Fatal(err)
	}
	id := FromData("host", data)
	if id.Model != "Prologue-TH" || id.Subtype != "5" || id.Channel != "3" || id.ID != "42" {
		t.Fatalf("unexpected identity: %+v", id)
	}
	if got := LegacyObjectID(id); got != "Prologue-TH-5-3-42" {
		t.Fatalf("legacy id = %q", got)
	}
	if got := Sanitize("Foo Bar/Baz.&Qux"); got != "Foo_Bar_Baz_Qux" {
		t.Fatalf("sanitize = %q", got)
	}
}

func TestReceiverFromTopic(t *testing.T) {
	if got := ReceiverFromTopic("rtl_433/+/events", "rtl_433/pi1/events"); got != "pi1" {
		t.Fatalf("receiver = %q", got)
	}
	if got := ReceiverFromTopic("rtl_433/+/events", "custom/topic"); got != "custom/topic" {
		t.Fatalf("fallback receiver = %q", got)
	}
}

func TestSourceKeyIncludesReceiver(t *testing.T) {
	a := Identity{Receiver: "one", Model: "Acurite-986", Channel: "1R", ID: "1"}
	b := Identity{Receiver: "two", Model: "Acurite-986", Channel: "1R", ID: "1"}
	if SourceKey(a) == SourceKey(b) {
		t.Fatal("source keys should differ by receiver")
	}
}

