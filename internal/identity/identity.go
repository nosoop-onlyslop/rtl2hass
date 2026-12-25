package identity

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// Identity is the set of fields rtl_433 uses to describe which device sent an
// event. It intentionally mirrors the token order used by rtl_433's
// rtl_433_mqtt_hass.py example so existing Home Assistant devices can be
// adopted without changing their discovery identifiers.
type Identity struct {
	Receiver string `json:"receiver,omitempty"`
	Type     string `json:"type,omitempty"`
	Model    string `json:"model"`
	Subtype  string `json:"subtype,omitempty"`
	Channel  string `json:"channel,omitempty"`
	ID       string `json:"id,omitempty"`
}

// Sanitize matches sanitize() from rtl_433_mqtt_hass.py.
func Sanitize(text string) string {
	text = strings.ReplaceAll(text, " ", "_")
	text = strings.ReplaceAll(text, "/", "_")
	text = strings.ReplaceAll(text, ".", "_")
	text = strings.ReplaceAll(text, "&", "")
	return text
}

// StringValue converts the JSON values rtl_433 emits into the string form used
// by the legacy script's token expansion.
func StringValue(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case json.Number:
		return x.String()
	case bool:
		if x {
			return "True"
		}
		return "False"
	case float64:
		return fmt.Sprintf("%v", x)
	case float32:
		return fmt.Sprintf("%v", x)
	default:
		return fmt.Sprint(x)
	}
}

// FromData builds an identity from a decoded rtl_433 event object.
func FromData(receiver string, data map[string]any) Identity {
	return Identity{
		Receiver: receiver,
		Type:     strings.TrimSpace(StringValue(data["type"])),
		Model:    strings.TrimSpace(StringValue(data["model"])),
		Subtype:  strings.TrimSpace(StringValue(data["subtype"])),
		Channel:  strings.TrimSpace(StringValue(data["channel"])),
		ID:       strings.TrimSpace(StringValue(data["id"])),
	}
}

// LegacyObjectID computes the object_id / unique_id prefix used by
// rtl_433_mqtt_hass.py's default device topic suffix:
//
//	devices[/type][/model][/subtype][/channel][/id]
func LegacyObjectID(id Identity) string {
	parts := make([]string, 0, 5)
	for _, v := range []string{id.Type, id.Model, id.Subtype, id.Channel, id.ID} {
		if v == "" {
			continue
		}
		parts = append(parts, Sanitize(v))
	}
	return strings.Join(parts, "-")
}

// CanonicalJSON returns a deterministic JSON representation. Used both as the
// stored identity and as the basis of the source key.
func (id Identity) CanonicalJSON() string {
	b, _ := json.Marshal(id)
	return string(b)
}

// SourceKey identifies an observed source. The receiver is part of the key so
// multiple receivers can be added without colliding, while migration can move
// a newly observed source onto an existing logical device.
func SourceKey(id Identity) string {
	sum := sha256.Sum256([]byte(id.CanonicalJSON()))
	return hex.EncodeToString(sum[:])
}

// Label is a compact human-readable description for the web UI.
func (id Identity) Label() string {
	parts := []string{id.Model}
	if id.ID != "" {
		parts = append(parts, "id="+id.ID)
	}
	if id.Channel != "" {
		parts = append(parts, "channel="+id.Channel)
	}
	if id.Subtype != "" {
		parts = append(parts, "subtype="+id.Subtype)
	}
	if id.Type != "" {
		parts = append(parts, "type="+id.Type)
	}
	return strings.Join(parts, " ")
}

// ReceiverFromTopic extracts the concrete receiver component from a subscribed
// MQTT topic using the configured topic pattern. For the default
// rtl_433/+/events pattern this returns the hostname segment.
func ReceiverFromTopic(pattern, topic string) string {
	ps := strings.Split(pattern, "/")
	ts := strings.Split(topic, "/")
	var matched []string
	hasWildcard := false
	for i, p := range ps {
		if p == "#" {
			hasWildcard = true
			if i < len(ts) {
				matched = append(matched, ts[i:]...)
			}
			break
		}
		if i >= len(ts) {
			return topic
		}
		switch p {
		case "+":
			hasWildcard = true
			matched = append(matched, ts[i])
		default:
			if p != ts[i] {
				return topic
			}
		}
	}
	if !hasWildcard {
		return topic
	}
	if len(matched) == 0 {
		return topic
	}
	return strings.Join(matched, "/")
}

// Slugify produces a value safe for MQTT topic segments and URLs.
func Slugify(s string) string {
	s = strings.TrimSpace(strings.ToLower(s))
	var b strings.Builder
	lastDash := false
	for _, r := range s {
		ok := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-'
		if ok {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	out := strings.Trim(b.String(), "-_")
	if out == "" {
		return "device"
	}
	if len(out) > 64 {
		out = strings.Trim(out[:64], "-_")
	}
	return out
}
