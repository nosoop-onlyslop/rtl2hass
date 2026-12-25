package app

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nosoop-onlyslop/rtl2hass/internal/config"
	"github.com/nosoop-onlyslop/rtl2hass/internal/mappings"
	"github.com/nosoop-onlyslop/rtl2hass/internal/store"
)

type pubMsg struct {
	Topic   string
	Payload string
	Retain  bool
}

type fakePublisher struct {
	mu   sync.Mutex
	msgs []pubMsg
}

func (f *fakePublisher) Publish(topic string, payload []byte, retain bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgs = append(f.msgs, pubMsg{Topic: topic, Payload: string(payload), Retain: retain})
	return nil
}

func (f *fakePublisher) snapshot() []pubMsg {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]pubMsg, len(f.msgs))
	copy(out, f.msgs)
	return out
}

func (f *fakePublisher) find(topic string) []pubMsg {
	var out []pubMsg
	for _, m := range f.snapshot() {
		if m.Topic == topic {
			out = append(out, m)
		}
	}
	return out
}

func (f *fakePublisher) last(topic string) (pubMsg, bool) {
	msgs := f.find(topic)
	if len(msgs) == 0 {
		return pubMsg{}, false
	}
	return msgs[len(msgs)-1], true
}

func newTestApp(t *testing.T) (*App, *fakePublisher) {
	t.Helper()
	cfg := config.Default()
	cfg.Bridge.ID = "test"
	cfg.MQTT.RTL433Topic = "rtl_433/+/events"
	cfg.HA.StatePrefix = "rtl2hass"
	cfg.HA.DiscoveryPrefix = "homeassistant"
	cfg.HA.Availability = true
	cfg.Storage.Path = t.TempDir() + "/test.db"
	st, err := store.Open(cfg.Storage.Path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	m, err := mappings.Load()
	if err != nil {
		t.Fatal(err)
	}
	a := New(cfg, st, m, nil)
	fake := &fakePublisher{}
	a.SetPublisher(fake)
	now := time.Unix(1700000000, 0).UTC()
	a.now = func() time.Time { return now }
	return a, fake
}

const acuriteOld = `{"time":"2025-01-02 03:04:05","model":"Acurite-986","id":12345,"channel":"1R","battery_ok":1,"temperature_F":34.0,"status":0,"mic":"CRC"}`

func TestExposePublishDisableReenable(t *testing.T) {
	a, fake := newTestApp(t)

	a.HandleEvent("rtl_433/host1/events", []byte(acuriteOld))
	discovered, err := a.ListDiscoveredSources()
	if err != nil {
		t.Fatal(err)
	}
	if len(discovered) != 1 {
		t.Fatalf("expected 1 discovered source, got %d", len(discovered))
	}
	if len(fake.snapshot()) != 0 {
		t.Fatalf("unexposed source should not publish anything, got %v", fake.snapshot())
	}

	src := discovered[0].Source
	dev, err := a.ExposeSource(src.SourceKey, "")
	if err != nil {
		t.Fatal(err)
	}
	if dev.HAObjectID != "Acurite-986-1R-12345" {
		t.Fatalf("HA object id = %q; must match rtl_433_mqtt_hass.py for existing entity preservation", dev.HAObjectID)
	}
	if dev.Model != "Acurite-986" || dev.Manufacturer != "rtl_433" {
		t.Fatalf("unexpected device metadata: %+v", dev)
	}
	stateTopic := a.StateTopic(dev.LogicalID)
	state, ok := fake.last(stateTopic)
	if !ok {
		t.Fatal("expected state publish on expose")
	}
	if state.Payload != acuriteOld || !state.Retain {
		t.Fatalf("unexpected state publish: %+v", state)
	}

	detail, err := a.GetDeviceDetail(dev.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(detail.Entities) == 0 {
		t.Fatal("expected mapped entities")
	}
	var tempTopic string
	for _, ent := range detail.Entities {
		if ent.Field == "temperature_F" {
			tempTopic = ent.Topic
		}
	}
	if tempTopic == "" {
		t.Fatal("temperature_F entity missing")
	}
	if !strings.HasPrefix(tempTopic, "homeassistant/sensor/Acurite-986-1R-12345/Acurite-986-1R-12345-") {
		t.Fatalf("discovery topic does not preserve legacy path: %q", tempTopic)
	}
	cfgMsg, ok := fake.last(tempTopic)
	if !ok || !cfgMsg.Retain {
		t.Fatalf("expected retained discovery config at %s", tempTopic)
	}
	var cfg map[string]any
	if err := json.Unmarshal([]byte(cfgMsg.Payload), &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg["state_topic"] != stateTopic {
		t.Fatalf("state_topic = %v, want %s", cfg["state_topic"], stateTopic)
	}
	if !strings.HasPrefix(cfg["unique_id"].(string), "Acurite-986-1R-12345-") {
		t.Fatalf("unique_id = %v", cfg["unique_id"])
	}
	if cfg["availability_topic"] != "rtl2hass/test/status" {
		t.Fatalf("availability_topic = %v", cfg["availability_topic"])
	}
	tpl, _ := cfg["value_template"].(string)
	if !strings.Contains(tpl, "value_json['temperature_F']") {
		t.Fatalf("value_template = %q", tpl)
	}
	devBlock := cfg["device"].(map[string]any)
	ids := devBlock["identifiers"].([]any)
	if len(ids) != 1 || ids[0] != "Acurite-986-1R-12345" {
		t.Fatalf("device identifiers = %v", ids)
	}
	if devBlock["manufacturer"] != "rtl_433" || devBlock["model"] != "Acurite-986" {
		t.Fatalf("device block = %v", devBlock)
	}

	// A second identical event only republishes state, not unchanged configs.
	beforeCfg := len(fake.find(tempTopic))
	updatePayload := `{"time":"2025-01-02 03:05:05","model":"Acurite-986","id":12345,"channel":"1R","battery_ok":1,"temperature_F":35.0,"status":0,"mic":"CRC"}`
	a.HandleEvent("rtl_433/host1/events", []byte(updatePayload))
	if got := len(fake.find(tempTopic)); got != beforeCfg {
		t.Fatalf("unchanged discovery config was republished (%d -> %d)", beforeCfg, got)
	}
	if st, _ := fake.last(stateTopic); st.Payload != updatePayload {
		t.Fatalf("state update not published: %+v", st)
	}

	// Disable: retained empty payload clears every discovery topic and state.
	if err := a.SetDeviceEnabled(dev.ID, false); err != nil {
		t.Fatal(err)
	}
	if m, ok := fake.last(tempTopic); !ok || m.Payload != "" || !m.Retain {
		t.Fatalf("discovery topic not cleared: %+v", m)
	}
	if m, ok := fake.last(stateTopic); !ok || m.Payload != "" || !m.Retain {
		t.Fatalf("state topic not cleared: %+v", m)
	}
	rows, err := a.Store().ListDiscoveryTopicsByDevice(dev.ID)
	if err != nil || len(rows) != 0 {
		t.Fatalf("discovery rows not removed: %v %v", rows, err)
	}

	// Events while disabled are recorded but not published.
	countBefore := len(fake.snapshot())
	a.HandleEvent("rtl_433/host1/events", []byte(updatePayload))
	if len(fake.snapshot()) != countBefore {
		t.Fatal("disabled device should not publish state")
	}

	// Re-enable republishes state and discovery.
	if err := a.SetDeviceEnabled(dev.ID, true); err != nil {
		t.Fatal(err)
	}
	if m, ok := fake.last(stateTopic); !ok || m.Payload != updatePayload || !m.Retain {
		t.Fatalf("state not republished on enable: %+v", m)
	}
	if m, ok := fake.last(tempTopic); !ok || m.Payload == "" || !m.Retain {
		t.Fatalf("discovery not republished on enable: %+v", m)
	}
}

func TestSourceMigrationPreservesDeviceAndEntityIdentity(t *testing.T) {
	a, fake := newTestApp(t)
	a.HandleEvent("rtl_433/host1/events", []byte(acuriteOld))
	discovered, _ := a.ListDiscoveredSources()
	oldSrc := discovered[0].Source
	dev, err := a.ExposeSource(oldSrc.SourceKey, "Freezer")
	if err != nil {
		t.Fatal(err)
	}
	stateTopic := a.StateTopic(dev.LogicalID)

	// Acurite-986 gets a new volatile id after a battery change.
	newPayload := `{"time":"2025-01-02 04:00:00","model":"Acurite-986","id":67890,"channel":"1R","battery_ok":1,"temperature_F":10.0,"status":0,"mic":"CRC"}`
	a.HandleEvent("rtl_433/host1/events", []byte(newPayload))
	discovered, _ = a.ListDiscoveredSources()
	if len(discovered) != 1 {
		t.Fatalf("expected new source to be discovered, got %d", len(discovered))
	}
	newSrc := discovered[0].Source
	if newSrc.SourceKey == oldSrc.SourceKey {
		t.Fatal("expected distinct source key for new id")
	}

	// Adopt the new source onto the logical device, retiring the old one.
	if err := a.AssignSource(newSrc.SourceKey, dev.ID, true); err != nil {
		t.Fatal(err)
	}
	reloaded, err := a.Store().GetDevice(dev.ID)
	if err != nil || reloaded == nil {
		t.Fatal(err)
	}
	if reloaded.LogicalID != dev.LogicalID || reloaded.HAObjectID != dev.HAObjectID {
		t.Fatalf("device identity changed during migration: %+v", reloaded)
	}
	if m, ok := fake.last(stateTopic); !ok || m.Payload != newPayload {
		t.Fatalf("new source state not published under stable topic: %+v", m)
	}

	sources, _ := a.Store().ListSourcesByDevice(dev.ID)
	if len(sources) != 2 {
		t.Fatalf("expected old and new sources in history, got %d", len(sources))
	}
	for _, src := range sources {
		if src.SourceKey == oldSrc.SourceKey && src.Active {
			t.Fatal("old source should be retired")
		}
		if src.SourceKey == newSrc.SourceKey && !src.Active {
			t.Fatal("new source should be active")
		}
	}

	// Retired source events must not overwrite state.
	countBefore := len(fake.find(stateTopic))
	a.HandleEvent("rtl_433/host1/events", []byte(acuriteOld))
	if got := len(fake.find(stateTopic)); got != countBefore {
		t.Fatal("retired source published state")
	}

	// New source events keep publishing under the original stable topic and
	// discovery identifiers.
	newer := strings.Replace(newPayload, "10.0", "11.0", 1)
	a.HandleEvent("rtl_433/host1/events", []byte(newer))
	if m, ok := fake.last(stateTopic); !ok || m.Payload != newer {
		t.Fatalf("new source event not published: %+v", m)
	}
	detail, err := a.GetDeviceDetail(dev.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, ent := range detail.Entities {
		if ent.UniqueID != "" && !strings.HasPrefix(ent.UniqueID, "Acurite-986-1R-12345-") {
			t.Fatalf("entity unique_id changed after migration: %+v", ent)
		}
	}
	if len(detail.Sources) != 2 {
		t.Fatalf("expected 2 sources in detail, got %d", len(detail.Sources))
	}
	if detail.ActiveSource == nil || detail.ActiveSource.Source.SourceKey != newSrc.SourceKey {
		t.Fatalf("wrong active source: %+v", detail.ActiveSource)
	}
}

func TestUpdateDeviceRepublishesDiscovery(t *testing.T) {
	a, fake := newTestApp(t)
	a.HandleEvent("rtl_433/host1/events", []byte(acuriteOld))
	discovered, _ := a.ListDiscoveredSources()
	dev, err := a.ExposeSource(discovered[0].Source.SourceKey, "")
	if err != nil {
		t.Fatal(err)
	}
	detail, err := a.GetDeviceDetail(dev.ID)
	if err != nil {
		t.Fatal(err)
	}
	var tempTopic string
	for _, ent := range detail.Entities {
		if ent.Field == "temperature_F" {
			tempTopic = ent.Topic
		}
	}
	if err := a.UpdateDevice(dev.ID, "Kitchen Freezer", "Acme", "Custom-986", "Kitchen"); err != nil {
		t.Fatal(err)
	}
	msg, ok := fake.last(tempTopic)
	if !ok {
		t.Fatal("expected discovery republish after update")
	}
	var cfg map[string]any
	if err := json.Unmarshal([]byte(msg.Payload), &cfg); err != nil {
		t.Fatal(err)
	}
	devBlock := cfg["device"].(map[string]any)
	if devBlock["name"] != "Kitchen Freezer" || devBlock["manufacturer"] != "Acme" || devBlock["model"] != "Custom-986" {
		t.Fatalf("device block not updated: %v", devBlock)
	}
}

func TestSecretKnockExtraMappings(t *testing.T) {
	a, fake := newTestApp(t)
	payload := `{"time":"2025-01-02 03:04:05","model":"Honeywell-ActivLink","id":"abc","secret_knock":1}`
	a.HandleEvent("rtl_433/host1/events", []byte(payload))
	discovered, _ := a.ListDiscoveredSources()
	if len(discovered) != 1 {
		t.Fatalf("expected 1 source, got %d", len(discovered))
	}
	dev, err := a.ExposeSource(discovered[0].Source.SourceKey, "")
	if err != nil {
		t.Fatal(err)
	}
	detail, err := a.GetDeviceDetail(dev.ID)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, ent := range detail.Entities {
		if ent.DeviceType == "device_automation" {
			count++
			msg, ok := fake.last(ent.Topic)
			if !ok {
				t.Fatalf("missing automation config %s", ent.Topic)
			}
			var cfg map[string]any
			if err := json.Unmarshal([]byte(msg.Payload), &cfg); err != nil {
				t.Fatal(err)
			}
			if cfg["topic"] != a.StateTopic(dev.LogicalID) || cfg["platform"] != "mqtt" {
				t.Fatalf("unexpected automation config: %v", cfg)
			}
		}
	}
	if count != 2 {
		t.Fatalf("expected 2 secret_knock device automations, got %d", count)
	}
}

func TestReceiverExtractionSeparatesSources(t *testing.T) {
	a, _ := newTestApp(t)
	a.HandleEvent("rtl_433/receiver-a/events", []byte(acuriteOld))
	a.HandleEvent("rtl_433/receiver-b/events", []byte(acuriteOld))
	discovered, err := a.ListDiscoveredSources()
	if err != nil {
		t.Fatal(err)
	}
	if len(discovered) != 2 {
		t.Fatalf("expected separate sources for two receivers, got %d", len(discovered))
	}
	if discovered[0].Receiver == discovered[1].Receiver {
		t.Fatal("receivers were not distinguished")
	}
}
