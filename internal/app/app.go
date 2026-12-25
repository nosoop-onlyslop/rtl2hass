package app

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nosoop-onlyslop/rtl2hass/internal/config"
	"github.com/nosoop-onlyslop/rtl2hass/internal/identity"
	"github.com/nosoop-onlyslop/rtl2hass/internal/mappings"
	"github.com/nosoop-onlyslop/rtl2hass/internal/store"
)

var ErrNotFound = errors.New("not found")

type Publisher interface {
	Publish(topic string, payload []byte, retain bool) error
}

type App struct {
	cfg   config.Config
	store *store.Store
	maps  *mappings.Bundle
	log   *slog.Logger
	now   func() time.Time

	pubMu sync.RWMutex
	pub   Publisher
	mu    sync.Mutex

	mqttConnected atomic.Bool
}

func New(cfg config.Config, st *store.Store, maps *mappings.Bundle, log *slog.Logger) *App {
	if log == nil {
		log = slog.Default()
	}
	cfg.Bridge.ID = identity.Slugify(cfg.Bridge.ID)
	return &App{cfg: cfg, store: st, maps: maps, log: log, now: time.Now}
}

func (a *App) SetPublisher(p Publisher) {
	a.pubMu.Lock()
	a.pub = p
	a.pubMu.Unlock()
}

func (a *App) getPublisher() Publisher {
	a.pubMu.RLock()
	defer a.pubMu.RUnlock()
	return a.pub
}

func (a *App) Config() config.Config { return a.cfg }
func (a *App) Store() *store.Store   { return a.store }
func (a *App) Mappings() *mappings.Bundle { return a.maps }

func (a *App) SetMQTTConnected(v bool) { a.mqttConnected.Store(v) }
func (a *App) MQTTConnected() bool     { return a.mqttConnected.Load() }

func (a *App) StateTopic(logicalID string) string {
	return fmt.Sprintf("%s/%s/devices/%s/state", a.cfg.HA.StatePrefix, a.cfg.Bridge.ID, logicalID)
}

func (a *App) AvailabilityTopic() string {
	return fmt.Sprintf("%s/%s/status", a.cfg.HA.StatePrefix, a.cfg.Bridge.ID)
}

func (a *App) PublishAvailability(online bool) {
	if !a.cfg.HA.Availability {
		return
	}
	payload := []byte("offline")
	if online {
		payload = []byte("online")
	}
	pub := a.getPublisher()
	if pub == nil {
		return
	}
	if err := pub.Publish(a.AvailabilityTopic(), payload, true); err != nil {
		a.log.Warn("publish availability failed", "online", online, "err", err)
	}
}

func decodeJSONPayload(data []byte) (map[string]any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	if m == nil {
		return nil, errors.New("payload is not a JSON object")
	}
	return m, nil
}

func marshalConfigJSON(v any) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "{}"
	}
	return strings.TrimSpace(buf.String())
}

func prettyJSON(s string) string {
	if s == "" {
		return ""
	}
	var buf bytes.Buffer
	if err := json.Indent(&buf, []byte(s), "", "  "); err != nil {
		return s
	}
	return buf.String()
}

func (a *App) publishLocked(topic string, payload []byte, retain bool) bool {
	pub := a.getPublisher()
	if pub == nil {
		return false
	}
	if err := pub.Publish(topic, payload, retain); err != nil {
		a.log.Warn("mqtt publish failed", "topic", topic, "err", err)
		return false
	}
	return true
}

// HandleEvent processes one rtl_433 JSON event received on an MQTT topic.
func (a *App) HandleEvent(topic string, payload []byte) {
	data, err := decodeJSONPayload(payload)
	if err != nil {
		a.log.Debug("ignoring non-JSON rtl_433 message", "topic", topic, "err", err)
		return
	}
	if identity.StringValue(data["model"]) == "" {
		a.log.Debug("ignoring rtl_433 event without model", "topic", topic)
		return
	}
	receiver := identity.ReceiverFromTopic(a.cfg.MQTT.RTL433Topic, topic)
	id := identity.FromData(receiver, data)
	key := identity.SourceKey(id)
	legacyID := identity.LegacyObjectID(id)

	a.mu.Lock()
	defer a.mu.Unlock()

	now := a.now()
	src, err := a.store.RecordObservation(key, receiver, id.CanonicalJSON(), legacyID, string(payload), now)
	if err != nil {
		a.log.Error("record observation failed", "err", err)
		return
	}
	if src.DeviceID == nil || !src.Active {
		return
	}
	dev, err := a.store.GetDevice(*src.DeviceID)
	if err != nil || dev == nil {
		if err != nil {
			a.log.Error("load device failed", "err", err)
		}
		return
	}
	if !dev.Enabled {
		return
	}
	a.publishEventLocked(dev, data, payload, now)
}

func (a *App) publishEventLocked(dev *store.Device, data map[string]any, payload []byte, now time.Time) {
	cp := append([]byte(nil), payload...)
	a.publishLocked(a.StateTopic(dev.LogicalID), cp, a.cfg.Bridge.RetainState)
	a.ensureDiscoveryLocked(dev, data, now, false)
}

func (a *App) stateTopicForDevice(dev *store.Device) string {
	return a.StateTopic(dev.LogicalID)
}

func (a *App) discoveryTopicFor(dev *store.Device, field string, def mappings.MappingDef) string {
	objectName := dev.HAObjectID + "-" + def.ObjectSuffix
	return fmt.Sprintf("%s/%s/%s/%s/config", a.cfg.HA.DiscoveryPrefix, def.DeviceType, dev.HAObjectID, objectName)
}

func (a *App) buildDiscoveryConfig(dev *store.Device, field string, def mappings.MappingDef) map[string]any {
	config := mappings.CloneConfig(def.Config)
	stateTopic := a.stateTopicForDevice(dev)

	if def.DeviceType == "device_automation" {
		config["topic"] = stateTopic
		config["platform"] = "mqtt"
		return config
	}

	if name, ok := config["name"]; !ok || name == "" {
		config["name"] = field
	}
	config["state_topic"] = stateTopic
	config["unique_id"] = dev.HAObjectID + "-" + def.ObjectSuffix
	if a.cfg.HA.Availability {
		config["availability_topic"] = a.AvailabilityTopic()
		config["payload_available"] = "online"
		config["payload_not_available"] = "offline"
	}
	if a.cfg.Bridge.ExpireAfterSeconds > 0 {
		config["expire_after"] = a.cfg.Bridge.ExpireAfterSeconds
	}
	if a.cfg.Bridge.ForceUpdate {
		config["force_update"] = "true"
	}

	name := dev.Name
	if name == "" {
		name = dev.HAObjectID
	}
	manufacturer := dev.Manufacturer
	if manufacturer == "" {
		manufacturer = "rtl_433"
	}
	model := dev.Model
	if model == "" {
		model = "rtl_433"
	}
	config["device"] = map[string]any{
		"identifiers":  []string{dev.HAObjectID},
		"name":         name,
		"model":        model,
		"manufacturer": manufacturer,
	}
	return config
}

func (a *App) ensureDiscoveryLocked(dev *store.Device, data map[string]any, now time.Time, force bool) {
	for _, ent := range a.maps.EntitiesFor(data) {
		a.ensureEntityDiscoveryLocked(dev, ent.Field, ent.Mapping, now, force)
	}
}

func (a *App) ensureEntityDiscoveryLocked(dev *store.Device, field string, def mappings.MappingDef, now time.Time, force bool) {
	topic := a.discoveryTopicFor(dev, field, def)
	config := a.buildDiscoveryConfig(dev, field, def)
	configJSON := marshalConfigJSON(config)

	if !force {
		existing, err := a.store.GetDiscoveryTopic(topic)
		if err != nil {
			a.log.Error("load discovery topic failed", "topic", topic, "err", err)
			return
		}
		if existing != nil && existing.ConfigJSON == configJSON && existing.DeviceID == dev.ID {
			return
		}
	}
	if !a.publishLocked(topic, []byte(configJSON), true) {
		return
	}
	if err := a.store.UpsertDiscoveryTopic(&store.DiscoveryTopic{
		Topic: topic, DeviceID: dev.ID, Field: field, ConfigJSON: configJSON, UpdatedAt: now,
	}); err != nil {
		a.log.Error("store discovery topic failed", "topic", topic, "err", err)
	}
}

func (a *App) activeSourceLocked(deviceID int64) (*store.Source, error) {
	sources, err := a.store.ListSourcesByDevice(deviceID)
	if err != nil {
		return nil, err
	}
	for i := range sources {
		if sources[i].Active {
			return &sources[i], nil
		}
	}
	return nil, nil
}

// reconcileDeviceLocked republishes state and discovery config for a device.
// It is also used after renames and on MQTT reconnects.
func (a *App) reconcileDeviceLocked(dev *store.Device, forceDiscovery bool) {
	if !dev.Enabled {
		a.clearDeviceDiscoveryLocked(dev)
		return
	}
	now := a.now()
	fields := map[string]bool{}

	rows, err := a.store.ListDiscoveryTopicsByDevice(dev.ID)
	if err != nil {
		a.log.Error("list discovery topics failed", "device", dev.LogicalID, "err", err)
	} else {
		for _, row := range rows {
			if row.Field != "" {
				fields[row.Field] = true
			}
		}
	}

	src, err := a.activeSourceLocked(dev.ID)
	if err != nil {
		a.log.Error("list device sources failed", "device", dev.LogicalID, "err", err)
	}
	if src != nil && src.LastPayloadJSON != "" {
		data, err := decodeJSONPayload([]byte(src.LastPayloadJSON))
		if err == nil {
			a.publishLocked(a.StateTopic(dev.LogicalID), []byte(src.LastPayloadJSON), a.cfg.Bridge.RetainState)
			for _, ent := range a.maps.EntitiesFor(data) {
				fields[ent.Field] = true
			}
		}
	}

	fieldNames := make([]string, 0, len(fields))
	for f := range fields {
		fieldNames = append(fieldNames, f)
	}
	sort.Strings(fieldNames)
	for _, field := range fieldNames {
		for _, def := range a.maps.EntitiesForField(field) {
			a.ensureEntityDiscoveryLocked(dev, field, def.Mapping, now, forceDiscovery)
		}
	}
}

func (a *App) clearDeviceDiscoveryLocked(dev *store.Device) {
	rows, err := a.store.ListDiscoveryTopicsByDevice(dev.ID)
	if err != nil {
		a.log.Error("list discovery topics failed", "device", dev.LogicalID, "err", err)
		return
	}
	for _, row := range rows {
		if a.publishLocked(row.Topic, []byte{}, true) {
			if err := a.store.DeleteDiscoveryTopic(row.Topic); err != nil {
				a.log.Error("delete discovery topic failed", "topic", row.Topic, "err", err)
			}
		}
	}
	// Clear retained state as well. Not fatal if it was never published.
	a.publishLocked(a.stateTopicForDevice(dev), []byte{}, true)
}

func (a *App) uniqueLogicalIDLocked(base string) (string, error) {
	base = identity.Slugify(base)
	for i := 1; i < 1000; i++ {
		candidate := base
		if i > 1 {
			candidate = fmt.Sprintf("%s-%d", base, i)
		}
		exists, err := a.store.LogicalIDExists(candidate)
		if err != nil {
			return "", err
		}
		if !exists {
			return candidate, nil
		}
	}
	return "", errors.New("could not allocate unique logical id")
}

func (a *App) uniqueHAObjectIDLocked(base, sourceKey string) (string, error) {
	if base == "" {
		base = identity.Slugify(sourceKey)
	}
	for i := 1; i < 1000; i++ {
		candidate := base
		if i > 1 {
			suffix := sourceKey
			if len(suffix) > 6 {
				suffix = suffix[:6]
			}
			candidate = fmt.Sprintf("%s-%s", base, suffix)
			if i > 2 {
				candidate = fmt.Sprintf("%s-%s-%d", base, suffix, i)
			}
		}
		exists, err := a.store.HAObjectIDExists(candidate)
		if err != nil {
			return "", err
		}
		if !exists {
			return candidate, nil
		}
	}
	return "", errors.New("could not allocate unique HA object id")
}

// ReconcileAll brings the broker back in sync with the database. Used on MQTT
// connect and periodically (like the legacy script's 10 minute republish).
func (a *App) ReconcileAll() {
	a.mu.Lock()
	defer a.mu.Unlock()

	devices, err := a.store.ListDevices()
	if err != nil {
		a.log.Error("list devices failed", "err", err)
		return
	}
	known := make(map[int64]*store.Device, len(devices))
	for i := range devices {
		d := devices[i]
		known[d.ID] = &d
	}

	// Clean up rows belonging to disabled or deleted devices first.
	allTopics, err := a.store.ListAllDiscoveryTopics()
	if err == nil {
		for _, row := range allTopics {
			dev := known[row.DeviceID]
			if dev == nil || !dev.Enabled {
				if a.publishLocked(row.Topic, []byte{}, true) {
					_ = a.store.DeleteDiscoveryTopic(row.Topic)
				}
			}
		}
	}

	for i := range devices {
		dev := &devices[i]
		if dev.Enabled {
			a.reconcileDeviceLocked(dev, true)
		} else {
			a.clearDeviceDiscoveryLocked(dev)
		}
	}
}

// --- Web/service operations -------------------------------------------------

type DeviceSummary struct {
	Device        store.Device
	ActiveSource  *SourceSummary
	Sources       []SourceSummary
	LastSeen      time.Time
	MappedFields  []string
	UnknownFields []string
}

type SourceSummary struct {
	Source        store.Source
	Identity      identity.Identity
	Label         string
	Receiver      string
	FirstSeen     time.Time
	LastSeen      time.Time
	Messages      int64
	MappedFields  []string
	UnknownFields []string
	LatestPayload string
	PrettyPayload string
	HasPayload    bool
}

type EntityInfo struct {
	Field        string
	DeviceType   string
	ObjectSuffix string
	Name         string
	Topic        string
	UniqueID     string
}

type DeviceDetail struct {
	Device            store.Device
	Sources           []SourceSummary
	ActiveSource      *SourceSummary
	Unassigned        []SourceSummary
	StateTopic        string
	AvailabilityTopic string
	Entities          []EntityInfo
	LatestPayload     string
	PrettyPayload     string
}

type Dashboard struct {
	BridgeID      string
	MQTTConnected bool
	Devices       []DeviceSummary
	Discovered    []SourceSummary
}

func (a *App) summarizeSourceLocked(src store.Source) SourceSummary {
	var id identity.Identity
	if err := json.Unmarshal([]byte(src.IdentityJSON), &id); err != nil {
		id = identity.Identity{Receiver: src.Receiver}
	}
	sum := SourceSummary{
		Source:        src,
		Identity:      id,
		Label:         id.Label(),
		Receiver:      src.Receiver,
		FirstSeen:     src.FirstSeen,
		LastSeen:      src.LastSeen,
		Messages:      src.MessageCount,
		LatestPayload: src.LastPayloadJSON,
		PrettyPayload: prettyJSON(src.LastPayloadJSON),
		HasPayload:    src.LastPayloadJSON != "",
	}
	if data, err := decodeJSONPayload([]byte(src.LastPayloadJSON)); err == nil {
		keys := make([]string, 0, len(data))
		for k := range data {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if len(a.maps.EntitiesForField(k)) > 0 {
				sum.MappedFields = append(sum.MappedFields, k)
				continue
			}
			if a.maps.IsSkip(k) {
				continue
			}
			sum.UnknownFields = append(sum.UnknownFields, k)
		}
	}
	return sum
}

func (a *App) ListDevices() ([]DeviceSummary, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	devices, err := a.store.ListDevices()
	if err != nil {
		return nil, err
	}
	out := make([]DeviceSummary, 0, len(devices))
	for _, dev := range devices {
		srcs, err := a.store.ListSourcesByDevice(dev.ID)
		if err != nil {
			return nil, err
		}
		sum := DeviceSummary{Device: dev}
		for _, src := range srcs {
			ss := a.summarizeSourceLocked(src)
			sum.Sources = append(sum.Sources, ss)
			if src.Active && sum.ActiveSource == nil {
				c := ss
				sum.ActiveSource = &c
			}
			if src.LastSeen.After(sum.LastSeen) {
				sum.LastSeen = src.LastSeen
			}
		}
		if sum.ActiveSource != nil {
			sum.MappedFields = sum.ActiveSource.MappedFields
			sum.UnknownFields = sum.ActiveSource.UnknownFields
		}
		out = append(out, sum)
	}
	return out, nil
}

func (a *App) ListDiscoveredSources() ([]SourceSummary, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	srcs, err := a.store.ListUnassignedSources(false)
	if err != nil {
		return nil, err
	}
	out := make([]SourceSummary, 0, len(srcs))
	for _, src := range srcs {
		out = append(out, a.summarizeSourceLocked(src))
	}
	return out, nil
}

func (a *App) DashboardData() (*Dashboard, error) {
	deviceSummaries, err := a.ListDevices()
	if err != nil {
		return nil, err
	}
	discovered, err := a.ListDiscoveredSources()
	if err != nil {
		return nil, err
	}
	return &Dashboard{
		BridgeID:      a.cfg.Bridge.ID,
		MQTTConnected: a.MQTTConnected(),
		Devices:       deviceSummaries,
		Discovered:    discovered,
	}, nil
}

func (a *App) GetDeviceDetail(deviceID int64) (*DeviceDetail, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	dev, err := a.store.GetDevice(deviceID)
	if err != nil {
		return nil, err
	}
	if dev == nil {
		return nil, ErrNotFound
	}
	out := &DeviceDetail{
		Device:            *dev,
		StateTopic:        a.stateTopicForDevice(dev),
		AvailabilityTopic: a.AvailabilityTopic(),
	}
	srcs, err := a.store.ListSourcesByDevice(deviceID)
	if err != nil {
		return nil, err
	}
	for _, src := range srcs {
		ss := a.summarizeSourceLocked(src)
		out.Sources = append(out.Sources, ss)
		if src.Active && out.ActiveSource == nil {
			c := ss
			out.ActiveSource = &c
		}
	}
	unassigned, err := a.store.ListUnassignedSources(false)
	if err != nil {
		return nil, err
	}
	for _, src := range unassigned {
		out.Unassigned = append(out.Unassigned, a.summarizeSourceLocked(src))
	}
	// Put likely migration candidates (same model, then same channel) first.
	activeChannel := ""
	if out.ActiveSource != nil {
		activeChannel = out.ActiveSource.Identity.Channel
	}
	score := func(s SourceSummary) int {
		n := 0
		if identity.Sanitize(s.Identity.Model) == dev.Model || s.Identity.Model == dev.Model {
			n += 2
		}
		if activeChannel != "" && s.Identity.Channel == activeChannel {
			n++
		}
		return n
	}
	sort.SliceStable(out.Unassigned, func(i, j int) bool {
		si, sj := score(out.Unassigned[i]), score(out.Unassigned[j])
		if si != sj {
			return si > sj
		}
		return out.Unassigned[i].LastSeen.After(out.Unassigned[j].LastSeen)
	})

	if out.ActiveSource != nil {
		out.LatestPayload = out.ActiveSource.LatestPayload
		out.PrettyPayload = out.ActiveSource.PrettyPayload
	}

	// Build entity list from discovery rows and the active payload.
	fieldSet := map[string]bool{}
	rows, err := a.store.ListDiscoveryTopicsByDevice(deviceID)
	if err == nil {
		for _, row := range rows {
			fieldSet[row.Field] = true
		}
	}
	if out.ActiveSource != nil {
		for _, f := range out.ActiveSource.MappedFields {
			fieldSet[f] = true
		}
	}
	fields := make([]string, 0, len(fieldSet))
	for f := range fieldSet {
		if f != "" {
			fields = append(fields, f)
		}
	}
	sort.Strings(fields)
	seenTopics := map[string]bool{}
	for _, field := range fields {
		for _, ent := range a.maps.EntitiesForField(field) {
			topic := a.discoveryTopicFor(dev, field, ent.Mapping)
			if seenTopics[topic] {
				continue
			}
			seenTopics[topic] = true
			name := field
			if n, ok := ent.Mapping.Config["name"]; ok && n != nil && n != "" {
				name = fmt.Sprint(n)
			}
			uniqueID := ""
			if ent.Mapping.DeviceType != "device_automation" {
				uniqueID = dev.HAObjectID + "-" + ent.Mapping.ObjectSuffix
			}
			out.Entities = append(out.Entities, EntityInfo{
				Field:        field,
				DeviceType:   ent.Mapping.DeviceType,
				ObjectSuffix: ent.Mapping.ObjectSuffix,
				Name:         name,
				Topic:        topic,
				UniqueID:     uniqueID,
			})
		}
	}
	return out, nil
}

func (a *App) ExposeSource(sourceKey, name string) (*store.Device, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	src, err := a.store.GetSource(sourceKey)
	if err != nil {
		return nil, err
	}
	if src == nil {
		return nil, ErrNotFound
	}
	if src.DeviceID != nil {
		return nil, errors.New("source is already assigned to a device")
	}
	var id identity.Identity
	if err := json.Unmarshal([]byte(src.IdentityJSON), &id); err != nil {
		return nil, fmt.Errorf("decode source identity: %w", err)
	}
	now := a.now()
	haObjectID, err := a.uniqueHAObjectIDLocked(src.LegacyObjectID, src.SourceKey)
	if err != nil {
		return nil, err
	}
	logicalID, err := a.uniqueLogicalIDLocked(haObjectID)
	if err != nil {
		return nil, err
	}
	displayName := strings.TrimSpace(name)
	if displayName == "" {
		displayName = haObjectID
	}
	dev := &store.Device{
		LogicalID:    logicalID,
		HAObjectID:   haObjectID,
		Name:         displayName,
		Enabled:      true,
		Manufacturer: "rtl_433",
		Model:        identity.Sanitize(id.Model),
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	if err := a.store.InsertDevice(dev); err != nil {
		return nil, err
	}
	if err := a.store.AssignSource(sourceKey, dev.ID, true); err != nil {
		return nil, err
	}
	src.DeviceID = &dev.ID
	src.Active = true
	if src.LastPayloadJSON != "" {
		if data, err := decodeJSONPayload([]byte(src.LastPayloadJSON)); err == nil {
			a.publishEventLocked(dev, data, []byte(src.LastPayloadJSON), now)
		}
	}
	return dev, nil
}

func (a *App) AssignSource(sourceKey string, deviceID int64, retireExisting bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	src, err := a.store.GetSource(sourceKey)
	if err != nil {
		return err
	}
	if src == nil {
		return ErrNotFound
	}
	dev, err := a.store.GetDevice(deviceID)
	if err != nil {
		return err
	}
	if dev == nil {
		return ErrNotFound
	}
	if src.DeviceID != nil && *src.DeviceID != deviceID {
		return errors.New("source is already assigned to another device")
	}
	if retireExisting {
		if err := a.store.SetDeviceSourcesInactive(deviceID); err != nil {
			return err
		}
	}
	if err := a.store.AssignSource(sourceKey, deviceID, true); err != nil {
		return err
	}
	// If the source has a model and the device has no useful model, adopt it.
	if dev.Model == "" {
		var id identity.Identity
		if err := json.Unmarshal([]byte(src.IdentityJSON), &id); err == nil && id.Model != "" {
			dev.Model = identity.Sanitize(id.Model)
			dev.UpdatedAt = a.now()
			_ = a.store.UpdateDevice(dev)
		}
	}
	if dev.Enabled && src.LastPayloadJSON != "" {
		if data, err := decodeJSONPayload([]byte(src.LastPayloadJSON)); err == nil {
			a.publishEventLocked(dev, data, []byte(src.LastPayloadJSON), a.now())
		}
	}
	return nil
}

func (a *App) SetActiveSource(deviceID int64, sourceKey string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	src, err := a.store.GetSource(sourceKey)
	if err != nil {
		return err
	}
	if src == nil {
		return ErrNotFound
	}
	if src.DeviceID == nil || *src.DeviceID != deviceID {
		return errors.New("source does not belong to this device")
	}
	if err := a.store.SetDeviceSourcesInactive(deviceID); err != nil {
		return err
	}
	if err := a.store.SetSourceActive(sourceKey, true); err != nil {
		return err
	}
	dev, err := a.store.GetDevice(deviceID)
	if err != nil {
		return err
	}
	if dev == nil {
		return ErrNotFound
	}
	if dev.Enabled && src.LastPayloadJSON != "" {
		if data, err := decodeJSONPayload([]byte(src.LastPayloadJSON)); err == nil {
			a.publishEventLocked(dev, data, []byte(src.LastPayloadJSON), a.now())
		}
	}
	return nil
}

func (a *App) SetDeviceEnabled(deviceID int64, enabled bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	dev, err := a.store.GetDevice(deviceID)
	if err != nil {
		return err
	}
	if dev == nil {
		return ErrNotFound
	}
	if dev.Enabled == enabled {
		return nil
	}
	now := a.now()
	dev.Enabled = enabled
	dev.UpdatedAt = now
	if err := a.store.UpdateDevice(dev); err != nil {
		return err
	}
	if enabled {
		a.reconcileDeviceLocked(dev, true)
	} else {
		a.clearDeviceDiscoveryLocked(dev)
	}
	return nil
}

func (a *App) UpdateDevice(deviceID int64, name, manufacturer, model, area string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	dev, err := a.store.GetDevice(deviceID)
	if err != nil {
		return err
	}
	if dev == nil {
		return ErrNotFound
	}
	dev.Name = strings.TrimSpace(name)
	dev.Manufacturer = strings.TrimSpace(manufacturer)
	dev.Model = strings.TrimSpace(model)
	dev.Area = strings.TrimSpace(area)
	dev.UpdatedAt = a.now()
	if err := a.store.UpdateDevice(dev); err != nil {
		return err
	}
	if dev.Enabled {
		a.reconcileDeviceLocked(dev, true)
	}
	return nil
}

func (a *App) SetSourceIgnored(sourceKey string, ignored bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.store.SetSourceIgnored(sourceKey, ignored)
}
