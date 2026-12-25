package store

import (
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

type Device struct {
	ID           int64
	LogicalID    string
	HAObjectID   string
	Name         string
	Enabled      bool
	Manufacturer string
	Model        string
	Area         string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type Source struct {
	SourceKey       string
	Receiver        string
	IdentityJSON    string
	LegacyObjectID  string
	DeviceID        *int64
	Active          bool
	Ignored         bool
	FirstSeen       time.Time
	LastSeen        time.Time
	LastPayloadJSON string
	MessageCount    int64
}

type DiscoveryTopic struct {
	Topic      string
	DeviceID   int64
	Field      string
	ConfigJSON string
	UpdatedAt  time.Time
}

type Store struct {
	db *sql.DB
	mu sync.Mutex
}

const schema = `
CREATE TABLE IF NOT EXISTS devices (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    logical_id TEXT NOT NULL UNIQUE,
    ha_object_id TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL DEFAULT '',
    enabled INTEGER NOT NULL DEFAULT 0,
    manufacturer TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    area TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS sources (
    source_key TEXT PRIMARY KEY,
    receiver TEXT NOT NULL,
    identity_json TEXT NOT NULL,
    legacy_object_id TEXT NOT NULL,
    device_id INTEGER REFERENCES devices(id) ON DELETE SET NULL,
    active INTEGER NOT NULL DEFAULT 0,
    ignored INTEGER NOT NULL DEFAULT 0,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL,
    last_payload_json TEXT NOT NULL DEFAULT '',
    message_count INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_sources_device ON sources(device_id);
CREATE TABLE IF NOT EXISTS discovery_topics (
    topic TEXT PRIMARY KEY,
    device_id INTEGER NOT NULL REFERENCES devices(id) ON DELETE CASCADE,
    field TEXT NOT NULL,
    config_json TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_discovery_device ON discovery_topics(device_id);
`

func Open(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %q: %w", path, err)
	}
	// One connection keeps SQLite locking simple and serializes access; the
	// application is not write-heavy (a handful of event messages per second).
	db.SetMaxOpenConns(1)
	for _, pragma := range []string{
		"PRAGMA busy_timeout = 5000",
		"PRAGMA journal_mode = WAL",
		"PRAGMA foreign_keys = ON",
	} {
		if _, err := db.Exec(pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("%s: %w", pragma, err)
		}
	}
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create schema: %w", err)
	}
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

func toTS(t time.Time) int64 { return t.UTC().Unix() }
func fromTS(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.Unix(v, 0).UTC()
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

type scanner interface {
	Scan(dest ...any) error
}

func scanDevice(sc scanner) (*Device, error) {
	var d Device
	var enabled int
	var created, updated int64
	err := sc.Scan(&d.ID, &d.LogicalID, &d.HAObjectID, &d.Name, &enabled, &d.Manufacturer, &d.Model, &d.Area, &created, &updated)
	if err != nil {
		return nil, err
	}
	d.Enabled = enabled != 0
	d.CreatedAt = fromTS(created)
	d.UpdatedAt = fromTS(updated)
	return &d, nil
}

func scanSource(sc scanner) (*Source, error) {
	var src Source
	var deviceID sql.NullInt64
	var active, ignored int
	var first, last int64
	err := sc.Scan(&src.SourceKey, &src.Receiver, &src.IdentityJSON, &src.LegacyObjectID, &deviceID, &active, &ignored, &first, &last, &src.LastPayloadJSON, &src.MessageCount)
	if err != nil {
		return nil, err
	}
	if deviceID.Valid {
		id := deviceID.Int64
		src.DeviceID = &id
	}
	src.Active = active != 0
	src.Ignored = ignored != 0
	src.FirstSeen = fromTS(first)
	src.LastSeen = fromTS(last)
	return &src, nil
}

func (s *Store) GetDevice(id int64) (*Device, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.db.QueryRow(`SELECT id, logical_id, ha_object_id, name, enabled, manufacturer, model, area, created_at, updated_at FROM devices WHERE id = ?`, id)
	d, err := scanDevice(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return d, err
}

func (s *Store) GetDeviceByLogicalID(logicalID string) (*Device, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.db.QueryRow(`SELECT id, logical_id, ha_object_id, name, enabled, manufacturer, model, area, created_at, updated_at FROM devices WHERE logical_id = ?`, logicalID)
	d, err := scanDevice(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return d, err
}

func (s *Store) ListDevices() ([]Device, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT id, logical_id, ha_object_id, name, enabled, manufacturer, model, area, created_at, updated_at FROM devices ORDER BY enabled DESC, name COLLATE NOCASE, id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Device
	for rows.Next() {
		d, err := scanDevice(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *d)
	}
	return out, rows.Err()
}

func (s *Store) LogicalIDExists(logicalID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int
	err := s.db.QueryRow(`SELECT 1 FROM devices WHERE logical_id = ? LIMIT 1`, logicalID).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *Store) HAObjectIDExists(haObjectID string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int
	err := s.db.QueryRow(`SELECT 1 FROM devices WHERE ha_object_id = ? LIMIT 1`, haObjectID).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

func (s *Store) InsertDevice(d *Device) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := d.CreatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	d.CreatedAt = now
	if d.UpdatedAt.IsZero() {
		d.UpdatedAt = now
	}
	res, err := s.db.Exec(`INSERT INTO devices (logical_id, ha_object_id, name, enabled, manufacturer, model, area, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		d.LogicalID, d.HAObjectID, d.Name, boolInt(d.Enabled), d.Manufacturer, d.Model, d.Area, toTS(d.CreatedAt), toTS(d.UpdatedAt))
	if err != nil {
		return err
	}
	d.ID, err = res.LastInsertId()
	return err
}

func (s *Store) UpdateDevice(d *Device) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE devices SET name = ?, enabled = ?, manufacturer = ?, model = ?, area = ?, updated_at = ? WHERE id = ?`,
		d.Name, boolInt(d.Enabled), d.Manufacturer, d.Model, d.Area, toTS(d.UpdatedAt), d.ID)
	return err
}

func (s *Store) SetDeviceEnabled(id int64, enabled bool, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE devices SET enabled = ?, updated_at = ? WHERE id = ?`, boolInt(enabled), toTS(now), id)
	return err
}

func (s *Store) RecordObservation(sourceKey, receiver, identityJSON, legacyObjectID, payloadJSON string, now time.Time) (*Source, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	row := tx.QueryRow(`SELECT source_key, receiver, identity_json, legacy_object_id, device_id, active, ignored, first_seen, last_seen, last_payload_json, message_count FROM sources WHERE source_key = ?`, sourceKey)
	existing, err := scanSource(row)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.Exec(`INSERT INTO sources (source_key, receiver, identity_json, legacy_object_id, device_id, active, ignored, first_seen, last_seen, last_payload_json, message_count) VALUES (?, ?, ?, ?, NULL, 0, 0, ?, ?, ?, 1)`,
			sourceKey, receiver, identityJSON, legacyObjectID, toTS(now), toTS(now), payloadJSON)
		if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	} else {
		_ = existing
		_, err = tx.Exec(`UPDATE sources SET receiver = ?, identity_json = ?, legacy_object_id = ?, last_seen = ?, last_payload_json = ?, message_count = message_count + 1 WHERE source_key = ?`,
			receiver, identityJSON, legacyObjectID, toTS(now), payloadJSON, sourceKey)
		if err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return s.getSourceLocked(sourceKey)
}

func (s *Store) getSourceLocked(key string) (*Source, error) {
	row := s.db.QueryRow(`SELECT source_key, receiver, identity_json, legacy_object_id, device_id, active, ignored, first_seen, last_seen, last_payload_json, message_count FROM sources WHERE source_key = ?`, key)
	src, err := scanSource(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return src, err
}

func (s *Store) GetSource(key string) (*Source, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.getSourceLocked(key)
}

func (s *Store) ListSourcesByDevice(deviceID int64) ([]Source, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT source_key, receiver, identity_json, legacy_object_id, device_id, active, ignored, first_seen, last_seen, last_payload_json, message_count FROM sources WHERE device_id = ? ORDER BY active DESC, last_seen DESC`, deviceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Source
	for rows.Next() {
		src, err := scanSource(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *src)
	}
	return out, rows.Err()
}

func (s *Store) ListUnassignedSources(includeIgnored bool) ([]Source, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q := `SELECT source_key, receiver, identity_json, legacy_object_id, device_id, active, ignored, first_seen, last_seen, last_payload_json, message_count FROM sources WHERE device_id IS NULL`
	if !includeIgnored {
		q += ` AND ignored = 0`
	}
	q += ` ORDER BY last_seen DESC`
	rows, err := s.db.Query(q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Source
	for rows.Next() {
		src, err := scanSource(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *src)
	}
	return out, rows.Err()
}

func (s *Store) SetSourceIgnored(key string, ignored bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE sources SET ignored = ? WHERE source_key = ?`, boolInt(ignored), key)
	return err
}

func (s *Store) SetDeviceSourcesInactive(deviceID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE sources SET active = 0 WHERE device_id = ?`, deviceID)
	return err
}

func (s *Store) AssignSource(sourceKey string, deviceID int64, active bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE sources SET device_id = ?, active = ?, ignored = 0 WHERE source_key = ?`, deviceID, boolInt(active), sourceKey)
	return err
}

func (s *Store) SetSourceActive(sourceKey string, active bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`UPDATE sources SET active = ? WHERE source_key = ?`, boolInt(active), sourceKey)
	return err
}

func (s *Store) UpsertDiscoveryTopic(dt *DiscoveryTopic) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`INSERT INTO discovery_topics (topic, device_id, field, config_json, updated_at) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT(topic) DO UPDATE SET device_id = excluded.device_id, field = excluded.field, config_json = excluded.config_json, updated_at = excluded.updated_at`,
		dt.Topic, dt.DeviceID, dt.Field, dt.ConfigJSON, toTS(dt.UpdatedAt))
	return err
}

func scanDiscovery(sc scanner) (*DiscoveryTopic, error) {
	var dt DiscoveryTopic
	var updated int64
	err := sc.Scan(&dt.Topic, &dt.DeviceID, &dt.Field, &dt.ConfigJSON, &updated)
	if err != nil {
		return nil, err
	}
	dt.UpdatedAt = fromTS(updated)
	return &dt, nil
}

func (s *Store) GetDiscoveryTopic(topic string) (*DiscoveryTopic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row := s.db.QueryRow(`SELECT topic, device_id, field, config_json, updated_at FROM discovery_topics WHERE topic = ?`, topic)
	dt, err := scanDiscovery(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return dt, err
}

func (s *Store) ListDiscoveryTopicsByDevice(deviceID int64) ([]DiscoveryTopic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT topic, device_id, field, config_json, updated_at FROM discovery_topics WHERE device_id = ? ORDER BY topic`, deviceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DiscoveryTopic
	for rows.Next() {
		dt, err := scanDiscovery(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *dt)
	}
	return out, rows.Err()
}

func (s *Store) ListAllDiscoveryTopics() ([]DiscoveryTopic, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.Query(`SELECT topic, device_id, field, config_json, updated_at FROM discovery_topics ORDER BY topic`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DiscoveryTopic
	for rows.Next() {
		dt, err := scanDiscovery(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *dt)
	}
	return out, rows.Err()
}

func (s *Store) DeleteDiscoveryTopic(topic string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`DELETE FROM discovery_topics WHERE topic = ?`, topic)
	return err
}

func (s *Store) DeleteDevice(deviceID int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.Exec(`DELETE FROM devices WHERE id = ?`, deviceID)
	return err
}
