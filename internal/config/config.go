package config

import (
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/BurntSushi/toml"
)

type Config struct {
	Bridge  BridgeConfig  `toml:"bridge"`
	MQTT    MQTTConfig    `toml:"mqtt"`
	HA      HAConfig      `toml:"ha"`
	Storage StorageConfig `toml:"storage"`
	Web     WebConfig     `toml:"web"`
}

type BridgeConfig struct {
	// ID namespaces state and availability topics. It is slugified.
	ID                       string `toml:"id"`
	RepublishIntervalSeconds int    `toml:"republish_interval_seconds"`
	ExpireAfterSeconds       int    `toml:"expire_after_seconds"`
	ForceUpdate              bool   `toml:"force_update"`
	RetainState              bool   `toml:"retain_state"`
}

type MQTTConfig struct {
	Host         string `toml:"host"`
	Port         int    `toml:"port"`
	ClientID     string `toml:"client_id"`
	Username     string `toml:"username"`
	Password     string `toml:"password"`
	TLS          bool   `toml:"tls"`
	TLSInsecure  bool   `toml:"tls_insecure"`
	CACert       string `toml:"ca_cert"`
	Cert         string `toml:"cert"`
	Key          string `toml:"key"`
	RTL433Topic  string `toml:"rtl433_topic"`
	QoS          int    `toml:"qos"`
}

type HAConfig struct {
	DiscoveryPrefix string `toml:"discovery_prefix"`
	StatePrefix     string `toml:"state_prefix"`
	Availability    bool   `toml:"availability"`
}

type StorageConfig struct {
	Path string `toml:"path"`
}

type WebConfig struct {
	Listen string `toml:"listen"`
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil || h == "" {
		return "rtl2hass"
	}
	return h
}

func Default() Config {
	host := hostname()
	return Config{
		Bridge: BridgeConfig{
			ID:                       "default",
			RepublishIntervalSeconds: 600,
			RetainState:              true,
		},
		MQTT: MQTTConfig{
			Host:        "localhost",
			Port:        1883,
			ClientID:    "rtl2hass-" + host,
			RTL433Topic: "rtl_433/+/events",
			QoS:         1,
		},
		HA: HAConfig{
			DiscoveryPrefix: "homeassistant",
			StatePrefix:     "rtl2hass",
			Availability:    true,
		},
		Storage: StorageConfig{Path: "rtl2hass.db"},
		Web:     WebConfig{Listen: "127.0.0.1:8080"},
	}
}

// Load reads a TOML configuration file over defaults. An empty path returns
// the defaults. Credentials can also be supplied through RTL2HASS_MQTT_USERNAME
// and RTL2HASS_MQTT_PASSWORD.
func Load(path string) (Config, error) {
	cfg := Default()
	if path != "" {
		info, err := os.Stat(path)
		if err != nil {
			return cfg, fmt.Errorf("stat config %q: %w", path, err)
		}
		if info.IsDir() {
			return cfg, fmt.Errorf("config %q is a directory", path)
		}
		if _, err := toml.DecodeFile(path, &cfg); err != nil {
			return cfg, fmt.Errorf("decode config %q: %w", path, err)
		}
	}
	if v := os.Getenv("RTL2HASS_MQTT_USERNAME"); v != "" {
		cfg.MQTT.Username = v
	}
	if v := os.Getenv("RTL2HASS_MQTT_PASSWORD"); v != "" {
		cfg.MQTT.Password = v
	}
	if err := cfg.Validate(); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func (c Config) Validate() error {
	if strings.TrimSpace(c.MQTT.Host) == "" {
		return errors.New("mqtt.host must not be empty")
	}
	if c.MQTT.Port < 1 || c.MQTT.Port > 65535 {
		return fmt.Errorf("mqtt.port %d is out of range", c.MQTT.Port)
	}
	if c.MQTT.RTL433Topic == "" {
		return errors.New("mqtt.rtl433_topic must not be empty")
	}
	if c.MQTT.QoS < 0 || c.MQTT.QoS > 2 {
		return fmt.Errorf("mqtt.qos %d is out of range", c.MQTT.QoS)
	}
	if strings.TrimSpace(c.Bridge.ID) == "" {
		return errors.New("bridge.id must not be empty")
	}
	if strings.TrimSpace(c.HA.DiscoveryPrefix) == "" {
		return errors.New("ha.discovery_prefix must not be empty")
	}
	if strings.TrimSpace(c.HA.StatePrefix) == "" {
		return errors.New("ha.state_prefix must not be empty")
	}
	if strings.TrimSpace(c.Storage.Path) == "" {
		return errors.New("storage.path must not be empty")
	}
	if strings.TrimSpace(c.Web.Listen) == "" {
		return errors.New("web.listen must not be empty")
	}
	if c.Bridge.RepublishIntervalSeconds < 0 {
		return errors.New("bridge.republish_interval_seconds must not be negative")
	}
	if c.Bridge.ExpireAfterSeconds < 0 {
		return errors.New("bridge.expire_after_seconds must not be negative")
	}
	return nil
}
