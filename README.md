> [!NOTE]
>
> Human foreword:
>
> This is intended as a successor for the example `rtl_433_mqtt_hass.py` script provided by
> `rtl_433`.  The primary differentiator is that this service holds state of which devices
> should be exposed to Home Assistant over MQTT, configured using a web interface.
>
> I've been wanting to onboard more devices but found the existing script to be tedious, and
> since they filter solely by IDs, could lead to unexpected additions of other devices.
>
> Obligatory screenshot:
>
> <img width="464" height="639" alt="image" src="https://github.com/user-attachments/assets/b6e31016-a5f6-4e13-b9e5-5ff69819d7cc" />

# rtl2hass

A small daemon that subscribes to [rtl_433](https://github.com/merbanan/rtl_433) MQTT events, maintains a registry of devices it has seen, and republishes selected devices for Home Assistant MQTT discovery.

Each logical device gets one stable JSON state topic and retained Home Assistant discovery configs. Devices are opt-in: newly observed rtl_433 sources appear in the web UI as **discovered** until you expose them.

## Features

- Web UI listing logical devices and newly discovered rtl_433 sources, with enable/disable toggles.
- Single JSON state topic per logical device (`rtl2hass/<bridge>/devices/<logical>/state`).
- Home Assistant MQTT discovery using the mapping table from rtl_433 25.02's `rtl_433_mqtt_hass.py`.
- Existing Home Assistant entities from `rtl_433_mqtt_hass.py` keep the same discovery topic, `unique_id`, and device identifiers when exposed here.
- Source migration: attach a newly discovered source to an existing logical device (e.g. an Acurite-986 after a battery change changes its volatile ID) without changing the HA device, entities, or state topic.
- Multiple receivers are supported by including the receiver segment from the subscribed topic in each source identity.
- Retained discovery configs are reconciled on startup/reconnect and periodically.
- Single static Go binary, SQLite storage, no CGO.

## Build

Requires Go 1.22+.

```sh
go build -o rtl2hass ./cmd/rtl2hass
```

or

```sh
make build
```

Run tests with `go test ./...` or `make test`.

## rtl_433 setup

rtl_433 must publish its JSON events. The default MQTT output does this, and the bridge subscribes to `rtl_433/+/events` by default.

```ini
# /etc/rtl_433/rtl_433.conf example
output mqtt://localhost:1883,user=rtl433,pass=secret,retain=1
report_meta time:iso:usec:utc
convert si
```

Using SI units (`-C si`) and the default topic structure is recommended, matching the upstream Home Assistant bridge example.

## Configuration

Copy `config.example.toml` to `/etc/rtl2hass/config.toml` and edit as needed. Defaults are used for omitted fields. MQTT username/password can be provided through the config file or the `RTL2HASS_MQTT_USERNAME` and `RTL2HASS_MQTT_PASSWORD` environment variables (the environment variables override the file).

Minimal example:

```toml
[bridge]
id = "home"
retain_state = true

[mqtt]
host = "localhost"
port = 1883
username = "rtl2hass"
password = "change-me"
rtl433_topic = "rtl_433/+/events"

[ha]
discovery_prefix = "homeassistant"
state_prefix = "rtl2hass"

[storage]
path = "/var/lib/rtl2hass/rtl2hass.db"

[web]
listen = "0.0.0.0:8080"
```

Notable options:

| Option | Default | Description |
| --- | --- | --- |
| `bridge.id` | `default` | Namespace for state/availability topics; slugified. |
| `bridge.republish_interval_seconds` | `600` | Periodic re-publish of retained discovery/state (0 disables). |
| `bridge.expire_after_seconds` | `0` | Optional Home Assistant `expire_after` for entities. |
| `bridge.force_update` | `false` | Add `force_update = "true"` to entity configs. |
| `bridge.retain_state` | `true` | Retain published JSON state messages. |
| `mqtt.tls` / `mqtt.ca_cert` / `mqtt.cert` / `mqtt.key` | `false` / empty | Optional TLS and client certificates. |
| `mqtt.tls_insecure` | `false` | Skip TLS certificate verification (testing only). |
| `mqtt.rtl433_topic` | `rtl_433/+/events` | rtl_433 event topic pattern. |
| `ha.availability` | `true` | Publish a bridge availability topic and include it in entity configs. |
| `web.listen` | `127.0.0.1:8080` | HTTP listen address. |

Command-line flags: `-config path`, `-listen addr`, `-db path`, `-debug`, `-version`.

## Install on Debian with systemd

```sh
sudo useradd --system --home /var/lib/rtl2hass --shell /usr/sbin/nologin rtl2hass
sudo install -d -o rtl2hass -g rtl2hass /etc/rtl2hass
sudo install -m 0640 -o root -g rtl2hass config.example.toml /etc/rtl2hass/config.toml
sudo install -m 0755 rtl2hass /usr/local/bin/rtl2hass
sudo install -m 0644 contrib/rtl2hass.service /etc/systemd/system/rtl2hass.service
sudo systemctl daemon-reload
sudo systemctl enable --now rtl2hass
```

Edit `/etc/rtl2hass/config.toml` first and set `web.listen` if you want to reach the UI from another LAN machine (e.g. `0.0.0.0:8080`). The web server has no authentication and is intended for trusted LANs only.

Logs go to the journal (`journalctl -u rtl2hass -f`).

## MQTT topics

For a bridge id `home` and logical device id `acurite-986-1r-12345`:

- State: `rtl2hass/home/devices/acurite-986-1r-12345/state` (JSON object from the rtl_433 event)
- Availability: `rtl2hass/home/status` (`online` / `offline`, retained, with MQTT LWT)
- HA discovery: `homeassistant/<component>/<ha_object_id>/<ha_object_id>-<suffix>/config`

The `<ha_object_id>` is calculated with the same token order as `rtl_433_mqtt_hass.py`'s default `devices[/type][/model][/subtype][/channel][/id]` suffix (`type`, `model`, `subtype`, `channel`, `id`), and discovery configs keep the same path and `unique_id`. Enabling a source therefore overwrites the existing retained discovery config in place, preserving Home Assistant entities and history. The entity `value_template`s are adapted to read fields from the JSON state topic (`value_json['field']`).

Disabling a device publishes empty retained payloads to its discovery topics and state topic, removing it from Home Assistant while preserving its database record.

## Device migration

Sources are the concrete identities reported by rtl_433. A logical device can have multiple sources; one is active and older ones are kept as retired history.

To migrate a device whose ID changed:

1. Wait for the replacement sensor to show up under **Discovered sources**.
2. Open the existing logical device and choose the new source under **Adopt a new source**.
3. The existing active source is retired by default; the new source becomes active.

Because the logical id, HA object id, unique ids, discovery topics, and state topic are unchanged, Home Assistant does not create a new device or new entities. Retired sources continue to be recorded but do not publish state. Candidates with the same model and channel are listed first. No automatic adoption is performed.

## Migrating from `rtl_433_mqtt_hass.py`

1. Stop the old bridge script. (Retained discovery topics from it remain on the broker.)
2. Start rtl2hass and wait for sources to appear under **Discovered sources**.
3. Expose the sources you want. The same discovery topics are republished, updating existing entities to the JSON state topic in place.
4. Devices you do not expose will keep any old retained discovery configs from the script until you clear them manually or re-enable/disable them through rtl2hass.

## Storage

SQLite stores logical devices, observed sources (including retired history and last payload), and the list of discovery topics published for cleanup/reconciliation. The database can be backed up by copying the file while the daemon is stopped (or with SQLite's online backup tools).

## Development

```sh
go test ./...
go vet ./...
go run ./cmd/rtl2hass -db .attic/dev.db -listen 127.0.0.1:8080 -debug
```

The field mapping table lives in `internal/mappings/mappings.json` and is derived from the `rtl_433_mqtt_hass.py` example shipped with rtl_433 25.02.

## License and attribution

The field mappings and Home Assistant metadata are derived from rtl_433's `rtl_433_mqtt_hass.py` example, which is part of rtl_433 (GPL-2.0-or-later). See `LICENSE` and `NOTICE`.
