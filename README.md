# MQTT Casters

A lightweight Chromecast → MQTT connector written in Rust.

Discovers Chromecast devices on the local network via mDNS-SD and continuously
publishes their state (volume, muted, now-playing metadata, player state) as
retained JSON messages to an MQTT broker.  Supports basic playback control via
MQTT commands.

---

## Features

- **Zero-config discovery** – finds all `_googlecast._tcp.local.` devices automatically
- **Retained state** – publishes JSON to `{base_topic}/{device}/state` (retained)
- **Playback control** – accepts JSON commands on `{base_topic}/{device}/set`
- **Auto-reconnect** – reconnects automatically if a device becomes unreachable
- **Static devices** – list devices by IP or hostname when mDNS can't reach them (e.g. Docker bridge networks)
- **Availability topic** – `{base_topic}/status` is `online`/`offline`, also on crashes (MQTT Last Will)
- **Configurable** via environment variables

---

## MQTT Topics

### Bridge availability (published, retained)

```
{MQTT_BASE_TOPIC}/status
```

`online` while the bridge is connected, `offline` after a clean shutdown or —
via the MQTT Last Will — when the bridge dies or loses its broker connection.
A device's `"online": true` is only trustworthy while this topic is `online`.

### State (published, retained)

```
{MQTT_BASE_TOPIC}/{device_name}/state
```

Example payload:

```json
{
  "online": true,
  "volume": 0.45,
  "muted": false,
  "app_id": "CC1AD845",
  "app_name": "Default Media Receiver",
  "player_state": "PLAYING",
  "title": "Never Gonna Give You Up",
  "artist": "Rick Astley",
  "album": "Whenever You Need Somebody",
  "current_time": 42.1,
  "duration": 213.0
}
```

`device_name` is the friendly name lowercased with non-ASCII/non-alphanumeric
characters replaced by underscores (e.g. `"Living Room TV"` → `living_room_tv`).

### Commands (subscribe)

```
{MQTT_BASE_TOPIC}/{device_name}/set
```

Publish a JSON object with a `"command"` field:

| Payload | Effect |
|---|---|
| `{"command":"play"}` | Resume playback |
| `{"command":"pause"}` | Pause playback |
| `{"command":"stop"}` | Stop playback |
| `{"command":"set_volume","value":70}` | Set volume to 70 % |
| `{"command":"set_muted","muted":true}` | Mute / unmute |
| `{"command":"load","url":"http://…/song.mp3","title":"Song","content_type":"audio/mpeg"}` | Play a media URL |

Publish commands with **QoS 1** and **without the retain flag**. Retained
messages on `…/set` are ignored (with a warning): they would otherwise be
replayed on every reconnect and, for example, restart the music each time.

#### Delivery while the bridge is offline, and the `timestamp` field

The bridge uses a persistent MQTT session (`MQTT_CLEAN_SESSION=false`) with a
stable client ID, so the broker queues QoS 1 commands while the bridge is
disconnected (broker blip, bridge restart) and delivers them on reconnect.
A scheduled `load` is therefore not lost — but after a long outage it could
arrive hours late. To guard against that, schedulers should add a
`"timestamp"` field (unix time, in seconds or milliseconds) to every command:

```json
{"command":"load","url":"http://nas.lan/wakeup.mp3","timestamp":1765267200}
```

Commands whose timestamp is older than `COMMAND_MAX_AGE` seconds (default 60)
are dropped with a warning. Commands without a timestamp are always executed,
so existing clients keep working; the bridge cannot tell how old those are.

---

## Configuration

All configuration is through environment variables:

| Variable            | Default                     | Description                                   |
|---------------------|-----------------------------|-----------------------------------------------|
| `MQTT_URL`          | `mqtt://localhost:1883`     | MQTT broker URL                               |
| `MQTT_BASE_TOPIC`   | `mqttcasters`               | MQTT topic prefix                             |
| `MQTT_CLIENT_ID`    | `mqttcasters-<hostname>`    | MQTT client ID (must be unique per instance)  |
| `DISCOVERY_BACKEND` | `mdns-sd`                   | `mdns-sd`, `zeroconf`, or `none` (static only) |
| `CAST_DEVICES`      | *(empty)*                   | Static devices: `Name=host,Name2=host2`       |
| `RECONNECT_DELAY`   | `15`                        | Seconds between reconnection attempts         |
| `MQTT_CLEAN_SESSION`| `false`                     | `true` disables the persistent MQTT session (commands sent while the bridge is offline are then lost) |
| `COMMAND_MAX_AGE`   | `60`                        | Drop commands whose `timestamp` is older than this many seconds (`0` = never) |
| `RUST_LOG`          | `info`                      | Log level (`trace`, `debug`, `info`, `warn`)  |

---

## mDNS Discovery Backends

`mqttcasters` supports two mDNS discovery backends:

- **`mdns-sd` (default)**: A pure Rust implementation. Works out of the box without system dependencies.
- **`zeroconf`**: Uses system mDNS daemons (Avahi on Linux, Bonjour on macOS/Windows). 
  - Required for reliable discovery when running in Docker with host mDNS integration.
  - Requires `libavahi-client-dev` (Linux) or Bonjour SDK (Windows) at build time.
  - To use, enable the `zeroconf` feature during build and set `DISCOVERY_BACKEND=zeroconf`.

---

## Static devices (no mDNS)

mDNS uses multicast, which does not cross a normal Docker bridge network, VLANs
or subnets. In those setups discovery finds nothing; list the devices instead:

```
DISCOVERY_BACKEND=none
CAST_DEVICES=Living Room=192.168.1.20,Kitchen=kitchen-speaker.lan
```

- Entries are separated by `,` (or `;` / newlines); each is `Friendly Name=host`.
  The friendly name sets the topic (`Living Room` → `living_room`).
- `host` is an IP address or a DNS name. Names are resolved again on every
  reconnect, so a DHCP reservation / local DNS name keeps working when the IP changes.
- The Cast port is always 8009 (a limitation of the `cast-sender` crate, so speaker
  groups are not supported).
- The container needs a route to the devices on TCP 8009; nothing has to connect
  *into* the container, so it can stay on an internal network behind a reverse proxy.

Example `docker-compose.yml` where only the reverse proxy is exposed and the
broker and mqttcasters share an internal network:

```yaml
services:
  mosquitto:
    image: eclipse-mosquitto:2
    networks: [mqtt]          # reverse proxy forwards e.g. wss://mqtt.example.com to mosquitto:9001
    volumes: [./mosquitto:/mosquitto/config]

  mqttcasters:
    image: gitea.marrinus.trade/thelonesomeprogrammer/mqttcaster:latest
    restart: unless-stopped
    networks: [mqtt]
    environment:
      MQTT_URL: mqtt://mqttcasters:${MQTT_PASSWORD}@mosquitto:1883
      DISCOVERY_BACKEND: none
      CAST_DEVICES: "Living Room=192.168.1.20,Kitchen=192.168.1.21"

networks:
  mqtt: {}
```

## User Guide

For detailed instructions on running a local MQTT broker with Docker and using CLI tools to control your devices, see the [User Guide](USERGUIDE.md).

## Building & Running

```bash
# Build with default (mdns-sd)
cargo build --release

# Build with zeroconf support
cargo build --release --features zeroconf

# Run with zeroconf backend
DISCOVERY_BACKEND=zeroconf MQTT_URL=mqtt://192.168.1.10:1883 ./target/release/mqttcasters
```

### Docker with Zeroconf (Avahi)

To use Avahi discovery inside Docker, use the provided `Dockerfile.zeroconf`. This image is built with the `zeroconf` feature enabled and includes the necessary system libraries.

Build with:
```bash
docker build -t mqttcasters:zeroconf -f Dockerfile.zeroconf .
```

Run with the Avahi socket mounted and host networking:
```bash
docker run -d \
  --network host \
  -v /var/run/avahi-daemon/socket:/var/run/avahi-daemon/socket \
  mqttcasters:zeroconf
```


---

## License

MIT
