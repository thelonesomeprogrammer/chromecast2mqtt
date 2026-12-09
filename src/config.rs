use clap::{Parser, ValueEnum};

use crate::discovery::sanitise_topic_name;
use crate::types::DiscoveredDevice;

/// Cast devices always listen on this port (the cast-sender crate hard-codes it).
pub const CAST_PORT: u16 = 8009;

#[derive(Debug, Clone, Copy, ValueEnum, PartialEq, Eq)]
pub enum DiscoveryBackend {
    /// Pure Rust mDNS implementation
    MdnsSd,
    /// System mDNS implementation (e.g., Avahi/Bonjour)
    Zeroconf,
    /// No mDNS discovery; only use devices listed in `CAST_DEVICES`
    None,
}

/// Configuration loaded from environment variables.
#[derive(Parser, Debug, Clone)]
#[command(author, version, about, long_about = None)]
pub struct Config {
    /// MQTT broker URL (e.g., `mqtt://user:pass@192.168.1.100:1883`)
    #[arg(long, env = "MQTT_URL", default_value = "mqtt://localhost:1883")]
    pub mqtt_url: String,

    /// Base topic prefix (default: `mqttcasters`)
    #[arg(long, env = "MQTT_BASE_TOPIC", default_value = "mqttcasters")]
    pub base_topic: String,

    /// MQTT client ID (default: `mqttcasters-<hostname>`)
    #[arg(long, env = "MQTT_CLIENT_ID")]
    pub client_id: Option<String>,

    /// Start a clean MQTT session on every connect (default: `false`).
    ///
    /// With `false` the broker keeps the bridge's subscription and queues QoS 1
    /// commands while the bridge is disconnected (broker blip or restart), and
    /// delivers them on reconnect. Requires a stable `MQTT_CLIENT_ID`.
    #[arg(
        long,
        env = "MQTT_CLEAN_SESSION",
        default_value = "false",
        action = clap::ArgAction::Set,
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    pub clean_session: bool,

    /// Maximum age in seconds of a command carrying a `"timestamp"` field;
    /// older commands (e.g. queued by the broker during a long outage) are
    /// dropped. `0` disables the check (default: `60`).
    #[arg(long, env = "COMMAND_MAX_AGE", default_value = "60")]
    pub command_max_age_secs: u64,

    /// Seconds between Chromecast reconnection attempts (default: `15`)
    #[arg(long, env = "RECONNECT_DELAY", default_value = "15")]
    pub reconnect_delay_secs: u64,

    /// mDNS discovery backend to use
    #[arg(long, env = "DISCOVERY_BACKEND", default_value = "mdns-sd")]
    pub discovery_backend: DiscoveryBackend,

    /// Statically configured devices, as a comma-separated list of
    /// `Friendly Name=host` entries (host is an IP address or a DNS name),
    /// e.g. `Living Room=192.168.1.20,Kitchen=kitchen-speaker.lan`.
    #[arg(long, env = "CAST_DEVICES")]
    pub cast_devices: Option<String>,
}

impl Config {
    /// Build configuration from environment variables and command line arguments.
    pub fn from_env() -> anyhow::Result<Self> {
        let cfg = Self::parse();
        // Validate the static device list early so typos fail at startup.
        cfg.static_devices()?;
        Ok(cfg)
    }

    /// The MQTT client ID to use: the configured one, or one derived from the hostname
    /// (unique per container in Docker, unlike the process ID which is always 1).
    pub fn effective_client_id(&self) -> String {
        if let Some(id) = self.client_id.as_deref().filter(|s| !s.trim().is_empty()) {
            return id.trim().to_string();
        }
        let host = std::env::var("HOSTNAME")
            .ok()
            .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
            .map(|h| h.trim().to_string())
            .filter(|h| !h.is_empty());
        match host {
            Some(h) => format!("mqttcasters-{}", h),
            None => format!("mqttcasters-{}", std::process::id()),
        }
    }

    /// Maximum accepted age of a timestamped command, or `None` when disabled.
    pub fn command_max_age(&self) -> Option<std::time::Duration> {
        (self.command_max_age_secs > 0)
            .then(|| std::time::Duration::from_secs(self.command_max_age_secs))
    }

    /// Parse `CAST_DEVICES` into device entries.
    pub fn static_devices(&self) -> anyhow::Result<Vec<DiscoveredDevice>> {
        match &self.cast_devices {
            Some(spec) => parse_static_devices(spec),
            None => Ok(Vec::new()),
        }
    }
}

/// Parse a `Name=host,Name2=host2` list. An entry without `=` uses the host as its name.
pub fn parse_static_devices(spec: &str) -> anyhow::Result<Vec<DiscoveredDevice>> {
    let mut devices: Vec<DiscoveredDevice> = Vec::new();
    for entry in spec.split([',', ';', '\n']) {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let (name, host) = match entry.split_once('=') {
            Some((n, h)) => (n.trim(), h.trim()),
            None => (entry, entry),
        };
        if name.is_empty() || host.is_empty() {
            anyhow::bail!("invalid CAST_DEVICES entry '{}': expected 'Name=host'", entry);
        }
        // Allow IPv6 in brackets, e.g. `[fe80::1]`.
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let topic_name = sanitise_topic_name(name);
        if let Some(existing) = devices.iter().find(|d| d.topic_name == topic_name) {
            anyhow::bail!(
                "CAST_DEVICES entries '{}' and '{}' map to the same topic '{}'",
                existing.friendly_name,
                name,
                topic_name
            );
        }
        devices.push(DiscoveredDevice {
            topic_name,
            friendly_name: name.to_string(),
            address: host.to_string(),
            port: CAST_PORT,
        });
    }
    Ok(devices)
}

/// Return the URL with any `user:password@` part replaced, safe for logging.
pub fn redact_url(url: &str) -> String {
    let Some(scheme_end) = url.find("://") else {
        return url.to_string();
    };
    let auth_start = scheme_end + 3;
    let rest = &url[auth_start..];
    let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    match rest[..auth_end].rfind('@') {
        Some(at) => format!("{}***@{}", &url[..auth_start], &rest[at + 1..]),
        None => url.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_credentials() {
        assert_eq!(
            redact_url("mqtt://user:secret@broker:1883"),
            "mqtt://***@broker:1883"
        );
        assert_eq!(
            redact_url("mqtt://broker:1883?client_id=x"),
            "mqtt://broker:1883?client_id=x"
        );
        assert_eq!(redact_url("mqtt://u:p@ss@broker/x@y"), "mqtt://***@broker/x@y");
    }

    #[test]
    fn parses_static_devices() {
        let d = parse_static_devices(
            " Living Room=192.168.1.20 , Kitchen=kitchen.lan;Office=[fe80::1],10.0.0.5",
        )
        .unwrap();
        assert_eq!(d.len(), 4);
        assert_eq!(d[0].topic_name, "living_room");
        assert_eq!(d[0].friendly_name, "Living Room");
        assert_eq!(d[0].address, "192.168.1.20");
        assert_eq!(d[1].address, "kitchen.lan");
        assert_eq!(d[2].address, "fe80::1");
        assert_eq!(d[3].friendly_name, "10.0.0.5");
        assert_eq!(d[3].topic_name, "10_0_0_5");
    }

    #[test]
    fn session_and_max_age_options() {
        let cfg = Config::try_parse_from(["mqttcasters"]).unwrap();
        if std::env::var_os("MQTT_CLEAN_SESSION").is_none() {
            assert!(!cfg.clean_session);
        }
        let cfg = Config::try_parse_from([
            "mqttcasters",
            "--clean-session",
            "true",
            "--command-max-age-secs",
            "0",
        ])
        .unwrap();
        assert!(cfg.clean_session);
        assert_eq!(cfg.command_max_age(), None);
        let cfg = Config::try_parse_from(["mqttcasters", "--command-max-age-secs", "30"]).unwrap();
        assert_eq!(cfg.command_max_age(), Some(std::time::Duration::from_secs(30)));
    }

    #[test]
    fn rejects_bad_static_devices() {
        assert!(parse_static_devices("=1.2.3.4").is_err());
        assert!(parse_static_devices("A=").is_err());
        assert!(parse_static_devices("TV=1.2.3.4,tv=1.2.3.5").is_err());
    }
}
