use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rumqttc::{AsyncClient, EventLoop, LastWill, MqttOptions, QoS};
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, error, info, warn};

use crate::config::{Config, DiscoveryBackend};
use crate::device::{CommandSender, spawn_device_thread};
use crate::types::{DeviceCommand, DeviceState, StateUpdate};

const STATUS_ONLINE: &str = "online";
const STATUS_OFFLINE: &str = "offline";

/// Run the bridge: discover devices, connect to each, and relay state ↔ MQTT.
pub async fn run(cfg: Config) -> anyhow::Result<()> {
    // ------------------------------------------------------------------
    // 1. Setup channels.
    // ------------------------------------------------------------------
    let (state_tx, state_rx) = mpsc::channel::<StateUpdate>(100);
    let (discovery_tx, mut discovery_rx) = mpsc::channel::<crate::types::DiscoveryEvent>(32);

    // ------------------------------------------------------------------
    // 2. Start continuous discovery and queue statically configured devices.
    // ------------------------------------------------------------------
    let static_devices = cfg.static_devices()?;
    if cfg.discovery_backend == DiscoveryBackend::None && static_devices.is_empty() {
        warn!("DISCOVERY_BACKEND=none and CAST_DEVICES is empty: no devices will be bridged");
    }
    crate::discovery::start_discovery(discovery_tx.clone(), cfg.discovery_backend)?;
    {
        let tx = discovery_tx.clone();
        tokio::spawn(async move {
            for device in static_devices {
                info!(
                    "Static device configured: '{}' at {}",
                    device.friendly_name, device.address
                );
                if tx.send(crate::types::DiscoveryEvent::Found(device)).await.is_err() {
                    break;
                }
            }
        });
    }
    // Keep a sender alive so the discovery stream does not end when no mDNS
    // backend is running (DISCOVERY_BACKEND=none).
    let _discovery_tx_keepalive = discovery_tx;

    // ------------------------------------------------------------------
    // 3. Create the MQTT client.
    // ------------------------------------------------------------------
    let client_id = cfg.effective_client_id();
    let mut url = cfg.mqtt_url.clone();
    if !url.contains("client_id=") {
        let separator = if url.contains('?') { '&' } else { '?' };
        url.push(separator);
        url.push_str("client_id=unused");
    }

    let status_topic = format!("{}/status", cfg.base_topic);
    let mut mqttopts = MqttOptions::parse_url(url)?;
    info!("MQTT client id: {}", client_id);
    mqttopts.set_client_id(client_id);
    mqttopts.set_keep_alive(Duration::from_secs(30));
    // A persistent session (the default) makes the broker keep our subscription
    // and queue QoS 1 commands while we are disconnected, so a scheduled command
    // published during a broker blip or bridge restart is still delivered.
    mqttopts.set_clean_session(cfg.clean_session);
    info!(
        "MQTT session: {}",
        if cfg.clean_session { "clean" } else { "persistent" }
    );
    // If the bridge dies without a clean shutdown, the broker marks it offline.
    mqttopts.set_last_will(LastWill::new(
        status_topic.clone(),
        STATUS_OFFLINE,
        QoS::AtLeastOnce,
        true,
    ));

    let (client, eventloop) = AsyncClient::new(mqttopts, 64);

    // ------------------------------------------------------------------
    // 4. Main event loop.
    // ------------------------------------------------------------------
    let cmd_senders = Arc::new(RwLock::new(HashMap::<String, CommandSender>::new()));
    let reconnect = Duration::from_secs(cfg.reconnect_delay_secs);
    let mut known_addresses = HashMap::<String, (String, u16)>::new();
    let mut known_names = HashMap::<String, String>::new();

    let mut mqtt_task = tokio::spawn(drive_mqtt(
        eventloop,
        client.clone(),
        cfg.base_topic.clone(),
        status_topic.clone(),
        cmd_senders.clone(),
        cfg.command_max_age(),
    ));

    tokio::select! {
        result = &mut mqtt_task => {
            match result {
                Ok(Ok(())) => warn!("MQTT event loop stopped"),
                Ok(Err(e)) => error!("MQTT event loop error: {:#}", e),
                Err(e) => error!("MQTT event loop task failed: {}", e),
            }
            return Ok(());
        }
        result = publish_states(state_rx, &client, &cfg.base_topic) => {
            if let Err(e) = result {
                error!("State publisher error: {:#}", e);
            }
        }
        _ = async {
            while let Some(event) = discovery_rx.recv().await {
                if let crate::types::DiscoveryEvent::Found(ref device) = event {
                    let current = known_addresses.get(&device.topic_name);
                    if current == Some(&(device.address.clone(), device.port)) {
                        // Skip redundant update
                        continue;
                    }
                    known_addresses.insert(device.topic_name.clone(), (device.address.clone(), device.port));
                    known_names.insert(device.topic_name.clone(), device.friendly_name.clone());
                }
                handle_discovery_event(event, cmd_senders.clone(), &state_tx, reconnect).await;
            }
        } => {
            warn!("Discovery event stream ended unexpectedly");
        }
        _ = shutdown_signal() => {
            info!("Shutdown signal received");
        }
    }

    // ------------------------------------------------------------------
    // 5. Graceful shutdown: mark everything offline, then disconnect.
    // ------------------------------------------------------------------
    let shutdown = async {
        for topic_name in known_names.keys() {
            let topic = format!("{}/{}/state", cfg.base_topic, topic_name);
            if let Ok(payload) = serde_json::to_vec(&DeviceState::default()) {
                let _ = client.publish(topic, QoS::AtLeastOnce, true, payload).await;
            }
        }
        let _ = client
            .publish(status_topic.as_str(), QoS::AtLeastOnce, true, STATUS_OFFLINE)
            .await;
        let _ = client.disconnect().await;
        let _ = (&mut mqtt_task).await;
    };
    if tokio::time::timeout(Duration::from_secs(5), shutdown).await.is_err() {
        warn!("Timed out while publishing offline state during shutdown");
        mqtt_task.abort();
    }
    info!("mqttcasters stopped");

    Ok(())
}

/// Resolve when the process is asked to stop (SIGTERM from `docker stop`, or Ctrl-C).
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(e) => {
                warn!("Cannot listen for SIGTERM: {}", e);
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn handle_discovery_event(
    event: crate::types::DiscoveryEvent,
    cmd_senders: Arc<RwLock<HashMap<String, CommandSender>>>,
    state_tx: &mpsc::Sender<StateUpdate>,
    reconnect: Duration,
) {
    use crate::types::DiscoveryEvent::*;

    match event {
        Found(device) => {
            let mut senders = cmd_senders.write().await;
            if let Some(sender) = senders.get(&device.topic_name) {
                // Device already exists, send an address update in case it changed.
                let _ = sender.try_send(crate::types::DeviceCommand::UpdateAddress {
                    address: device.address,
                    port: device.port,
                });
            } else {
                info!(
                    "New device: '{}' ({topic}) at {}:{}",
                    device.friendly_name,
                    device.address,
                    device.port,
                    topic = device.topic_name
                );
                let sender = spawn_device_thread(device.clone(), state_tx.clone(), reconnect);
                senders.insert(device.topic_name.clone(), sender);
            }
        }
        Removed(fullname) => {
            debug!("mDNS removal for '{}' - device task will handle timeout", fullname);
        }
    }
}

/// Drive the MQTT event loop, dispatching incoming messages as device commands.
///
/// Runs in its own task. Uses the non-blocking `try_*` client calls because the
/// client's request queue is only drained by this very loop.
async fn drive_mqtt(
    mut eventloop: EventLoop,
    client: AsyncClient,
    base_topic: String,
    status_topic: String,
    cmd_senders: Arc<RwLock<HashMap<String, CommandSender>>>,
    command_max_age: Option<Duration>,
) -> anyhow::Result<()> {
    use rumqttc::Event::{Incoming, Outgoing};
    use rumqttc::Outgoing as Out;
    use rumqttc::Packet::{ConnAck, Publish};

    let set_topic = format!("{}/+/set", base_topic);

    loop {
        match eventloop.poll().await {
            Ok(Incoming(ConnAck(connack))) => {
                info!(
                    "MQTT connected (session present: {}). Subscribing to '{}'...",
                    connack.session_present, set_topic
                );
                if connack.session_present {
                    info!(
                        "Resumed persistent MQTT session: commands queued while disconnected \
                         will be delivered now (timestamped ones older than COMMAND_MAX_AGE are dropped)"
                    );
                }
                // Re-subscribing to a resumed session's subscription is harmless,
                // and required when the broker has lost the session.
                if let Err(e) = client.try_subscribe(&set_topic, QoS::AtLeastOnce) {
                    error!("Failed to subscribe to '{}': {}", set_topic, e);
                }
                if let Err(e) =
                    client.try_publish(&status_topic, QoS::AtLeastOnce, true, STATUS_ONLINE)
                {
                    warn!("Failed to publish online status: {}", e);
                }
            }
            Ok(Incoming(Publish(publish))) => {
                let topic = publish.topic.as_str();
                if publish.retain {
                    // Retained commands would be replayed on every (re)subscribe,
                    // e.g. restarting music after each reconnect.
                    warn!(
                        "Ignoring retained command on '{}': publish commands without the retain flag \
                         (clear it with an empty retained message) – payload: {}",
                        topic,
                        String::from_utf8_lossy(&publish.payload)
                    );
                    continue;
                }
                handle_incoming_publish(
                    topic,
                    &publish.payload,
                    &base_topic,
                    cmd_senders.clone(),
                    command_max_age,
                )
                .await;
            }
            Ok(Outgoing(Out::Disconnect)) => {
                debug!("MQTT disconnect sent");
                return Ok(());
            }
            Ok(_) => {}
            Err(e) => {
                warn!("MQTT connection error: {}; reconnecting…", e);
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
}

/// Parse an incoming MQTT publish and enqueue the command for the target device.
async fn handle_incoming_publish(
    topic: &str,
    payload: &[u8],
    base_topic: &str,
    cmd_senders: Arc<RwLock<HashMap<String, CommandSender>>>,
    command_max_age: Option<Duration>,
) {
    // Expected topic: `{base_topic}/{device_name}/set`
    let prefix = format!("{}/", base_topic);
    let Some(rest) = topic.strip_prefix(&prefix) else {
        return;
    };
    let Some(device_name) = rest.strip_suffix("/set") else {
        return;
    };

    let senders = cmd_senders.read().await;
    let sender = match senders.get(device_name) {
        Some(q) => q,
        None => {
            warn!("Received command for unknown device '{}'", device_name);
            return;
        }
    };

    match parse_command(payload, unix_now(), command_max_age) {
        Ok(cmd) => {
            if let Err(e) = sender.try_send(cmd) {
                warn!("Failed to enqueue command for '{}': {}", device_name, e);
            }
        }
        Err(e) => {
            warn!(
                "Dropping command for '{}': {} – payload: {}",
                device_name,
                e,
                String::from_utf8_lossy(payload)
            );
        }
    }
}

/// Why an incoming command payload was not executed.
#[derive(Debug, thiserror::Error)]
pub enum CommandRejection {
    #[error("invalid command payload: {0}")]
    Invalid(String),
    #[error("stale command: timestamp is {age_secs:.0} s old (COMMAND_MAX_AGE is {max_age_secs} s)")]
    Stale { age_secs: f64, max_age_secs: u64 },
}

/// Timestamps above this are taken to be in milliseconds (e.g. JavaScript `Date.now()`);
/// in seconds this would be around the year 5138.
const MILLIS_THRESHOLD: f64 = 1e11;

/// Current time as (fractional) unix seconds.
fn unix_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Parse a command payload: a `DeviceCommand` JSON object with an optional
/// `"timestamp"` field (unix time in seconds, or milliseconds if larger than 1e11).
///
/// A timestamped command older than `max_age` (relative to `now_unix`) is rejected
/// as stale, so commands queued by the broker during a long bridge outage do not
/// run hours late. Commands without a timestamp are always accepted, as are
/// timestamps in the future (clock skew). `max_age = None` disables the check.
pub fn parse_command(
    payload: &[u8],
    now_unix: f64,
    max_age: Option<Duration>,
) -> Result<DeviceCommand, CommandRejection> {
    let mut value: serde_json::Value =
        serde_json::from_slice(payload).map_err(|e| CommandRejection::Invalid(e.to_string()))?;
    let timestamp = value.as_object_mut().and_then(|obj| obj.remove("timestamp"));
    if let Some(ts) = timestamp {
        let ts = ts.as_f64().ok_or_else(|| {
            CommandRejection::Invalid(format!("\"timestamp\" must be a number, got {}", ts))
        })?;
        let ts = if ts > MILLIS_THRESHOLD { ts / 1000.0 } else { ts };
        if let Some(max_age) = max_age {
            let age = now_unix - ts;
            if age > max_age.as_secs_f64() {
                return Err(CommandRejection::Stale {
                    age_secs: age,
                    max_age_secs: max_age.as_secs(),
                });
            }
        }
    }
    serde_json::from_value(value).map_err(|e| CommandRejection::Invalid(e.to_string()))
}

/// Consume state updates and publish them to MQTT.
async fn publish_states(
    mut rx: mpsc::Receiver<StateUpdate>,
    client: &AsyncClient,
    base_topic: &str,
) -> anyhow::Result<()> {
    while let Some(update) = rx.recv().await {
        let topic = format!("{}/{}/state", base_topic, update.topic_name);
        match serde_json::to_vec(&update.state) {
            Ok(payload) => {
                if let Err(e) = client
                    .publish(&topic, QoS::AtLeastOnce, true, payload)
                    .await
                {
                    warn!(
                        "Failed to publish '{}' state to '{}': {}",
                        update.friendly_name, topic, e
                    );
                }
            }
            Err(e) => {
                error!(
                    "Failed to serialise state for '{}': {}",
                    update.friendly_name, e
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: f64 = 1_765_000_000.0;
    const MAX: Option<Duration> = Some(Duration::from_secs(60));

    fn parse(json: &str, max_age: Option<Duration>) -> Result<DeviceCommand, CommandRejection> {
        parse_command(json.as_bytes(), NOW, max_age)
    }

    #[test]
    fn accepts_command_without_timestamp() {
        assert!(matches!(parse(r#"{"command":"play"}"#, MAX), Ok(DeviceCommand::Play)));
        let cmd = parse(r#"{"command":"load","url":"http://x/a.mp3"}"#, MAX).unwrap();
        assert!(matches!(cmd, DeviceCommand::Load { ref url, .. } if url == "http://x/a.mp3"));
    }

    #[test]
    fn accepts_fresh_timestamp() {
        let json = format!(r#"{{"command":"set_volume","value":40,"timestamp":{}}}"#, NOW - 59.0);
        assert!(matches!(parse(&json, MAX), Ok(DeviceCommand::SetVolume { value: 40 })));
        // Fractional seconds and future timestamps (clock skew) are fine.
        let json = format!(r#"{{"command":"pause","timestamp":{}}}"#, NOW + 30.5);
        assert!(matches!(parse(&json, MAX), Ok(DeviceCommand::Pause)));
    }

    #[test]
    fn rejects_stale_timestamp() {
        let json = format!(r#"{{"command":"load","url":"http://x","timestamp":{}}}"#, NOW - 3600.0);
        match parse(&json, MAX) {
            Err(CommandRejection::Stale { age_secs, max_age_secs }) => {
                assert_eq!(age_secs, 3600.0);
                assert_eq!(max_age_secs, 60);
            }
            other => panic!("expected stale, got {:?}", other),
        }
    }

    #[test]
    fn millisecond_timestamps() {
        let fresh = format!(r#"{{"command":"stop","timestamp":{}}}"#, (NOW - 10.0) * 1000.0);
        assert!(matches!(parse(&fresh, MAX), Ok(DeviceCommand::Stop)));
        let stale = format!(r#"{{"command":"stop","timestamp":{}}}"#, (NOW - 600.0) * 1000.0);
        assert!(matches!(parse(&stale, MAX), Err(CommandRejection::Stale { .. })));
    }

    #[test]
    fn disabled_max_age_accepts_old_timestamp() {
        let json = format!(r#"{{"command":"play","timestamp":{}}}"#, NOW - 86_400.0);
        assert!(matches!(parse(&json, None), Ok(DeviceCommand::Play)));
    }

    #[test]
    fn rejects_invalid_payloads() {
        for json in [
            r#"{"command":"play","timestamp":"2026-01-01T00:00:00Z"}"#,
            r#"{"command":"nope"}"#,
            r#"{"value":5}"#,
            "not json",
            "[1,2]",
        ] {
            assert!(
                matches!(parse(json, MAX), Err(CommandRejection::Invalid(_))),
                "{json}"
            );
        }
    }
}
