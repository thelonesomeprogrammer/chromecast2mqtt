use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cast_sender::namespace::media::{
    GetStatusRequestData, IdleReason, Media as MediaPayload, MediaInformation,
    MediaInformationBuilder, MediaStatus, MusicTrackMediaMetadataBuilder, PlayerState,
    RequestData, StreamType,
};
use cast_sender::namespace::connection::Connection;
use cast_sender::namespace::heartbeat::Heartbeat;
use cast_sender::namespace::receiver::Receiver as ReceiverPayload;
use cast_sender::{App, AppId, MediaController, Payload, Receiver, Response};
use tokio::sync::mpsc::{Receiver as MpscReceiver, Sender, channel};
use tokio::sync::Mutex;
use tracing::{debug, error, info, warn};

use crate::types::{DeviceCommand, DeviceState, DiscoveredDevice, PlayerStateLocal, StateUpdate};

/// Shared command sender; the bridge pushes commands, the device task drains it.
pub type CommandSender = Sender<DeviceCommand>;

/// Spin up a background task that connects to the Chromecast device, polls for
/// state changes, and forwards them through `state_tx`. Commands are accepted via
/// the returned [`CommandSender`].
///
/// The device loop is supervised: if it panics, an offline state is published and
/// the loop is restarted (after [`RESTART_BACKOFF`]) with the same command channel,
/// so the returned sender keeps working. A normal exit (channel closed) ends it.
pub fn spawn_device_thread(
    device: DiscoveredDevice,
    state_tx: Sender<StateUpdate>,
    reconnect_delay: Duration,
) -> CommandSender {
    let (cmd_tx, cmd_rx) = channel(100);
    // The receiver lives outside the supervised task so it survives a panic; the
    // running loop holds the lock, which is released when its task unwinds.
    let cmd_rx = Arc::new(Mutex::new(cmd_rx));
    let name = device.friendly_name.clone();
    let offline_tx = state_tx.clone();
    let offline_device = device.clone();

    tokio::spawn(supervise(
        name,
        move || {
            let device = device.clone();
            let state_tx = state_tx.clone();
            let cmd_rx = cmd_rx.clone();
            async move {
                let mut cmd_rx = cmd_rx.lock().await;
                run_device_loop(device, state_tx, &mut cmd_rx, reconnect_delay).await;
            }
        },
        move || {
            let offline = build_state_update(&offline_device, &LocalState::default(), false);
            match offline_tx.try_send(offline) {
                Ok(()) => true,
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => false,
                Err(e) => {
                    warn!(
                        "[{}] Failed to send offline state (channel full): {}",
                        offline_device.friendly_name, e
                    );
                    true
                }
            }
        },
        RESTART_BACKOFF,
    ));

    cmd_tx
}

/// Run the future produced by `make` in its own task. If it panics, call `on_panic`
/// (which returns whether to keep going), wait `backoff` and start a new one. Returns
/// when a run ends normally, is cancelled, or `on_panic` returns false.
async fn supervise<F, Fut, P>(name: String, mut make: F, mut on_panic: P, backoff: Duration)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
    P: FnMut() -> bool,
{
    loop {
        match tokio::spawn(make()).await {
            Ok(()) => return,
            Err(e) if e.is_panic() => {
                error!(
                    "[{}] Device task panicked; restarting in {} ms",
                    name,
                    backoff.as_millis()
                );
                if !on_panic() {
                    return;
                }
                tokio::time::sleep(backoff).await;
            }
            Err(e) => {
                warn!("[{}] Device task ended unexpectedly: {}", name, e);
                return;
            }
        }
    }
}

/// Pause before restarting a device task that panicked.
const RESTART_BACKOFF: Duration = Duration::from_secs(2);
/// Upper bound for a plain write to the device (disconnect, heartbeat). cast_sender
/// has no write timeout, so a full send buffer on a dead link would block forever.
const SEND_TIMEOUT: Duration = Duration::from_secs(5);
/// Upper bound for a request/response exchange (cast_sender waits 10 s for the
/// reply, but not for the write before it).
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);
/// Upper bound for a whole command, so a write that never completes cannot block the
/// device task. Generous: a Load may launch the receiver and retry once.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(120);
/// Upper bound for resolving a device host name.
const DNS_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a connection attempt (TCP + TLS + first ping/pong) may take.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// How often the connection is checked and a heartbeat ping is sent.
const WATCHDOG_INTERVAL: Duration = Duration::from_secs(5);
/// Without any message from the device for this long, the connection is treated as dead.
const SILENCE_LIMIT: Duration = Duration::from_secs(30);
/// A command that failed because the connection dropped is retried after reconnecting,
/// but only if it is not older than this (so music doesn't start long after the request).
const PENDING_TTL: Duration = Duration::from_secs(60);
/// A connection that stayed up this long re-enables an immediate reconnect.
const STABLE_CONNECTION: Duration = Duration::from_secs(30);
/// How often a running command checks whether the connection was dropped under it.
const LINK_CHECK_INTERVAL: Duration = Duration::from_millis(250);
/// How long a LOAD may take to result in playback before it counts as failed.
const PLAYBACK_CONFIRM_TIMEOUT: Duration = Duration::from_secs(10);
/// How often the media status is polled while waiting for playback.
const PLAYBACK_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// At most this many commands wait for the device to come back; when full, the
/// oldest is dropped. Enough for e.g. "set volume, then load" sent while it boots.
const MAX_PENDING: usize = 5;
/// A command cut off by a dropped connection this many times is given up.
const MAX_ATTEMPTS: u8 = 2;

/// A command waiting to be (re)sent once the device is reachable again.
struct PendingCommand {
    cmd: DeviceCommand,
    since: Instant,
    /// How often the command was cut off by a dropped connection.
    attempts: u8,
}

impl PendingCommand {
    fn new(cmd: DeviceCommand) -> Self {
        Self { cmd, since: Instant::now(), attempts: 0 }
    }

    fn is_fresh(&self) -> bool {
        self.since.elapsed() <= PENDING_TTL
    }
}

/// Commands waiting for the connection, oldest first.
type PendingQueue = VecDeque<PendingCommand>;

/// Queue a command received while the device is unreachable, dropping the oldest
/// one if the queue is full.
fn enqueue_pending(queue: &mut PendingQueue, cmd: PendingCommand, name: &str) {
    if queue.len() >= MAX_PENDING
        && let Some(dropped) = queue.pop_front()
    {
        warn!("[{}] Pending command queue full; dropping {}", name, dropped.cmd);
    }
    queue.push_back(cmd);
}

/// Put a command that was cut off by a dropped connection back at the front of the
/// queue, unless it has been cut off too often already.
fn requeue_interrupted(queue: &mut PendingQueue, mut cmd: PendingCommand, name: &str) {
    cmd.attempts += 1;
    if cmd.attempts >= MAX_ATTEMPTS {
        warn!("[{}] Giving up on {} after {} interrupted attempts", name, cmd.cmd, cmd.attempts);
        return;
    }
    info!("[{}] Will retry {} after reconnecting", name, cmd.cmd);
    queue.push_front(cmd);
    queue.truncate(MAX_PENDING);
}

/// Why [`handle_connection`] returned.
enum ConnectionExit {
    /// The command channel closed; the device task should end.
    Shutdown,
    /// A new address was discovered; reconnect to it.
    AddressChanged { address: String, port: u16 },
    /// The connection was lost; `retry` holds the commands still to run, oldest first.
    Lost { retry: PendingQueue },
}

impl ConnectionExit {
    /// The connection was lost with no commands left to run.
    fn lost() -> Self {
        ConnectionExit::Lost { retry: PendingQueue::new() }
    }
}

async fn run_device_loop(
    mut device: DiscoveredDevice,
    state_tx: Sender<StateUpdate>,
    cmd_rx: &mut MpscReceiver<DeviceCommand>,
    reconnect_delay: Duration,
) {
    let mut local = LocalState::default();
    // Commands that should run as soon as the connection is back, oldest first.
    let mut pending = PendingQueue::new();
    // Whether the next failure may reconnect at once instead of waiting.
    let mut fast_reconnect = true;
    loop {
        info!(
            "[{}] Connecting to {}:{}…",
            device.friendly_name, device.address, device.port
        );

        let receiver = Receiver::new();
        let connected = match resolve_address(&device.address).await {
            Ok(ip) => {
                if ip != device.address {
                    debug!("[{}] {} resolved to {}", device.friendly_name, device.address, ip);
                }
                match tokio::time::timeout(CONNECT_TIMEOUT, receiver.connect(&ip)).await {
                    Ok(res) => res.map_err(anyhow::Error::from),
                    Err(_) => Err(anyhow::anyhow!(
                        "timed out after {} s",
                        CONNECT_TIMEOUT.as_secs()
                    )),
                }
            }
            Err(e) => Err(e),
        };
        match connected {
            Ok(_) => {
                info!("[{}] Connected", device.friendly_name);
                // A fresh connection starts without knowledge of the device's sessions.
                local.reset_sessions();
                let started = Instant::now();
                let stale = pending.len();
                pending.retain(|p| p.is_fresh());
                if pending.len() < stale {
                    info!(
                        "[{}] Dropping {} pending command(s) older than {} s",
                        device.friendly_name,
                        stale - pending.len(),
                        PENDING_TTL.as_secs()
                    );
                }
                let retry = std::mem::take(&mut pending);
                let exit = handle_connection(
                    &device, &receiver, &state_tx, cmd_rx, &mut local, retry,
                )
                .await;
                // Close our side so the library's reader task stops using the old socket.
                if tokio::time::timeout(SEND_TIMEOUT, receiver.disconnect()).await.is_err() {
                    warn!("[{}] Disconnect timed out", device.friendly_name);
                }
                if started.elapsed() >= STABLE_CONNECTION {
                    fast_reconnect = true;
                }
                match exit {
                    ConnectionExit::Shutdown => return,
                    ConnectionExit::AddressChanged { address, port } => {
                        info!(
                            "[{}] IP address updated to {}:{}, reconnecting…",
                            device.friendly_name, address, port
                        );
                        device.address = address;
                        device.port = port;
                        continue;
                    }
                    ConnectionExit::Lost { retry } => {
                        warn!("[{}] Connection to device lost", device.friendly_name);
                        if !retry.is_empty() {
                            info!(
                                "[{}] {} command(s) will run after reconnecting",
                                device.friendly_name,
                                retry.len()
                            );
                        }
                        pending = retry;
                        if fast_reconnect {
                            // Reconnect right away once, so an interrupted command
                            // (e.g. starting music) goes through without a long gap.
                            fast_reconnect = false;
                            continue;
                        }
                    }
                }
            }
            Err(e) => {
                warn!("[{}] Connection failed: {}", device.friendly_name, e);
            }
        }

        // Publish offline state before sleeping.
        let offline = StateUpdate {
            topic_name: device.topic_name.clone(),
            friendly_name: device.friendly_name.clone(),
            state: DeviceState::default(),
        };
        // LOSSY: Use try_send for state updates to avoid deadlocking if MQTT is blocked.
        match state_tx.try_send(offline) {
            Ok(()) => {}
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => return, // bridge shut down
            Err(e) => warn!(
                "[{}] Failed to send offline state (channel full): {}",
                device.friendly_name, e
            ),
        }

        info!(
            "[{}] Reconnecting in {} s…",
            device.friendly_name,
            reconnect_delay.as_secs()
        );

        // While waiting, still react to commands: a newly discovered IP is used right
        // away, and any other command is kept and triggers an immediate reconnect so
        // it can run as soon as the device answers.
        let sleep = tokio::time::sleep(reconnect_delay);
        tokio::pin!(sleep);
        loop {
            tokio::select! {
                _ = &mut sleep => break,
                cmd = cmd_rx.recv() => match cmd {
                    Some(DeviceCommand::UpdateAddress { address, port }) => {
                        info!("[{}] Address updated during wait to {}:{}, reconnecting now", device.friendly_name, address, port);
                        device.address = address;
                        device.port = port;
                        break;
                    }
                    Some(other) => {
                        info!("[{}] Device offline; will run {} once reconnected", device.friendly_name, other);
                        enqueue_pending(&mut pending, PendingCommand::new(other), &device.friendly_name);
                        break;
                    }
                    None => return, // bridge shut down
                },
            }
        }
    }
}

/// Run a command; if it failed because the connection is gone, hand it back so it can
/// be retried after reconnecting.
async fn run_command(
    device: &DiscoveredDevice,
    receiver: &Receiver,
    cmd: PendingCommand,
    local: &mut LocalState,
) -> Result<(), PendingCommand> {
    let result = tokio::select! {
        r = tokio::time::timeout(COMMAND_TIMEOUT, execute_command(receiver, &device.friendly_name, &cmd.cmd, local)) => {
            r.unwrap_or_else(|_| Err(anyhow::anyhow!("timed out after {} s", COMMAND_TIMEOUT.as_secs())))
        }
        _ = wait_for_disconnect(receiver) => Err(anyhow::anyhow!("connection closed by device")),
    };
    match result {
        Ok(()) => Ok(()),
        Err(e) => {
            if connection_alive(receiver).await {
                warn!("[{}] Command {:?} failed: {}", device.friendly_name, cmd.cmd, e);
                Ok(())
            } else {
                warn!(
                    "[{}] Command {} failed because the connection dropped: {}",
                    device.friendly_name, cmd.cmd, e
                );
                Err(cmd)
            }
        }
    }
}

/// Resolve once the library has dropped the connection (it does so on a read error
/// such as "connection reset by peer"). Requests sent on a dead link otherwise wait
/// the library's full 10 s response timeout before failing.
async fn wait_for_disconnect(receiver: &Receiver) {
    while receiver.is_connected().await {
        tokio::time::sleep(LINK_CHECK_INTERVAL).await;
    }
}

/// Open the virtual connection to an app's transport and ask for its media status.
///
/// The cast protocol requires a CONNECT to an app's transport before any message is
/// sent to it; some devices reset the whole TCP connection otherwise.
///
/// Returns `false` only when a step timed out, which means the link is stuck and the
/// connection should be treated as lost; other errors are logged and ignored.
async fn fetch_media_status(receiver: &Receiver, app: &App, local: &mut LocalState) -> bool {
    match tokio::time::timeout(SEND_TIMEOUT, receiver.send(app, Connection::Connect)).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            debug!("Connecting to app transport {} failed: {}", app.transport_id, e);
            return true;
        }
        Err(_) => return false,
    }
    let request = receiver.send_request(app, MediaPayload::GetStatus(GetStatusRequestData::default()));
    match tokio::time::timeout(REQUEST_TIMEOUT, request).await {
        Ok(Ok(response)) => {
            if let Payload::Media(MediaPayload::MediaStatus(status)) = response.payload {
                if let Some(entry) = status.status.first() {
                    apply_media_status(entry, local);
                }
            }
            true
        }
        Ok(Err(_)) => true,
        Err(_) => false,
    }
}

/// Publish the current state (lossy: dropped if the channel is full).
fn publish_state(device: &DiscoveredDevice, local: &LocalState, state_tx: &Sender<StateUpdate>) {
    if state_tx.try_send(build_state_update(device, local, true)).is_err() {
        warn!("[{}] State update dropped (channel full)", device.friendly_name);
    }
}

/// Whether the device still answers on this connection.
async fn connection_alive(receiver: &Receiver) -> bool {
    receiver.is_connected().await
        && matches!(
            tokio::time::timeout(REQUEST_TIMEOUT, receiver.status()).await,
            Ok(Ok(_))
        )
}

async fn handle_connection(
    device: &DiscoveredDevice,
    receiver: &Receiver,
    state_tx: &Sender<StateUpdate>,
    cmd_rx: &mut MpscReceiver<DeviceCommand>,
    local: &mut LocalState,
    mut retry: PendingQueue,
) -> ConnectionExit {
    // Initial status fetch
    let initial = match tokio::time::timeout(REQUEST_TIMEOUT, receiver.status()).await {
        Ok(res) => res.ok(),
        Err(_) => {
            warn!("[{}] Initial status request timed out", device.friendly_name);
            return ConnectionExit::Lost { retry };
        }
    };
    if let Some(status) = initial {
        let (changed, should_fetch_media) = apply_receiver_status(status, local, receiver);
        if should_fetch_media {
            if let Some(app) = local.app.clone() {
                if !fetch_media_status(receiver, &app, local).await {
                    return ConnectionExit::Lost { retry };
                }
            }
        }
        if changed {
            let update = build_state_update(device, local, true);
            let _ = state_tx.try_send(update);
        }
    }

    // Run the commands that queued up while the device was unreachable (or were cut
    // off by the previous drop), in order. A command interrupted again goes back to
    // the front of the queue until it reaches MAX_ATTEMPTS.
    while let Some(cmd) = retry.pop_front() {
        info!("[{}] Running queued {} after reconnect", device.friendly_name, cmd.cmd);
        if let Err(cmd) = run_command(device, receiver, cmd, local).await {
            requeue_interrupted(&mut retry, cmd, &device.friendly_name);
            return ConnectionExit::Lost { retry };
        }
        publish_state(device, local, state_tx);
    }

    let mut last_seen = Instant::now();
    let mut watchdog = tokio::time::interval(WATCHDOG_INTERVAL);
    watchdog.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let platform = App::receiver();

    loop {
        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(DeviceCommand::UpdateAddress { address, port }) => {
                        return ConnectionExit::AddressChanged { address, port };
                    }
                    Some(cmd) => {
                        if let Err(cmd) = run_command(device, receiver, PendingCommand::new(cmd), local).await {
                            let mut retry = PendingQueue::new();
                            requeue_interrupted(&mut retry, cmd, &device.friendly_name);
                            return ConnectionExit::Lost { retry };
                        }
                        // Messages arriving while the command ran are not seen by the
                        // listener below; the command itself proved the link is alive.
                        last_seen = Instant::now();
                        // The command may have learned new state (e.g. a launched app
                        // or confirmed playback) that no listener message will report.
                        publish_state(device, local, state_tx);
                    }
                    None => {
                        // Command channel closed, shut down this device task
                        return ConnectionExit::Shutdown;
                    }
                }
            }
            _ = watchdog.tick() => {
                // cast_sender drops the connection internally on a read error (e.g.
                // "connection reset by peer") without waking `receive()`, so check
                // explicitly. A silent (half-open) link is caught by the ping timeout.
                if !receiver.is_connected().await {
                    return ConnectionExit::lost();
                }
                if last_seen.elapsed() > SILENCE_LIMIT {
                    warn!(
                        "[{}] No message from device for {} s",
                        device.friendly_name,
                        last_seen.elapsed().as_secs()
                    );
                    return ConnectionExit::lost();
                }
                match tokio::time::timeout(SEND_TIMEOUT, receiver.send(&platform, Heartbeat::Ping)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        debug!("[{}] Heartbeat ping failed: {}", device.friendly_name, e);
                        return ConnectionExit::lost();
                    }
                    Err(_) => {
                        warn!("[{}] Heartbeat ping timed out", device.friendly_name);
                        return ConnectionExit::lost();
                    }
                }
            }
            resp = receiver.receive() => {
                match resp {
                    Ok(Response { payload, .. }) => {
                        last_seen = Instant::now();
                        let changed = match payload {
                            Payload::Receiver(ReceiverPayload::ReceiverStatus(status)) => {
                                debug!("[{}] Receiver status received", device.friendly_name);
                                let (changed, should_fetch_media) = apply_receiver_status(status.status, local, receiver);
                                if should_fetch_media {
                                    if let Some(app) = local.app.clone() {
                                        if !fetch_media_status(receiver, &app, local).await {
                                            return ConnectionExit::lost();
                                        }
                                    }
                                }
                                changed
                            }
                            Payload::Media(MediaPayload::MediaStatus(status)) => {
                                debug!("[{}] Media status received", device.friendly_name);
                                if let Some(entry) = status.status.first() {
                                    apply_media_status(entry, local)
                                } else {
                                    false
                                }
                            }
                            _ => false,
                        };

                        if changed {
                            let update = build_state_update(device, &local, true);
                            if let Err(_) = state_tx.try_send(update) {
                                warn!("[{}] State update dropped (channel full)", device.friendly_name);
                            }
                        }
                    }
                    Err(_e) => {
                        return ConnectionExit::lost();
                    }
                }
            }
        }
    }
}

/// Turn a configured host (IP address or DNS name) into an IP address string, as
/// required by `cast_sender`. Names are resolved on every (re)connect, so a device
/// whose DHCP lease changed is found again.
pub async fn resolve_address(host: &str) -> anyhow::Result<String> {
    if host.parse::<std::net::IpAddr>().is_ok() {
        return Ok(host.to_string());
    }
    let addrs: Vec<std::net::SocketAddr> =
        tokio::time::timeout(DNS_TIMEOUT, tokio::net::lookup_host((host, crate::config::CAST_PORT)))
            .await
            .map_err(|_| anyhow::anyhow!("resolving '{}' timed out", host))?
            .map_err(|e| anyhow::anyhow!("cannot resolve '{}': {}", host, e))?
            .collect();
    addrs
        .iter()
        .find(|a| a.is_ipv4())
        .or_else(|| addrs.first())
        .map(|a| a.ip().to_string())
        .ok_or_else(|| anyhow::anyhow!("'{}' resolved to no addresses", host))
}

/// True for a request whose reply was not matched by request ID. The device usually
/// still acted on it, and its status update arrives through the listener loop.
fn is_unanswered(e: &cast_sender::Error) -> bool {
    matches!(e, cast_sender::Error::ResponseTimeout)
}

/// Return the current media session ID, asking the device for it if unknown.
///
/// `send_request` hands back the reply matched by request ID, so the status can be
/// applied here directly (the listener loop is blocked while a command runs).
async fn ensure_media_session(
    receiver: &Receiver,
    app: &App,
    local: &mut LocalState,
) -> anyhow::Result<i32> {
    if let Some(id) = local.media_session_id {
        return Ok(id);
    }
    if !fetch_media_status(receiver, app, local).await {
        anyhow::bail!("media status request timed out");
    }
    local
        .media_session_id
        .ok_or_else(|| anyhow::anyhow!("no active media session"))
}

/// Send play / pause / stop for the current media session.
async fn media_control(
    receiver: &Receiver,
    friendly_name: &str,
    local: &mut LocalState,
    label: &str,
    make: fn(RequestData) -> MediaPayload,
) -> anyhow::Result<()> {
    let app = local
        .app
        .clone()
        .ok_or_else(|| anyhow::anyhow!("no active app"))?;
    let session_id = ensure_media_session(receiver, &app, local).await?;
    if let Err(e) = receiver
        .send_request(&app, make(RequestData { media_session_id: Some(session_id) }))
        .await
    {
        if is_unanswered(&e) {
            debug!("[{}] {} sent; no direct reply", friendly_name, label);
        } else {
            return Err(e.into());
        }
    }
    info!("[{}] {}", friendly_name, label);
    Ok(())
}

#[derive(Default)]
struct LocalState {
    volume: f32,
    muted: bool,
    app: Option<App>,
    active_app_session_id: Option<String>,
    media_controller: Option<MediaController>,
    media_session_id: Option<i32>,
    player_state: Option<PlayerStateLocal>,
    current_time: Option<f32>,
    duration: Option<f32>,
}

impl LocalState {
    /// Forget app/media sessions (they belong to the previous connection's virtual
    /// channels). Volume is kept and refreshed by the first status message.
    fn reset_sessions(&mut self) {
        self.app = None;
        self.active_app_session_id = None;
        self.media_controller = None;
        self.media_session_id = None;
        self.player_state = None;
        self.current_time = None;
        self.duration = None;
    }
}

fn apply_receiver_status(
    status: cast_sender::namespace::receiver::Status,
    local: &mut LocalState,
    receiver: &Receiver,
) -> (bool, bool) {
    let mut changed = false;
    let mut should_fetch_media = false;

    let new_vol = status.volume.level.unwrap_or(local.volume as f64) as f32;
    let new_muted = status.volume.muted.unwrap_or(local.muted);

    if (new_vol - local.volume).abs() > f32::EPSILON || new_muted != local.muted {
        local.volume = new_vol;
        local.muted = new_muted;
        changed = true;
    }

    let new_app = status.applications.and_then(|mut apps| apps.pop());

    if new_app.as_ref().map(|a| &a.session_id) != local.app.as_ref().map(|a| &a.session_id) {
        local.app = new_app;
        local.player_state = None;
        local.current_time = None;
        local.duration = None;

        if let Some(ref app) = local.app {
            if local.active_app_session_id.as_ref() != Some(&app.session_id) {
                local.media_controller = MediaController::new(app.clone(), receiver.clone()).ok();
                local.active_app_session_id = Some(app.session_id.clone());
                local.media_session_id = None;
                
                if app.namespaces.contains(&cast_sender::namespace::NamespaceUrn::Media) {
                    should_fetch_media = true;
                }
            }
        } else {
            local.media_controller = None;
            local.active_app_session_id = None;
            local.media_session_id = None;
        }
        changed = true;
    }

    (changed, should_fetch_media)
}

fn apply_media_status(
    status: &cast_sender::namespace::media::MediaStatus,
    local: &mut LocalState,
) -> bool {
    let new_session_id = Some(status.media_session_id);
    let new_state = match status.player_state {
        PlayerState::Playing => PlayerStateLocal::Playing,
        PlayerState::Paused => PlayerStateLocal::Paused,
        PlayerState::Buffering => PlayerStateLocal::Buffering,
        PlayerState::Idle => PlayerStateLocal::Idle,
    };
    let new_time = Some(status.current_time as f32);
    let new_dur = status
        .media
        .as_ref()
        .and_then(|m| m.duration.map(|d| d as f32));

    let changed = local.player_state != Some(new_state.clone())
        || local.current_time != new_time
        || local.duration != new_dur
        || local.media_session_id != new_session_id;

    local.player_state = Some(new_state);
    local.current_time = new_time;
    local.duration = new_dur;
    local.media_session_id = new_session_id;

    changed
}

fn build_state_update(device: &DiscoveredDevice, local: &LocalState, online: bool) -> StateUpdate {
    StateUpdate {
        topic_name: device.topic_name.clone(),
        friendly_name: device.friendly_name.clone(),
        state: DeviceState {
            online,
            volume: local.volume,
            muted: local.muted,
            app_id: local.app.as_ref().map(|a| a.app_id.to_string()),
            app_name: local.app.as_ref().map(|a| a.display_name.clone()),
            player_state: local.player_state.clone(),
            current_time: local.current_time,
            duration: local.duration,
        },
    }
}

async fn execute_command(
    receiver: &Receiver,
    friendly_name: &str,
    cmd: &DeviceCommand,
    local: &mut LocalState,
) -> anyhow::Result<()> {
    match cmd {
        DeviceCommand::Play => {
            media_control(receiver, friendly_name, local, "Play", MediaPayload::Play).await?;
        }
        DeviceCommand::Pause => {
            media_control(receiver, friendly_name, local, "Pause", MediaPayload::Pause).await?;
        }
        DeviceCommand::Stop => {
            media_control(receiver, friendly_name, local, "Stop", MediaPayload::Stop).await?;
        }
        DeviceCommand::SetVolume { value } => {
            let level = (*value as f64) / 100.0;
            if let Err(e) = receiver.set_volume(level, local.muted).await {
                if is_unanswered(&e) {
                    debug!("[{}] SetVolume request sent, but response was handled by the listener loop.", friendly_name);
                } else {
                    return Err(e.into());
                }
            }
            local.volume = level as f32;
            info!("[{}] Volume → {}", friendly_name, value);
        }
        DeviceCommand::SetMuted { muted } => {
            if let Err(e) = receiver.set_volume(local.volume as f64, *muted).await {
                if is_unanswered(&e) {
                    debug!("[{}] SetMuted request sent, but response was handled by the listener loop.", friendly_name);
                } else {
                    return Err(e.into());
                }
            }
            local.muted = *muted;
            info!("[{}] Muted → {}", friendly_name, muted);
        }
        DeviceCommand::Load {
            url,
            title,
            content_type,
        } => {
            load_media(
                receiver,
                friendly_name,
                url,
                title.as_deref(),
                content_type.as_deref(),
                local,
            )
            .await?;
        }
        DeviceCommand::UpdateAddress { .. } => {}
    }
    Ok(())
}

/// Build the LOAD payload for a music stream.
fn build_media_info(
    url: &str,
    title: Option<&str>,
    content_type: Option<&str>,
) -> anyhow::Result<MediaInformation> {
    let metadata = MusicTrackMediaMetadataBuilder::default()
        .title(title.unwrap_or("mqttcasters stream"))
        // Placeholder artist so receivers show the stream as music.
        .artist("mqttcasters")
        .build()?;
    Ok(MediaInformationBuilder::default()
        .content_id(url)
        .content_type(content_type.unwrap_or("audio/mpeg"))
        .stream_type(StreamType::Live)
        .metadata(metadata)
        .build()?)
}

/// Load a stream on the Default Media Receiver and make sure it actually plays.
///
/// The cached app can be stale (status messages are missed while the listener is not
/// waiting, and the device closes idle apps), and a launch can time out after a long
/// idle period. So a failed attempt is repeated once with a freshly launched receiver.
async fn load_media(
    receiver: &Receiver,
    friendly_name: &str,
    url: &str,
    title: Option<&str>,
    content_type: Option<&str>,
    local: &mut LocalState,
) -> anyhow::Result<()> {
    let media_info = build_media_info(url, title, content_type)?;
    info!("[{}] Loading media: {} (title: {:?})", friendly_name, url, title);

    let Err(e) = try_load(receiver, friendly_name, &media_info, local, false).await else {
        return Ok(());
    };
    if !receiver.is_connected().await {
        // Leave it to run_command to reconnect and retry the whole command.
        return Err(e);
    }
    warn!(
        "[{}] Load of {} failed ({}); relaunching Default Media Receiver and retrying",
        friendly_name, url, e
    );
    try_load(receiver, friendly_name, &media_info, local, true)
        .await
        .map_err(|e| anyhow::anyhow!("load of {} failed after relaunching the receiver: {}", url, e))
}

/// One attempt: get a Default Media Receiver session, send LOAD, confirm playback.
async fn try_load(
    receiver: &Receiver,
    friendly_name: &str,
    media_info: &MediaInformation,
    local: &mut LocalState,
    force_launch: bool,
) -> anyhow::Result<()> {
    let app = ensure_media_receiver(receiver, friendly_name, local, force_launch).await?;
    let controller = MediaController::new(app.clone(), receiver.clone())?;
    local.media_controller = Some(controller.clone());

    if let Err(e) = controller.load(media_info.clone()).await {
        if is_unanswered(&e) {
            // The reply may only have been missed; playback is checked below.
            debug!("[{}] Load request sent; no direct reply", friendly_name);
        } else {
            return Err(anyhow::anyhow!("load rejected: {}", e));
        }
    }

    wait_for_playback(receiver, &app, &media_info.content_id, local).await?;
    info!(
        "[{}] Playback of {} confirmed ({:?})",
        friendly_name, media_info.content_id, local.player_state
    );
    Ok(())
}

/// Return a connected Default Media Receiver session.
///
/// Unless `force_launch` is set, a running receiver is reused, but only if a fresh
/// receiver status (not the possibly stale cache) shows it.
async fn ensure_media_receiver(
    receiver: &Receiver,
    friendly_name: &str,
    local: &mut LocalState,
    force_launch: bool,
) -> anyhow::Result<App> {
    if !force_launch {
        match receiver.status().await {
            Ok(status) => {
                apply_receiver_status(status, local, receiver);
                let running = local
                    .app
                    .clone()
                    .filter(|a| a.app_id == AppId::DefaultMediaReceiver);
                if let Some(app) = running {
                    debug!("[{}] Default Media Receiver already running", friendly_name);
                    // Harmless if already connected; required if it is not.
                    receiver.send(&app, Connection::Connect).await?;
                    return Ok(app);
                }
            }
            Err(e) => debug!(
                "[{}] Receiver status unavailable ({}); launching Default Media Receiver",
                friendly_name, e
            ),
        }
    }

    info!("[{}] Launching Default Media Receiver…", friendly_name);
    let app = receiver
        .launch_app(AppId::DefaultMediaReceiver)
        .await
        .map_err(|e| anyhow::anyhow!("launching Default Media Receiver failed: {}", e))?;
    if local.active_app_session_id.as_ref() != Some(&app.session_id) {
        // A new session: the previous media state belongs to the old one.
        local.media_session_id = None;
        local.player_state = None;
        local.current_time = None;
        local.duration = None;
    }
    local.app = Some(app.clone());
    local.active_app_session_id = Some(app.session_id.clone());
    Ok(app)
}

/// Poll the media status until the loaded stream plays (or buffers), applying each
/// status to `local`.
async fn wait_for_playback(
    receiver: &Receiver,
    app: &App,
    content_id: &str,
    local: &mut LocalState,
) -> anyhow::Result<()> {
    let deadline = Instant::now() + PLAYBACK_CONFIRM_TIMEOUT;
    let mut last_state = None;
    loop {
        match query_media_status(receiver, app).await {
            Ok(Some(status)) => {
                apply_media_status(&status, local);
                // A status without media info is accepted; one for other content is not.
                let ours = status
                    .media
                    .as_ref()
                    .is_none_or(|m| m.content_id == content_id);
                if ours {
                    match status.player_state {
                        PlayerState::Playing | PlayerState::Buffering => return Ok(()),
                        PlayerState::Idle if matches!(status.idle_reason, Some(IdleReason::Error)) => {
                            anyhow::bail!("receiver reported a playback error");
                        }
                        _ => {}
                    }
                }
                last_state = Some(status.player_state);
            }
            Ok(None) => last_state = None,
            Err(e) => debug!("Media status request failed: {}", e),
        }
        if Instant::now() + PLAYBACK_POLL_INTERVAL > deadline {
            anyhow::bail!(
                "playback did not start within {} s (last player state: {:?})",
                PLAYBACK_CONFIRM_TIMEOUT.as_secs(),
                last_state
            );
        }
        tokio::time::sleep(PLAYBACK_POLL_INTERVAL).await;
    }
}

/// Ask an app for its current media status; `None` if it has no media session.
async fn query_media_status(
    receiver: &Receiver,
    app: &App,
) -> Result<Option<MediaStatus>, cast_sender::Error> {
    let response = receiver
        .send_request(app, MediaPayload::GetStatus(GetStatusRequestData::default()))
        .await?;
    match response.payload {
        Payload::Media(MediaPayload::MediaStatus(status)) => Ok(status.status.into_iter().next()),
        _ => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vol(value: u8) -> PendingCommand {
        PendingCommand::new(DeviceCommand::SetVolume { value })
    }

    fn volumes(queue: &PendingQueue) -> Vec<u8> {
        queue
            .iter()
            .map(|p| match p.cmd {
                DeviceCommand::SetVolume { value } => value,
                _ => unreachable!(),
            })
            .collect()
    }

    #[test]
    fn pending_queue_keeps_order_and_drops_oldest_when_full() {
        let mut q = PendingQueue::new();
        for v in 1..=MAX_PENDING as u8 + 2 {
            enqueue_pending(&mut q, vol(v), "t");
        }
        assert_eq!(volumes(&q), vec![3, 4, 5, 6, 7]);
    }

    #[test]
    fn interrupted_command_goes_first_until_max_attempts() {
        let mut q = PendingQueue::new();
        enqueue_pending(&mut q, vol(2), "t");
        requeue_interrupted(&mut q, vol(1), "t");
        assert_eq!(volumes(&q), vec![1, 2]);
        assert_eq!(q[0].attempts, 1);

        // Cut off a second time: given up.
        let again = q.pop_front().unwrap();
        requeue_interrupted(&mut q, again, "t");
        assert_eq!(volumes(&q), vec![2]);
    }

    #[test]
    fn requeue_respects_capacity() {
        let mut q = PendingQueue::new();
        for v in 1..=MAX_PENDING as u8 {
            enqueue_pending(&mut q, vol(v), "t");
        }
        requeue_interrupted(&mut q, vol(0), "t");
        assert_eq!(volumes(&q), vec![0, 1, 2, 3, 4]);
    }
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn supervise_restarts_after_panic() {
        let runs = Arc::new(AtomicUsize::new(0));
        let panics = Arc::new(AtomicUsize::new(0));
        let r = runs.clone();
        let p = panics.clone();
        let done = tokio::time::timeout(
            Duration::from_secs(5),
            supervise(
                "test".into(),
                move || {
                    let r = r.clone();
                    async move {
                        if r.fetch_add(1, Ordering::SeqCst) < 2 {
                            panic!("boom");
                        }
                    }
                },
                move || {
                    p.fetch_add(1, Ordering::SeqCst);
                    true
                },
                Duration::from_millis(10),
            ),
        )
        .await;
        assert!(done.is_ok(), "supervisor should end after a normal exit");
        assert_eq!(runs.load(Ordering::SeqCst), 3);
        assert_eq!(panics.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn supervise_stops_when_on_panic_declines() {
        let runs = Arc::new(AtomicUsize::new(0));
        let r = runs.clone();
        supervise(
            "test".into(),
            move || {
                let r = r.clone();
                async move {
                    r.fetch_add(1, Ordering::SeqCst);
                    panic!("boom");
                }
            },
            || false,
            Duration::from_millis(10),
        )
        .await;
        assert_eq!(runs.load(Ordering::SeqCst), 1);
    }

    /// The pattern used by `spawn_device_thread`: a command queued before a panic
    /// is still delivered to the restarted loop.
    #[tokio::test]
    async fn command_receiver_survives_panic() {
        let (tx, rx) = channel::<u32>(4);
        let rx = Arc::new(Mutex::new(rx));
        let got = Arc::new(AtomicUsize::new(0));
        let g = got.clone();
        tx.send(1).await.unwrap();
        tx.send(2).await.unwrap();
        drop(tx);
        let done = tokio::time::timeout(
            Duration::from_secs(5),
            supervise(
                "test".into(),
                move || {
                    let rx = rx.clone();
                    let g = g.clone();
                    async move {
                        let mut rx = rx.lock().await;
                        while let Some(v) = rx.recv().await {
                            g.fetch_add(1, Ordering::SeqCst);
                            if v == 1 {
                                panic!("boom");
                            }
                        }
                    }
                },
                || true,
                Duration::from_millis(10),
            ),
        )
        .await;
        assert!(done.is_ok());
        assert_eq!(got.load(Ordering::SeqCst), 2);
    }
}
