//! The `ble.gatt` executor: a codec's raw Bluetooth intents, made by this
//! gateway for a device it heard, as a phone makes them (parkeze.net
//! docs/internal/phone.md, "Kinds: codec" and "Executors and capabilities").
//!
//! | Intent (cmd name) | Params | `ok` data |
//! |---|---|---|
//! | `ble.scan` | `services`, `name`, `timeout_ms` | `devices: [{id, name, rssi, adv: {manufacturer_b64?, service_data?, services?}}]` |
//! | `ble.write` | `id`, `service`, `char`, `b64`, `response` (default false) | none |
//! | `ble.read` | `id`, `service`, `char` | `b64` |
//! | `ble.notify` | `id`, `service`, `char`, `count`, `until_b64`, `timeout_ms` | `frames_b64` |
//! | `ble.close` | `id` | none |
//! | `ble.smp.upload`, `ble.smp.images` | see [`super::smp`] | |
//! | `ble.subscribe`, `ble.unsubscribe` | see [`super::stream`] | |
//!
//! Each intent is its own `cmd`, sent to the device's `ble:` key in the
//! order the codec gave them, as `ip.*` requests are. `id` is a device's
//! `ble:` key (what `ble.scan` answers); without one the cmd's own key is
//! meant.
//!
//! - One worker per device runs its intents in order and holds the
//!   connection between them, until `ble.close` or [`IDLE`] without one.
//! - Before an intent that touches the connection, every `ble.notify` for
//!   the device already waiting is subscribed, so the answer to a write is
//!   never missed even though the codec lists the notify after it. A round is
//!   published back to back, so it has all arrived by the time the
//!   connection is up. Notifications are kept per characteristic from the
//!   moment of subscription and `ble.notify` takes them in turn.
//! - `ble.scan` answers from what this gateway heard in the last
//!   `timeout_ms` (it scans all the time), waiting up to `timeout_ms` for a
//!   match when there is none yet. It needs `services` or `name`: a car park
//!   is full of phones, none of them ours to report. Nothing found is
//!   `failed undeliverable`, not an empty list: this gateway cannot find the
//!   device, and the round is the next executor's (a phone carried to it).
//! - A device this gateway has not heard, cannot reach, or lost answers
//!   `failed undeliverable`, which hands the round to the next executor.
//! - A device heard only non-connectable for a while (it advertises so while
//!   another central, a phone, holds its one connection) answers `failed
//!   busy` at once rather than timing out a connect: try again later.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use bluetooth_adv::{Advertisement, Uuid};
use bluetooth_host::{gatt::Characteristic, ConnEvent, ConnectParams, Connection};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tokio::sync::{broadcast, mpsc};

use super::commands::Router;
use crate::outbox::{now, Outbox};

/// A held connection closes after this long without an intent (the phone's 30 s).
pub const IDLE: Duration = Duration::from_secs(30);

/// How a connection is made: listening the whole time, for 25 s. A sensor
/// that saves its battery advertises every 10 s or so, and its connectable
/// adverts are the only moments it can be reached; the default's 10 s at half
/// duty missed one in two.
fn connect_params() -> ConnectParams {
    ConnectParams {
        scan_window_ms: 60,
        timeout_ms: 25_000,
        ..ConnectParams::default()
    }
}

/// The longest an intent may wait (`timeout_ms` at most 15 000).
const MAX_WAIT_MS: u64 = 15_000;
/// When an intent names no `timeout_ms` (the phone's 5 s).
const DEFAULT_WAIT_MS: u64 = 5_000;
/// Intents waiting per device before more are refused as busy.
const QUEUE: usize = 32;

pub const OPS: [&str; 9] = [
    "ble.scan",
    "ble.write",
    "ble.read",
    "ble.notify",
    "ble.close",
    "ble.smp.upload",
    "ble.smp.images",
    "ble.subscribe",
    "ble.unsubscribe",
];

pub struct Job {
    pub key: String,
    pub id: String,
    pub name: String,
    pub params: Value,
    pub expires: Option<f64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Target {
    // Routed on by the Router before the worker sees it.
    #[allow(dead_code)]
    id: Option<String>,
    service: Option<String>,
    char: Option<String>,
    b64: Option<String>,
    response: Option<bool>,
    count: Option<usize>,
    until_b64: Option<String>,
    timeout_ms: Option<u64>,
    // What the codec labels a step with; not the gateway's.
    #[allow(dead_code)]
    label: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Scan {
    #[serde(default)]
    services: Vec<String>,
    name: Option<String>,
    timeout_ms: Option<u64>,
    #[allow(dead_code)]
    label: Option<String>,
}

pub(super) type Fail = (&'static str, &'static str, String);

pub(super) fn invalid(d: impl Into<String>) -> Fail {
    ("refused", "invalid", d.into())
}
pub(super) fn undeliverable(d: impl Into<String>) -> Fail {
    ("failed", "undeliverable", d.into())
}
pub(super) fn error(d: impl Into<String>) -> Fail {
    ("failed", "error", d.into())
}
pub(super) fn busy(d: impl Into<String>) -> Fail {
    ("failed", "busy", d.into())
}

fn b64e(b: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(b)
}
fn b64d(s: &str) -> Result<Vec<u8>, Fail> {
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .map_err(|e| invalid(format!("not base64: {e}")))
}
fn wait(ms: Option<u64>) -> Duration {
    Duration::from_millis(ms.unwrap_or(DEFAULT_WAIT_MS).min(MAX_WAIT_MS))
}
fn uuid(s: &Option<String>, what: &str) -> Result<Uuid, Fail> {
    let s = s
        .as_deref()
        .ok_or_else(|| invalid(format!("{what} is required")))?;
    Uuid::parse(s).ok_or_else(|| invalid(format!("{what} {s:?} is not a UUID")))
}

/// The worker that runs `key`'s intents, started if there is none. Sent
/// under the map's lock, so a worker that is ending never drops one.
pub fn submit(router: &Arc<Router>, out: &Outbox, target: String, job: Job) {
    let (key, id) = (job.key.clone(), job.id.clone());
    let mut map = router.sessions.lock().unwrap();
    let tx = map.entry(target.clone()).or_insert_with(|| {
        let (tx, rx) = mpsc::channel(QUEUE);
        tokio::spawn(worker(router.clone(), out.clone(), target, rx));
        tx
    });
    if tx.try_send(job).is_ok() {
        out.cmd_res(&key, &id, "queued", None, None, None);
    } else {
        out.cmd_res(
            &key,
            &id,
            "failed",
            Some("busy"),
            Some("too many intents waiting"),
            None,
        );
    }
}

/// `ble.scan`: devices heard lately that offer one of `services` or whose
/// name starts with `name`, strongest first.
pub async fn scan(router: Arc<Router>, out: Outbox, job: Job) {
    let r = async {
        let p: Scan =
            serde_json::from_value(job.params.clone()).map_err(|e| invalid(e.to_string()))?;
        let services = p
            .services
            .iter()
            .map(|s| Uuid::parse(s).ok_or_else(|| invalid(format!("service {s:?} is not a UUID"))))
            .collect::<Result<Vec<_>, _>>()?;
        if services.is_empty() && p.name.is_none() {
            return Err(invalid("ble.scan on a gateway needs services or name"));
        }
        let window = wait(p.timeout_ms);
        let deadline = Instant::now() + window;
        loop {
            let found = router.scan(window, |data, name| {
                matches(data, name, &services, p.name.as_deref())
            });
            if !found.is_empty() {
                return Ok(found);
            }
            if Instant::now() >= deadline {
                return Err(undeliverable("no such device heard by this gateway"));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
    .await;
    match r {
        Ok(devices) => {
            let mut d = Map::new();
            d.insert("devices".into(), Value::Array(devices));
            out.cmd_res(&job.key, &job.id, "ok", None, None, Some(d));
        }
        Err((s, r, d)) => out.cmd_res(&job.key, &job.id, s, Some(r), Some(&d), None),
    }
}

fn matches(adv: &Advertisement, name: Option<&str>, services: &[Uuid], want: Option<&str>) -> bool {
    let offers = |u: &Uuid| {
        adv.services.iter().any(|s| s.uuid == *u) || adv.service_data.iter().any(|s| s.uuid == *u)
    };
    (!services.is_empty() && services.iter().any(offers))
        || want.is_some_and(|w| name.is_some_and(|n| n.starts_with(w)))
}

/// A device as `ble.scan` answers it, the phone's shape.
pub fn device_json(id: &str, rssi: i8, adv: &Advertisement) -> Value {
    let mut a = Map::new();
    if let Some(m) = adv.manufacturer_data.first() {
        // As a phone gives it: the company identifier (little-endian), then the data.
        let mut b = m.company_id.to_le_bytes().to_vec();
        b.extend_from_slice(&m.data);
        a.insert("manufacturer_b64".into(), json!(b64e(&b)));
    }
    if !adv.service_data.is_empty() {
        let sd: Map<String, Value> = adv
            .service_data
            .iter()
            .map(|s| (s.uuid.to_string(), json!(b64e(&s.data))))
            .collect();
        a.insert("service_data".into(), Value::Object(sd));
    }
    if !adv.services.is_empty() {
        a.insert(
            "services".into(),
            json!(adv
                .services
                .iter()
                .map(|s| s.uuid.to_string())
                .collect::<Vec<_>>()),
        );
    }
    json!({
        "id": id,
        "name": adv.local_name.as_ref().map(|n| n.name.clone()),
        "rssi": rssi,
        "adv": a,
    })
}

/// A connection held for a device's intents.
pub(super) struct Held {
    pub(super) conn: Connection,
    pub(super) events: broadcast::Receiver<ConnEvent>,
    chars: HashMap<(Uuid, Uuid), Characteristic>,
    subscribed: HashSet<u16>,
    pub(super) frames: HashMap<u16, VecDeque<Vec<u8>>>,
    /// Characteristics being streamed (`ble.subscribe`), by value handle.
    pub(super) streams: HashMap<u16, super::stream::Stream>,
    pub(super) lost: bool,
}

impl Held {
    /// Takes what arrived since last asked.
    pub(super) fn pump(&mut self) {
        loop {
            match self.events.try_recv() {
                Ok(e) => self.event(e),
                Err(broadcast::error::TryRecvError::Lagged(n)) => {
                    tracing::warn!(dropped = n, "Bluetooth notifications dropped");
                }
                Err(_) => return,
            }
        }
    }

    pub(super) fn event(&mut self, e: ConnEvent) {
        match e {
            ConnEvent::Notification { handle, value, .. } if self.streams.contains_key(&handle) => {
                self.streams.get_mut(&handle).expect("checked").push(&value);
            }
            ConnEvent::Notification { handle, value, .. } if self.subscribed.contains(&handle) => {
                self.frames.entry(handle).or_default().push_back(value);
            }
            ConnEvent::Disconnected(_) => self.lost = true,
            _ => {}
        }
    }

    pub(super) async fn char(&mut self, service: Uuid, c: Uuid) -> Result<Characteristic, Fail> {
        if let Some(ch) = self.chars.get(&(service, c)) {
            return Ok(ch.clone());
        }
        let g = self.conn.gatt();
        let err = |e: bluetooth_host::Error| error(e.to_string());
        for svc in g.services_by_uuid(service).await.map_err(err)? {
            for mut ch in g.characteristics(&svc).await.map_err(err)? {
                if ch.uuid == c {
                    ch.descriptors = g.descriptors(&ch).await.map_err(err)?;
                    self.chars.insert((service, c), ch.clone());
                    return Ok(ch);
                }
            }
        }
        Err(error(format!(
            "the device has no characteristic {c} in service {service}"
        )))
    }

    /// Notifications off for a handle `subscribe` turned on.
    pub(super) async fn unsubscribe(&mut self, handle: u16) {
        if !self.subscribed.remove(&handle) {
            return;
        }
        self.frames.remove(&handle);
        let ch = self
            .chars
            .values()
            .find(|c| c.value_handle == handle)
            .cloned();
        if let Some(ch) = ch {
            let _ = self.conn.gatt().subscribe(&ch, false, false).await;
        }
    }

    pub(super) async fn subscribe(&mut self, service: Uuid, c: Uuid) -> Result<u16, Fail> {
        let ch = self.char(service, c).await?;
        if self.subscribed.insert(ch.value_handle) {
            if let Err(e) = self.conn.gatt().subscribe(&ch, true, false).await {
                self.subscribed.remove(&ch.value_handle);
                return Err(error(e.to_string()));
            }
        }
        Ok(ch.value_handle)
    }
}

async fn worker(router: Arc<Router>, out: Outbox, target: String, mut rx: mpsc::Receiver<Job>) {
    let mut held: Option<Held> = None;
    let mut waiting: VecDeque<Job> = VecDeque::new();
    loop {
        // While a stream runs: its batches, and no idle close.
        while waiting.is_empty() && held.as_ref().is_some_and(|h| !h.streams.is_empty()) {
            let h = held.as_mut().expect("checked");
            tokio::select! {
                j = rx.recv() => match j {
                    Some(j) => waiting.push_back(j),
                    None => break,
                },
                e = h.events.recv() => match e {
                    Ok(e) => h.event(e),
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!(dropped = n, "Bluetooth notifications dropped");
                    }
                    Err(_) => h.lost = true,
                },
                _ = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
            super::stream::service(&out, &target, &mut held, None).await;
            if held.as_ref().is_some_and(|h| h.lost) {
                held = None;
                router.released(&target);
            }
        }
        if waiting.is_empty() {
            match tokio::time::timeout(IDLE, rx.recv()).await {
                Ok(Some(j)) => waiting.push_back(j),
                Ok(None) => break,
                Err(_) => {
                    // Idle: end, unless one arrived as the time ran out.
                    let mut map = router.sessions.lock().unwrap();
                    match rx.try_recv() {
                        Ok(j) => waiting.push_back(j),
                        Err(_) => {
                            map.remove(&target);
                            break;
                        }
                    }
                }
            }
        }
        while let Ok(j) = rx.try_recv() {
            waiting.push_back(j);
        }
        let job = waiting.pop_front().expect("one waiting");
        if job.expires.is_some_and(|t| t < now()) {
            out.cmd_res(&job.key, &job.id, "failed", Some("expired"), None, None);
            continue;
        }
        let had = held.is_some();
        let r = if job.name.starts_with("ble.smp.") {
            super::smp::run(&router, &out, &target, &mut held, &job).await
        } else if job.name.ends_with("subscribe") {
            super::stream::run(&router, &out, &target, &mut held, &job).await
        } else {
            if job.name == "ble.close" {
                super::stream::service(&out, &target, &mut held, Some("closed")).await;
            }
            run(&router, &target, &mut held, &job, &mut waiting, &mut rx).await
        };
        super::stream::service(&out, &target, &mut held, None).await;
        if held.as_ref().is_some_and(|h| h.lost) {
            held = None;
        }
        if had && held.is_none() {
            router.released(&target);
        }
        match r {
            Ok(data) => out.cmd_res(&job.key, &job.id, "ok", None, None, data),
            Err((s, r, d)) => out.cmd_res(&job.key, &job.id, s, Some(r), Some(&d), None),
        }
    }
    if let Some(h) = held {
        let _ = h.conn.disconnect().await;
        router.released(&target);
    }
}

async fn run(
    router: &Router,
    target: &str,
    held: &mut Option<Held>,
    job: &Job,
    waiting: &mut VecDeque<Job>,
    rx: &mut mpsc::Receiver<Job>,
) -> Result<Option<Map<String, Value>>, Fail> {
    let p: Target =
        serde_json::from_value(job.params.clone()).map_err(|e| invalid(e.to_string()))?;
    if job.name == "ble.close" {
        if let Some(h) = held.take() {
            let _ = h.conn.disconnect().await;
        }
        return Ok(None);
    }
    let (service, c) = (uuid(&p.service, "service")?, uuid(&p.char, "char")?);
    let write = match job.name.as_str() {
        "ble.write" => Some(b64d(
            p.b64.as_deref().ok_or_else(|| invalid("b64 is required"))?,
        )?),
        _ => None,
    };
    let until = p.until_b64.as_deref().map(b64d).transpose()?;

    let h = connect(router, target, held).await?;

    // Every notify already waiting listens before this intent acts.
    while let Ok(j) = rx.try_recv() {
        waiting.push_back(j);
    }
    let later: Vec<(Uuid, Uuid)> = waiting
        .iter()
        .filter(|j| j.name == "ble.notify")
        .filter_map(|j| serde_json::from_value::<Target>(j.params.clone()).ok())
        .filter_map(|t| Some((uuid(&t.service, "").ok()?, uuid(&t.char, "").ok()?)))
        .collect();
    for (s, ch) in later {
        // A failure here is the notify's own to report, when its turn comes.
        let _ = h.subscribe(s, ch).await;
    }

    let gone = |e: bluetooth_host::Error| match e {
        bluetooth_host::Error::Disconnected => undeliverable("the device disconnected"),
        e => error(e.to_string()),
    };
    match job.name.as_str() {
        "ble.write" => {
            let ch = h.char(service, c).await?;
            let v = write.expect("b64");
            if p.response.unwrap_or(false) {
                h.conn
                    .gatt()
                    .write(ch.value_handle, &v)
                    .await
                    .map_err(gone)?;
            } else {
                h.conn
                    .gatt()
                    .write_without_response(ch.value_handle, &v)
                    .await
                    .map_err(gone)?;
            }
            Ok(None)
        }
        "ble.read" => {
            let ch = h.char(service, c).await?;
            let v = h.conn.gatt().read(ch.value_handle).await.map_err(gone)?;
            let mut d = Map::new();
            d.insert("b64".into(), json!(b64e(&v)));
            Ok(Some(d))
        }
        _ => {
            let handle = h.subscribe(service, c).await?;
            let want = p
                .count
                .unwrap_or(if until.is_some() { usize::MAX } else { 1 });
            let deadline = tokio::time::Instant::now() + wait(p.timeout_ms);
            let mut got: Vec<Vec<u8>> = Vec::new();
            'frames: while got.len() < want {
                h.pump();
                while let Some(f) = h.frames.get_mut(&handle).and_then(VecDeque::pop_front) {
                    let last = until.as_ref().is_some_and(|u| contains(&f, u));
                    got.push(f);
                    if last || got.len() >= want {
                        break 'frames;
                    }
                }
                if h.lost {
                    return Err(undeliverable("the device disconnected"));
                }
                match tokio::time::timeout_at(deadline, h.events.recv()).await {
                    Ok(Ok(e)) => h.event(e),
                    Ok(Err(broadcast::error::RecvError::Lagged(_))) => {}
                    Ok(Err(_)) => h.lost = true,
                    Err(_) => return Err(error(format!("timed out with {} frames", got.len()))),
                }
            }
            let mut d = Map::new();
            d.insert(
                "frames_b64".into(),
                json!(got.iter().map(|f| b64e(f)).collect::<Vec<_>>()),
            );
            Ok(Some(d))
        }
    }
}

/// The device's held connection, made if there is none. One that dropped
/// is `undeliverable`: what was set up on it (a device's own
/// authentication, say) went with it.
pub(super) async fn connect<'h>(
    router: &Router,
    target: &str,
    held: &'h mut Option<Held>,
) -> Result<&'h mut Held, Fail> {
    if held
        .as_ref()
        .is_some_and(|h| h.lost || !h.conn.is_connected())
    {
        *held = None;
        return Err(undeliverable("the device disconnected"));
    }
    if held.is_none() {
        let address = match router.reach(target) {
            super::commands::Reach::At(a) => a,
            // Its one connection is taken (a phone, another gateway): the
            // 25 s connect would only time out. `busy` costs no attempt.
            super::commands::Reach::Held => {
                return Err(busy("the device is connected to another central now"))
            }
            super::commands::Reach::Unheard => {
                return Err(undeliverable("not heard connectable by this gateway"))
            }
        };
        let host = router
            .host_only()
            .ok_or_else(|| undeliverable("the Bluetooth controller is not up"))?;
        let conn = {
            let _one = router.connecting.lock().await;
            // The scan pauses while the connection is made, as BlueZ does. With
            // both on at full duty the controller shares the radio between them,
            // and a Realtek dongle heard every advert of a sensor for 25 s and
            // connected on none of them.
            let scan = host.scan_config();
            if scan.is_some() {
                let _ = host.stop_scan().await;
            }
            let made = host.connect(address, &connect_params()).await;
            if let Some(scan) = scan {
                let _ = host.start_scan(scan).await;
            }
            made.map_err(|e| undeliverable(format!("could not connect: {e}")))?
        };
        let events = conn.events();
        let _ = conn.gatt().exchange_mtu(247).await;
        *held = Some(Held {
            conn,
            events,
            chars: HashMap::new(),
            subscribed: HashSet::new(),
            frames: HashMap::new(),
            streams: HashMap::new(),
            lost: false,
        });
    }
    Ok(held.as_mut().expect("connected"))
}

fn contains(hay: &[u8], needle: &[u8]) -> bool {
    needle.is_empty() || hay.windows(needle.len()).any(|w| w == needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_matches_and_answers_as_a_phone() {
        // Eddystone service data (KSensor) with a manufacturer record.
        let raw = hex::decode(
            "020106 1116aafe21001b0bb81980ffff0002000301 05ff1a0b0102".replace(' ', ""),
        )
        .unwrap();
        let adv = Advertisement::parse(&raw);
        let feaa = Uuid::parse("feaa").unwrap();
        assert!(matches(&adv, None, &[feaa], None));
        assert!(!matches(&adv, None, &[Uuid::parse("fea0").unwrap()], None));
        assert!(matches(&adv, Some("KBPro_1"), &[], Some("KBPro")));
        assert!(!matches(&adv, None, &[], Some("KBPro")));
        let d = device_json("ble:bc5729fffe000001", -61, &adv);
        assert_eq!(d["id"], "ble:bc5729fffe000001");
        assert_eq!(
            d["adv"]["service_data"]["feaa"],
            b64e(&hex::decode("21001b0bb81980ffff0002000301").unwrap())
        );
        assert_eq!(
            d["adv"]["manufacturer_b64"],
            b64e(&[0x1a, 0x0b, 0x01, 0x02])
        );
        assert!(d["name"].is_null());
    }

    #[test]
    fn until_is_found_anywhere_in_a_frame() {
        assert!(contains(b"{\"ok\":1}\r", b"}\r"));
        assert!(!contains(b"{\"ok\":1", b"}\r"));
    }
}
