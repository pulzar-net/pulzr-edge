//! GATT and advertising intents.
//!
//! | Key | Intent | Params | Answer |
//! |---|---|---|---|
//! | a device's `ble:` key | `gatt.discover` | `secure` | `delivered` when connected, `ok {services}` |
//! | a device's `ble:` key | `gatt.read` | `characteristic` (UUID), `service`, `secure` | `delivered`, `ok {value}` (base64) |
//! | a device's `ble:` key | `gatt.write` | `characteristic`, `value` (base64), `service`, `response` (default true), `secure` | `delivered`, `ok` |
//! | the controller's `ble:` key | `ble.advertise` | `data`, `scan_response` (base64 AD structures), `interval_ms`, `connectable`, `legacy` | `ok {set}` |
//! | the controller's `ble:` key | `ble.advertise.stop` | `set` | `ok` |
//! | the controller's `ble:` key | `ble.admit` | `macs` (12 hex each, the whole list), `active` | `ok {macs}` |
//! | the controller's `ble:` key | `ble.filter` | `sniff`, `min_rssi`, `companies` (u16 each), `names` (prefixes), `macs` (hex prefixes) | `ok` |
//!
//! `ble.admit` is Pulzr's list of the devices registered to this gateway's
//! organization: admitted past the configured prefixes, sent as soon as they
//! change, and (`active`) scanned with scan requests so their scan responses
//! arrive. Applied at once, without a restart; held until the process ends,
//! and Pulzr sends it again when the controller comes up.
//!
//! `ble.filter` puts what is sent in Pulzr's hands: from then on the
//! configured prefixes no longer admit anything, the registered devices are
//! always sent, and devices nobody registered only while `sniff` is on, past
//! the rules given (see [`super::window::Filter`]). Held like `ble.admit`.
//! Unknown fields are ignored, so a newer Pulzr can add rules.
//!
//! A device this gateway has not heard (in the last few thousand) answers
//! `failed undeliverable`: another gateway may reach it. One GATT operation
//! runs at a time; scanning goes on meanwhile.
//!
//! A codec's raw intents (`ble.scan`, `ble.write`, `ble.read`, `ble.notify`,
//! `ble.close`), which hold a connection across intents, are
//! [`super::session`]'s.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::Engine;
use bluetooth_adv::Uuid;
use bluetooth_host::{Address, AdvertisingParams, ConnectParams, Host, Report};
use pulzr_protocol as proto;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use super::key_for;
use super::session::{self, Job};
use crate::outbox::{now, Outbox};

/// Devices remembered for GATT intents.
const SEEN: usize = 4096;
/// The longest a GATT intent may take, connection included.
const OP_TIMEOUT: Duration = Duration::from_secs(60);

struct Attached {
    host: Host,
    controller: String,
}

/// The latest a device sent, for its GATT intents and `ble.scan`.
struct Seen {
    address: Address,
    connectable: bool,
    /// When it last advertised connectable.
    connectable_at: Option<Instant>,
    rssi: i8,
    data: Vec<u8>,
    at: Instant,
}

/// Heard advertising, but only non-connectable for this long since it last
/// advertised connectable: another central (a phone) holds its one
/// connection. Longer than a beacon's rotation between connectable and
/// non-connectable slots.
const HELD_AFTER: Duration = Duration::from_secs(5);

/// Where a device can be connected to.
pub(super) enum Reach {
    At(Address),
    /// Connected to another central now: try again later.
    Held,
    Unheard,
}

/// Answers the `ble:` keys' intents.
pub struct Router {
    enabled: bool,
    attached: Mutex<Option<Attached>>,
    seen: Mutex<HashMap<String, Seen>>,
    gatt: tokio::sync::Mutex<()>,
    /// One connection attempt at a time (the controller takes one).
    pub(super) connecting: tokio::sync::Mutex<()>,
    /// The workers holding devices' connections for their intents.
    pub(super) sessions: Mutex<HashMap<String, tokio::sync::mpsc::Sender<Job>>>,
    /// One `ble.smp.upload` at a time on this gateway.
    pub(super) smp_upload: tokio::sync::Mutex<()>,
    /// Where firmware images may come from, and where the one being
    /// installed is kept.
    pub(super) firmware: crate::config::FirmwareCfg,
    pub(super) images: Option<std::path::PathBuf>,
    /// The latest `ble.admit`.
    admit: tokio::sync::watch::Sender<Admit>,
}

/// Pulzr's registered devices for this gateway (`ble.admit`).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Admit {
    pub macs: Vec<[u8; 6]>,
    pub active: Option<bool>,
    /// The latest `ble.filter`; none until Pulzr sends one.
    pub filter: Option<super::window::Filter>,
}

#[derive(Deserialize)]
struct FilterParams {
    sniff: bool,
    #[serde(default)]
    min_rssi: Option<i8>,
    #[serde(default)]
    companies: Vec<u16>,
    #[serde(default)]
    names: Vec<String>,
    #[serde(default)]
    macs: Vec<String>,
}

/// At most this many entries in each of a filter's rules.
const MAX_RULES: usize = 64;

fn filter_params(p: Value) -> Result<super::window::Filter, String> {
    let p: FilterParams = serde_json::from_value(p).map_err(|e| e.to_string())?;
    if p.companies.len() > MAX_RULES || p.names.len() > MAX_RULES || p.macs.len() > MAX_RULES {
        return Err(format!("at most {MAX_RULES} entries a rule"));
    }
    if let Some(n) = p.names.iter().find(|n| n.is_empty() || n.len() > 32) {
        return Err(format!("name prefix {n:?}: 1 to 32 bytes"));
    }
    let macs = p
        .macs
        .iter()
        .map(|m| super::prefix(m).ok_or_else(|| format!("{m:?} is not a hex address prefix")))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(super::window::Filter {
        sniff: p.sniff,
        min_rssi: p.min_rssi,
        companies: p.companies,
        names: p.names,
        macs,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmitParams {
    macs: Vec<String>,
    active: Option<bool>,
}

/// At most this many registered devices: a car park's worth, many times over.
const MAX_ADMIT: usize = 4096;

fn admit_params(p: Value) -> Result<Admit, String> {
    let p: AdmitParams = serde_json::from_value(p).map_err(|e| e.to_string())?;
    if p.macs.len() > MAX_ADMIT {
        return Err(format!("at most {MAX_ADMIT} macs"));
    }
    let mut macs = p
        .macs
        .iter()
        .map(|m| {
            let h: String = m.chars().filter(|c| *c != ':' && *c != '-').collect();
            hex::decode(&h)
                .ok()
                .and_then(|b| <[u8; 6]>::try_from(b.as_slice()).ok())
                .ok_or_else(|| format!("{m:?} is not a MAC address"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    macs.sort_unstable();
    macs.dedup();
    Ok(Admit {
        macs,
        active: p.active,
        filter: None,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GattParams {
    characteristic: Option<String>,
    service: Option<String>,
    value: Option<String>,
    #[serde(default = "yes")]
    response: bool,
    #[serde(default)]
    secure: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdvertiseParams {
    data: String,
    scan_response: Option<String>,
    interval_ms: Option<u32>,
    #[serde(default)]
    connectable: bool,
    legacy: Option<bool>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StopParams {
    set: u8,
}

fn yes() -> bool {
    true
}

enum Op {
    Discover,
    Read(Uuid, Option<Uuid>),
    Write(Uuid, Option<Uuid>, Vec<u8>, bool),
}

fn b64(s: &str) -> Result<Vec<u8>, String> {
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .map_err(|e| format!("not base64: {e}"))
}

fn uuid(s: &Option<String>, what: &str) -> Result<Option<Uuid>, String> {
    s.as_deref()
        .map(|s| Uuid::parse(s).ok_or_else(|| format!("{what} {s:?} is not a UUID")))
        .transpose()
}

impl Router {
    pub fn new(enabled: bool) -> Self {
        Router {
            enabled,
            attached: Mutex::new(None),
            seen: Mutex::new(HashMap::new()),
            gatt: tokio::sync::Mutex::new(()),
            connecting: tokio::sync::Mutex::new(()),
            sessions: Mutex::new(HashMap::new()),
            smp_upload: tokio::sync::Mutex::new(()),
            firmware: Default::default(),
            images: None,
            admit: tokio::sync::watch::channel(Admit::default()).0,
        }
    }

    /// Pulzr's registered devices, as they change.
    pub fn admitted(&self) -> tokio::sync::watch::Receiver<Admit> {
        self.admit.subscribe()
    }

    /// The `[firmware]` hosts `ble.smp.upload` fetches from, and the
    /// directory it keeps the image in.
    pub fn with_firmware(
        mut self,
        firmware: crate::config::FirmwareCfg,
        images: std::path::PathBuf,
    ) -> Self {
        self.firmware = firmware;
        self.images = Some(images);
        self
    }

    /// The host is up.
    pub fn attach(&self, host: Host, controller: String) {
        *self.attached.lock().unwrap() = Some(Attached { host, controller });
    }

    /// The host went away.
    pub fn detach(&self) {
        self.attached.lock().unwrap().take();
    }

    /// Remembers where and what a device was heard, for its GATT intents
    /// and `ble.scan`.
    pub fn heard(&self, r: &Report) {
        let key = key_for(&r.device());
        let mut data = r.data.clone();
        if let Some(sr) = &r.scan_response {
            data.extend_from_slice(sr);
        }
        let mut s = self.seen.lock().unwrap();
        let connectable = r.connectable || s.get(&key).is_some_and(|x| x.connectable);
        let connectable_at = if r.connectable {
            Some(Instant::now())
        } else {
            s.get(&key).and_then(|x| x.connectable_at)
        };
        if !s.contains_key(&key) && s.len() >= SEEN {
            // ponytail: O(n) over SEEN on each newcomer once full; an LRU if it ever shows in a profile.
            if let Some(old) = s.iter().min_by_key(|(_, v)| v.at).map(|(k, _)| k.clone()) {
                s.remove(&old);
            }
        }
        s.insert(
            key,
            Seen {
                address: r.address,
                connectable,
                connectable_at,
                rssi: r.rssi,
                data,
                at: Instant::now(),
            },
        );
    }

    /// This gateway let go of a device's connection: it advertised
    /// non-connectable because of us, not another central.
    pub(super) fn released(&self, key: &str) {
        if let Some(s) = self.seen.lock().unwrap().get_mut(key) {
            s.connectable_at = Some(Instant::now());
        }
    }

    /// Where to connect to a device, or why not.
    pub(super) fn reach(&self, key: &str) -> Reach {
        let seen = self.seen.lock().unwrap();
        let Some(s) = seen.get(key).filter(|s| s.connectable) else {
            return Reach::Unheard;
        };
        match s.connectable_at {
            Some(c) if s.at.saturating_duration_since(c) >= HELD_AFTER => Reach::Held,
            _ => Reach::At(s.address),
        }
    }

    /// Devices heard within `window` that `want` takes, strongest first, as `ble.scan` answers them.
    pub(super) fn scan(
        &self,
        window: Duration,
        want: impl Fn(&bluetooth_adv::Advertisement, Option<&str>) -> bool,
    ) -> Vec<Value> {
        let mut found: Vec<(i8, Value)> = self
            .seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, s)| s.at.elapsed() <= window)
            .filter_map(|(k, s)| {
                let adv = bluetooth_adv::Advertisement::parse(&s.data);
                let name = adv.local_name.as_ref().map(|n| n.name.as_str());
                want(&adv, name).then(|| (s.rssi, session::device_json(k, s.rssi, &adv)))
            })
            .collect();
        found.sort_by_key(|(rssi, _)| std::cmp::Reverse(*rssi));
        found.into_iter().map(|(_, v)| v).collect()
    }

    pub(super) fn host_only(&self) -> Option<Host> {
        self.host().map(|(h, _)| h)
    }

    fn host(&self) -> Option<(Host, String)> {
        self.attached
            .lock()
            .unwrap()
            .as_ref()
            .map(|a| (a.host.clone(), a.controller.clone()))
    }

    fn handle(self: &Arc<Self>, out: &Outbox, key: &str, cmd: proto::Cmd) {
        let id = String::from(cmd.id.clone());
        let name = String::from(cmd.name.clone());
        let refuse = |reason: &str, detail: &str| {
            out.cmd_res(key, &id, "refused", Some(reason), Some(detail), None)
        };
        if cmd.v != proto::v1() {
            return refuse("invalid", "unsupported protocol version");
        }
        if !self.enabled {
            return refuse("unknown", "Bluetooth intents are off on this gateway");
        }
        if cmd
            .expires
            .as_ref()
            .is_some_and(|t| f64::from(t.clone()) < now())
        {
            return out.cmd_res(key, &id, "failed", Some("expired"), None, None);
        }
        let Some((host, controller)) = self.host() else {
            return out.cmd_res(
                key,
                &id,
                "failed",
                Some("undeliverable"),
                Some("the Bluetooth controller is not up"),
                None,
            );
        };
        let params = serde_json::to_value(&cmd.params).unwrap_or(Value::Null);
        let params = if params.is_null() { json!({}) } else { params };
        if session::OPS.contains(&name.as_str()) {
            let job = Job {
                key: key.to_string(),
                id: id.clone(),
                name,
                expires: cmd.expires.as_ref().map(|t| f64::from(t.clone())),
                params,
            };
            if job.name == "ble.scan" {
                out.cmd_res(key, &job.id, "queued", None, None, None);
                tokio::spawn(session::scan(self.clone(), out.clone(), job));
            } else {
                let target = job
                    .params
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or(key)
                    .to_string();
                if !target.starts_with("ble:") || target == controller {
                    return refuse("invalid", "id is a device's ble: key, as ble.scan gives it");
                }
                session::submit(self, out, target, job);
            }
            return;
        }
        let out = out.clone();
        let key = key.to_string();
        if key == controller {
            match name.as_str() {
                "ble.advertise" => {
                    let p: AdvertiseParams = match serde_json::from_value(params) {
                        Ok(p) => p,
                        Err(e) => return refuse("invalid", &e.to_string()),
                    };
                    let (data, sr) = match (
                        b64(&p.data),
                        p.scan_response.as_deref().map(b64).transpose(),
                    ) {
                        (Ok(d), Ok(s)) => (d, s.unwrap_or_default()),
                        (Err(e), _) | (_, Err(e)) => return refuse("invalid", &e),
                    };
                    let interval = p.interval_ms.unwrap_or(100).max(20);
                    let ap = AdvertisingParams {
                        connectable: p.connectable,
                        legacy: p.legacy,
                        interval_min_ms: interval,
                        interval_max_ms: interval + interval / 2,
                        ..AdvertisingParams::default()
                    };
                    tokio::spawn(async move {
                        match host.advertise(&ap, &data, &sr).await {
                            Ok(set) => {
                                let mut d = Map::new();
                                d.insert("set".into(), json!(set));
                                out.cmd_res(&key, &id, "ok", None, None, Some(d));
                            }
                            Err(e) => out.cmd_res(
                                &key,
                                &id,
                                "failed",
                                Some("error"),
                                Some(&e.to_string()),
                                None,
                            ),
                        }
                    });
                }
                "ble.advertise.stop" => {
                    let p: StopParams = match serde_json::from_value(params) {
                        Ok(p) => p,
                        Err(e) => return refuse("invalid", &e.to_string()),
                    };
                    tokio::spawn(async move {
                        match host.stop_advertising(p.set).await {
                            Ok(()) => out.cmd_res(&key, &id, "ok", None, None, None),
                            Err(e) => out.cmd_res(
                                &key,
                                &id,
                                "failed",
                                Some("error"),
                                Some(&e.to_string()),
                                None,
                            ),
                        }
                    });
                }
                "ble.admit" => match admit_params(params) {
                    Ok(a) => {
                        let n = a.macs.len();
                        self.admit.send_if_modified(|was| {
                            let changed = was.macs != a.macs || was.active != a.active;
                            was.macs = a.macs;
                            was.active = a.active;
                            changed
                        });
                        let mut d = Map::new();
                        d.insert("macs".into(), json!(n));
                        out.cmd_res(&key, &id, "ok", None, None, Some(d));
                    }
                    Err(e) => refuse("invalid", &e),
                },
                "ble.filter" => match filter_params(params) {
                    Ok(f) => {
                        self.admit.send_if_modified(|was| {
                            let changed = was.filter.as_ref() != Some(&f);
                            was.filter = Some(f);
                            changed
                        });
                        out.cmd_res(&key, &id, "ok", None, None, None);
                    }
                    Err(e) => refuse("invalid", &e),
                },
                _ => refuse(
                    "unknown",
                    "the controller takes ble.advertise, ble.advertise.stop, ble.admit and ble.filter",
                ),
            }
            return;
        }
        let p: GattParams = match serde_json::from_value(params) {
            Ok(p) => p,
            Err(e) => return refuse("invalid", &e.to_string()),
        };
        let op = match name.as_str() {
            "gatt.discover" => Op::Discover,
            "gatt.read" | "gatt.write" => {
                let (c, s) = match (
                    uuid(&p.characteristic, "characteristic"),
                    uuid(&p.service, "service"),
                ) {
                    (Ok(Some(c)), Ok(s)) => (c, s),
                    (Ok(None), _) => return refuse("invalid", "characteristic is required"),
                    (Err(e), _) | (_, Err(e)) => return refuse("invalid", &e),
                };
                if name == "gatt.read" {
                    Op::Read(c, s)
                } else {
                    match p.value.as_deref().map(b64) {
                        Some(Ok(v)) => Op::Write(c, s, v, p.response),
                        Some(Err(e)) => return refuse("invalid", &e),
                        None => return refuse("invalid", "value is required"),
                    }
                }
            }
            _ => {
                return refuse(
                    "unknown",
                    "a device takes gatt.discover, gatt.read and gatt.write",
                )
            }
        };
        let address = match self.reach(&key) {
            Reach::At(a) => a,
            Reach::Held => {
                return out.cmd_res(
                    &key,
                    &id,
                    "failed",
                    Some("busy"),
                    Some("the device is connected to another central now"),
                    None,
                )
            }
            Reach::Unheard => {
                return out.cmd_res(
                    &key,
                    &id,
                    "failed",
                    Some("undeliverable"),
                    Some("not heard connectable by this gateway"),
                    None,
                )
            }
        };
        out.cmd_res(&key, &id, "queued", None, None, None);
        let me = self.clone();
        let secure = p.secure;
        tokio::spawn(async move {
            let _one = me.gatt.lock().await;
            let r = tokio::time::timeout(
                OP_TIMEOUT,
                gatt(&host, &out, &key, &id, address, op, secure),
            )
            .await;
            match r {
                Ok(Ok(data)) => out.cmd_res(&key, &id, "ok", None, None, data),
                Ok(Err((reason, detail))) => {
                    out.cmd_res(&key, &id, "failed", Some(reason), Some(&detail), None)
                }
                Err(_) => out.cmd_res(&key, &id, "failed", Some("error"), Some("timed out"), None),
            }
        });
    }
}

type OpResult = Result<Option<Map<String, Value>>, (&'static str, String)>;

async fn gatt(
    host: &Host,
    out: &Outbox,
    key: &str,
    id: &str,
    address: Address,
    op: Op,
    secure: bool,
) -> OpResult {
    let conn = host
        .connect(address, &ConnectParams::default())
        .await
        .map_err(|e| ("undeliverable", format!("could not connect: {e}")))?;
    out.cmd_res(key, id, "delivered", None, None, None);
    let r = async {
        let err = |e: bluetooth_host::Error| ("error", e.to_string());
        if secure {
            conn.secure().await.map_err(err)?;
        }
        let g = conn.gatt();
        let _ = g.exchange_mtu(247).await;
        let find = |c: Uuid, s: Option<Uuid>| {
            let g = g.clone();
            async move {
                match s {
                    None => g.characteristic(c).await,
                    Some(s) => {
                        for svc in g.services_by_uuid(s).await? {
                            if let Some(ch) = g
                                .characteristics(&svc)
                                .await?
                                .into_iter()
                                .find(|x| x.uuid == c)
                            {
                                return Ok(ch);
                            }
                        }
                        Err(bluetooth_host::Error::InvalidParameter(format!(
                            "no characteristic {c} in {s}"
                        )))
                    }
                }
            }
        };
        match op {
            Op::Discover => {
                let services = g.discover().await.map_err(err)?;
                let mut d = Map::new();
                d.insert(
                    "services".into(),
                    serde_json::to_value(services).unwrap_or(Value::Null),
                );
                Ok(Some(d))
            }
            Op::Read(c, s) => {
                let ch = find(c, s).await.map_err(err)?;
                let v = g.read(ch.value_handle).await.map_err(err)?;
                let mut d = Map::new();
                d.insert(
                    "value".into(),
                    json!(base64::engine::general_purpose::STANDARD.encode(v)),
                );
                Ok(Some(d))
            }
            Op::Write(c, s, v, response) => {
                let ch = find(c, s).await.map_err(err)?;
                if response {
                    g.write(ch.value_handle, &v).await.map_err(err)?;
                } else {
                    g.write_without_response(ch.value_handle, &v)
                        .await
                        .map_err(err)?;
                }
                Ok(None)
            }
        }
    }
    .await;
    let _ = conn.disconnect().await;
    r
}

impl crate::mqtt::Dispatch for Arc<Router> {
    fn dispatch(&self, out: &Outbox, topic: &str, payload: &[u8]) {
        let prefix = format!("pulzr/a/{}/d/", out.adapter());
        let Some(key) = topic
            .strip_prefix(&prefix)
            .and_then(|t| t.strip_suffix("/cmd"))
        else {
            return;
        };
        if !key.starts_with("ble:") {
            return; // another module's device
        }
        let raw: Value = match serde_json::from_slice(payload) {
            Ok(v) => v,
            Err(e) => {
                tracing::warn!(topic, error = %e, "command is not JSON");
                return;
            }
        };
        match serde_json::from_value::<proto::Cmd>(raw.clone()) {
            Ok(cmd) => self.handle(out, key, cmd),
            Err(e) => match raw.get("id").and_then(Value::as_str) {
                Some(id) if proto::CmdResultId::try_from(id).is_ok() => out.cmd_res(
                    key,
                    id,
                    "refused",
                    Some("invalid"),
                    Some(&e.to_string()),
                    None,
                ),
                _ => tracing::warn!(topic, error = %e, "command without a usable id"),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(connectable: bool) -> Report {
        Report {
            address: "E1:D5:7D:EB:7A:76".parse().unwrap(),
            identity: None,
            rssi: -60,
            tx_power: None,
            primary_phy: bluetooth_host::Phy::Le1m,
            secondary_phy: None,
            sid: None,
            periodic_interval: None,
            connectable,
            scannable: true,
            directed: false,
            legacy: true,
            direct_address: None,
            data: vec![2, 1, 6],
            scan_response: None,
            truncated: false,
            time: std::time::SystemTime::now(),
        }
    }

    #[test]
    fn admit_lists_parse() {
        let a = admit_params(
            json!({"macs": ["E1:D5:7D:EB:7A:76", "e1d57deb7a76", "c0ffee000001"], "active": true}),
        )
        .unwrap();
        assert_eq!(a.macs.len(), 2, "sorted, deduplicated");
        assert_eq!(a.active, Some(true));
        assert!(admit_params(json!({"macs": ["e1d57deb7a"]})).is_err());
        assert!(admit_params(json!({"macs": [], "oui": []})).is_err());
    }

    #[test]
    fn filters_parse() {
        let f = filter_params(json!({"sniff": true, "min_rssi": -80, "companies": [76],
                                     "names": ["S7"], "macs": ["BC:57:29"], "later": 1}))
        .unwrap();
        assert!(f.sniff);
        assert_eq!(
            (f.min_rssi, f.companies, f.macs),
            (Some(-80), vec![76], vec![vec![0xbc, 0x57, 0x29]])
        );
        assert_eq!(
            filter_params(json!({"sniff": false})).unwrap(),
            super::super::window::Filter::default()
        );
        assert!(filter_params(json!({"sniff": true, "macs": ["bc5"]})).is_err());
        assert!(filter_params(json!({"sniff": true, "names": [""]})).is_err());
        assert!(filter_params(json!({"sniff": true, "companies": [70000]})).is_err());
        assert!(filter_params(json!({})).is_err(), "sniff is required");
    }

    #[test]
    fn a_device_advertising_non_connectable_for_a_while_is_held() {
        let r = Router::new(true);
        let key = "ble:e1d57dfffeeb7a76";
        assert!(matches!(r.reach(key), Reach::Unheard));
        r.heard(&report(false));
        assert!(matches!(r.reach(key), Reach::Unheard), "never connectable");
        r.heard(&report(true));
        r.heard(&report(false));
        assert!(
            matches!(r.reach(key), Reach::At(_)),
            "a beacon's other slot"
        );
        r.seen.lock().unwrap().get_mut(key).unwrap().connectable_at =
            Some(Instant::now() - HELD_AFTER);
        r.heard(&report(false));
        assert!(matches!(r.reach(key), Reach::Held), "a phone holds it");
        r.heard(&report(true));
        assert!(matches!(r.reach(key), Reach::At(_)), "let go");
    }
}
