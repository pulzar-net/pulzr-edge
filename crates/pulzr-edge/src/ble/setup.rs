//! The setup service: a GATT service a phone app connects to while the
//! gateway is waiting to be set up, and an advertisement that finds it.
//!
//! It is only a transport. The gateway's own helper (`pulzr-edge ble-setup`'s
//! command)
//! decides whether to advertise and what every value says, and does every
//! write; this moves bytes between the phone and that command:
//!
//! | `command …`        | when                                  | gives                       |
//! |--------------------|---------------------------------------|-----------------------------|
//! | `status`           | every `poll`, and after a write       | JSON, see [`Status`]        |
//! | `bundle <file>`    | the last chunk of `bundle` is written | its output is not read      |
//! | `wifi-scan <max>`  | `wifi_scan` is written                | the value, at most max bytes |
//! | `wifi-set`         | `wifi_set` is written (value on stdin) | its output is not read     |
//! | `hello <nonce>`    | `hello` is written with the nonce     | the value, notified         |
//!
//! The command reports what happened in its next `status`, which is what the
//! phone sees, so there is one place that says how the gateway is doing.

use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use bluetooth_adv::Uuid;
use bluetooth_host::gatt::server::{Access, CharacteristicDef, ServiceDef};
use bluetooth_host::{AdvertisingParams, Host, HostEvent, Role};
use serde::Deserialize;
use serde_json::Value;
use tokio::io::AsyncWriteExt;

/// How the service runs.
#[derive(Debug, Clone)]
pub struct SetupCfg {
    /// The helper that owns the service's meaning (see the module docs).
    pub command: PathBuf,
    /// How often to ask it for `status`.
    pub poll: Duration,
}

/// The name in the advertisement.
pub const NAME: &str = "Pulzar";

/// The UUIDs: `5a11XXXX-3adf-46a6-8bef-8eedb30a9db7`, `0000` the service.
pub const BASE: [u8; 16] = [
    0x5a, 0x11, 0x00, 0x00, 0x3a, 0xdf, 0x46, 0xa6, 0x8b, 0xef, 0x8e, 0xed, 0xb3, 0x0a, 0x9d, 0xb7,
];
pub const SERVICE: u16 = 0x0000;
pub const IDENTITY: u16 = 0x0001;
pub const BUNDLE: u16 = 0x0002;
pub const WIFI_SCAN: u16 = 0x0003;
pub const WIFI_SET: u16 = 0x0004;
pub const STATE: u16 = 0x0005;
pub const HELLO: u16 = 0x0006;

/// The largest bundle the phone may send.
const BUNDLE_MAX: usize = 8192;
/// A characteristic value (ATT's limit).
const VALUE_MAX: usize = 512;
/// `bundle` chunk header bits.
const FIRST: u8 = 0x01;
const LAST: u8 = 0x02;
/// The app's nonce for `hello`: what the gateway signs, and nothing that
/// could read as an option on the helper's command line.
fn nonce_ok(v: &[u8]) -> bool {
    (1..=64).contains(&v.len())
        && v[0] != b'-'
        && v.iter()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(c))
}

pub fn uuid(n: u16) -> Uuid {
    let mut b = BASE;
    b[2..4].copy_from_slice(&n.to_be_bytes());
    Uuid::Uuid128(b)
}

/// What `command status` prints.
#[derive(Debug, Default, Deserialize)]
pub struct Status {
    /// Offer the service and advertise it.
    #[serde(default)]
    pub advertise: bool,
    /// Hex, put in the scan response as service data for the service UUID
    /// (13 bytes at most).
    #[serde(default)]
    pub service_data: String,
    /// The `identity` value, as JSON.
    #[serde(default)]
    pub identity: Value,
    /// The `state` value, as JSON; notified when it changes.
    #[serde(default)]
    pub state: Value,
}

/// The legacy advertisement: flags, the service UUID, the name.
pub fn advert(name: &str) -> Vec<u8> {
    let mut d = vec![0x02, 0x01, 0x06, 0x11, 0x07];
    d.extend(uuid(SERVICE).to_le_bytes());
    let name = &name.as_bytes()[..name.len().min(8)];
    d.push(name.len() as u8 + 1);
    d.push(0x09);
    d.extend_from_slice(name);
    d
}

/// The scan response: service data for the service UUID.
pub fn scan_response(service_data: &str) -> Vec<u8> {
    let data = hex::decode(service_data).unwrap_or_default();
    let data = &data[..data.len().min(13)];
    let mut d = vec![17 + data.len() as u8, 0x21];
    d.extend(uuid(SERVICE).to_le_bytes());
    d.extend_from_slice(data);
    d
}

/// `bundle` writes put together: each starts with a header byte (FIRST
/// starts over, LAST ends it). `Some` with the whole bundle on the last.
#[derive(Default)]
pub struct Chunks {
    buf: Vec<u8>,
    open: bool,
}

impl Chunks {
    pub fn add(&mut self, write: &[u8]) -> Result<Option<Vec<u8>>, &'static str> {
        let Some((&head, data)) = write.split_first() else {
            return Err("empty write");
        };
        if head & FIRST != 0 {
            self.buf.clear();
            self.open = true;
        }
        if !self.open {
            return Err("a chunk before the first");
        }
        if self.buf.len() + data.len() > BUNDLE_MAX {
            self.buf.clear();
            self.open = false;
            return Err("bundle too long");
        }
        self.buf.extend_from_slice(data);
        if head & LAST != 0 {
            self.open = false;
            return Ok(Some(std::mem::take(&mut self.buf)));
        }
        Ok(None)
    }
}

struct Running {
    start: u16,
    identity: u16,
    bundle: u16,
    wifi_scan: u16,
    wifi_set: u16,
    state: u16,
    hello: u16,
    adv: Option<u8>,
}

/// Runs the service on `host` until the host stops; returns why.
pub async fn run(cfg: SetupCfg, host: Host) -> String {
    let mut events = host.events();
    let mut tick = tokio::time::interval(cfg.poll.max(Duration::from_millis(200)));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut s = Setup {
        cfg,
        host,
        running: None,
        chunks: Chunks::default(),
        state: Vec::new(),
        scan_response: Vec::new(),
    };
    loop {
        tokio::select! {
            _ = tick.tick() => s.refresh().await,
            e = events.recv() => match e {
                Ok(HostEvent::GattWrite { attribute, value, .. }) => s.write(attribute, value).await,
                // A legacy set stops for good when a phone connects; a
                // connection that ends leaves the gateway to be found again.
                Ok(HostEvent::Connected(c)) if c.role() == Role::Peripheral => s.readvertise().await,
                Ok(HostEvent::Disconnected { .. }) => s.readvertise().await,
                Ok(HostEvent::Stopped(reason)) => return reason,
                Ok(_) => {}
                // ponytail: the setup task shares the host's event channel with
                // the scanner's adverts; a write is lost only if it lands while
                // a helper runs for longer than 1024 adverts take to arrive.
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                Err(_) => return "host event channel closed".into(),
            },
        }
    }
}

struct Setup {
    cfg: SetupCfg,
    host: Host,
    running: Option<Running>,
    chunks: Chunks,
    state: Vec<u8>,
    scan_response: Vec<u8>,
}

impl Setup {
    async fn refresh(&mut self) {
        let status = match helper(&self.cfg, &["status"], None).await {
            Some(out) => serde_json::from_slice::<Status>(&out).unwrap_or_else(|e| {
                tracing::warn!(error = %e, "setup status");
                Status::default()
            }),
            None => return,
        };
        let state = serde_json::to_vec(&status.state).unwrap_or_default();
        if !status.advertise {
            if let Some(r) = self.running.take() {
                // The phone hears how it ended before the service goes.
                let server = self.host.gatt_server();
                let _ = server.notify(r.state, &state).await;
                // Long enough for a phone to read it whole.
                tokio::time::sleep(Duration::from_secs(3)).await;
                if let Some(a) = r.adv {
                    let _ = self.host.stop_advertising(a).await;
                }
                let _ = server.remove(r.start).await;
                tracing::info!("setup service stopped");
            }
            return;
        }
        if self.running.is_none() {
            match self.add().await {
                Ok(r) => {
                    tracing::info!("setup service offered");
                    self.running = Some(r);
                }
                Err(e) => {
                    tracing::warn!(error = %e, "setup service");
                    return;
                }
            }
        }
        let server = self.host.gatt_server();
        let r = self.running.as_ref().expect("added above");
        let _ = server.set(
            r.identity,
            &serde_json::to_vec(&status.identity).unwrap_or_default(),
        );
        if state != self.state {
            let _ = server.notify(r.state, &state).await;
            self.state = state;
        }
        let sr = scan_response(&status.service_data);
        let stale = r.adv.is_none() || sr != self.scan_response;
        if stale {
            self.scan_response = sr;
            self.readvertise().await;
        }
    }

    async fn add(&self) -> bluetooth_host::Result<Running> {
        let ch = |n: u16, props: &[&str], read: Access, write: Access| CharacteristicDef {
            uuid: uuid(n),
            properties: props.iter().map(|p| p.to_string()).collect(),
            read,
            write,
            value: vec![],
            max_len: VALUE_MAX,
            description: None,
            descriptors: vec![],
        };
        use Access::{Never, Open};
        let h = self
            .host
            .gatt_server()
            .add(&ServiceDef {
                uuid: uuid(SERVICE),
                primary: true,
                characteristics: vec![
                    ch(IDENTITY, &["read"], Open, Never),
                    ch(BUNDLE, &["write"], Never, Open),
                    ch(WIFI_SCAN, &["read", "write", "notify"], Open, Open),
                    ch(WIFI_SET, &["write"], Never, Open),
                    ch(STATE, &["read", "notify"], Open, Never),
                    ch(HELLO, &["read", "write", "notify"], Open, Open),
                ],
            })
            .await?;
        let v = |i: usize| h.characteristics[i].1;
        Ok(Running {
            start: h.start,
            identity: v(0),
            bundle: v(1),
            wifi_scan: v(2),
            wifi_set: v(3),
            state: v(4),
            hello: v(5),
            adv: None,
        })
    }

    async fn readvertise(&mut self) {
        let Some(r) = self.running.as_mut() else {
            return;
        };
        if let Some(a) = r.adv.take() {
            let _ = self.host.stop_advertising(a).await;
        }
        let params = AdvertisingParams {
            connectable: true,
            scannable: true,
            legacy: Some(true),
            interval_min_ms: 200,
            interval_max_ms: 300,
            ..AdvertisingParams::default()
        };
        match self
            .host
            .advertise(&params, &advert(NAME), &self.scan_response)
            .await
        {
            Ok(a) => r.adv = Some(a),
            Err(e) => tracing::warn!(error = %e, "setup advertising"),
        }
    }

    async fn write(&mut self, attribute: u16, value: Vec<u8>) {
        let Some(r) = self.running.as_ref() else {
            return;
        };
        let server = self.host.gatt_server();
        if attribute == r.bundle {
            let _ = server.set(r.bundle, &[]);
            match self.chunks.add(&value) {
                Ok(Some(bundle)) => {
                    let path = std::env::temp_dir()
                        .join(format!(".pulzr-setup-bundle-{}", std::process::id()));
                    if write_private(&path, &bundle).is_ok() {
                        let p = path.to_string_lossy().into_owned();
                        helper(&self.cfg, &["bundle", &p], None).await;
                    }
                    let _ = std::fs::remove_file(&path);
                }
                Ok(None) => return,
                Err(e) => tracing::warn!(error = e, "setup bundle"),
            }
        } else if attribute == r.wifi_scan {
            let max = VALUE_MAX.to_string();
            if let Some(mut out) = helper(&self.cfg, &["wifi-scan", &max], None).await {
                out.truncate(VALUE_MAX);
                let _ = server.notify(r.wifi_scan, &out).await;
            }
            return;
        } else if attribute == r.hello {
            // A hello answers one nonce: never leave the last one to be read
            // as the answer to this.
            let _ = server.set(r.hello, &[]);
            if !nonce_ok(&value) {
                tracing::warn!("setup hello: not a nonce");
                return;
            }
            let nonce = String::from_utf8_lossy(&value).into_owned();
            if let Some(mut out) = helper(&self.cfg, &["hello", &nonce], None).await {
                out.truncate(VALUE_MAX);
                let _ = server.notify(r.hello, &out).await;
            }
            return;
        } else if attribute == r.wifi_set {
            // The passphrase is not kept in the database.
            let _ = server.set(r.wifi_set, &[]);
            helper(&self.cfg, &["wifi-set"], Some(&value)).await;
        } else {
            return;
        }
        self.refresh().await;
    }
}

/// Writes a file only its owner reads.
fn write_private(path: &std::path::Path, data: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    #[cfg(unix)]
    use std::os::unix::fs::OpenOptionsExt;
    let mut o = std::fs::OpenOptions::new();
    o.write(true).create(true).truncate(true);
    #[cfg(unix)]
    o.mode(0o600);
    o.open(path)?.write_all(data)
}

/// Runs the helper; its stdout when it exits 0.
async fn helper(cfg: &SetupCfg, args: &[&str], stdin: Option<&[u8]>) -> Option<Vec<u8>> {
    let mut cmd = tokio::process::Command::new(&cfg.command);
    cmd.args(args)
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!(error = %e, command = %cfg.command.display(), "setup helper");
            return None;
        }
    };
    if let (Some(data), Some(mut pipe)) = (stdin, child.stdin.take()) {
        let _ = pipe.write_all(data).await;
    }
    let out = match tokio::time::timeout(Duration::from_secs(60), child.wait_with_output()).await {
        Ok(Ok(o)) => o,
        _ => {
            tracing::warn!(args = ?args, "setup helper did not finish");
            return None;
        }
    };
    if !out.status.success() {
        tracing::warn!(args = ?args, stderr = %String::from_utf8_lossy(&out.stderr).trim(), "setup helper failed");
        return None;
    }
    Some(out.stdout)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuids_and_adverts_fit() {
        assert_eq!(
            uuid(STATE),
            Uuid::parse("5a110005-3adf-46a6-8bef-8eedb30a9db7").unwrap()
        );
        assert_eq!(advert("Pulzar").len(), 29);
        assert!(advert("a much longer name").len() <= 31);
        let sr = scan_response("869aee12599cc5bb");
        assert_eq!(sr.len(), 26);
        assert_eq!(sr[0] as usize, sr.len() - 1);
        assert!(scan_response(&"ab".repeat(40)).len() <= 31);
        // Parsed back the way a scanner reads it.
        let adv = bluetooth_adv::Advertisement::parse(&advert("Pulzar"));
        let v = serde_json::to_value(&adv).unwrap().to_string();
        assert!(v.contains("5a110000-3adf-46a6-8bef-8eedb30a9db7"), "{v}");
        assert!(v.contains("Pulzar"), "{v}");
    }

    #[test]
    fn bundle_chunks() {
        let mut c = Chunks::default();
        assert!(c.add(&[0x00, 1]).is_err(), "no first chunk yet");
        assert_eq!(c.add(&[FIRST, 1, 2]), Ok(None));
        assert_eq!(c.add(&[0x00, 3]), Ok(None));
        assert_eq!(c.add(&[LAST, 4]), Ok(Some(vec![1, 2, 3, 4])));
        assert_eq!(c.add(&[FIRST | LAST, 9]), Ok(Some(vec![9])));
        // Starting over drops a half-sent bundle.
        assert_eq!(c.add(&[FIRST, 1]), Ok(None));
        assert_eq!(c.add(&[FIRST | LAST, 2]), Ok(Some(vec![2])));
        let big = vec![0u8; 500];
        let mut first = vec![FIRST];
        first.extend(&big);
        let mut more = vec![0x00];
        more.extend(&big);
        c.add(&first).unwrap();
        let mut r = Ok(None);
        for _ in 0..20 {
            r = c.add(&more);
            if r.is_err() {
                break;
            }
        }
        assert_eq!(r, Err("bundle too long"));
    }

    #[test]
    fn nonces() {
        assert!(nonce_ok(b"1765100000.aB-9_x"));
        assert!(!nonce_ok(b""));
        assert!(!nonce_ok(b"-n"), "an option to the helper");
        assert!(!nonce_ok(b"a'b"));
        assert!(!nonce_ok(&[b'a'; 65]));
    }

    #[test]
    fn status_parses() {
        let s: Status = serde_json::from_str(
            r#"{"advertise":true,"service_data":"869aee12599cc5bb","identity":{"eui":"869aee12599cc5bb"},"state":{"state":"unadopted"}}"#,
        )
        .unwrap();
        assert!(s.advertise);
        assert_eq!(s.identity["eui"], "869aee12599cc5bb");
        let off: Status = serde_json::from_str(r#"{"advertise":false}"#).unwrap();
        assert!(!off.advertise);
    }
}
