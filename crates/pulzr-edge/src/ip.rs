//! IP requests for devices on the gateway's LAN (pulzr-protocol README, "IP
//! requests"): `ip.http`, `ip.tcp` and `ip.udp` for an `ext:` key, made
//! against the address the platform names and run in order per device.
//!
//! Nothing here knows a device. A device type's codec, in the platform, turns
//! a command into these requests and reads their answers, as a Zigbee codec
//! does with frames; this only makes them, inside fences:
//!
//! - only to an address on one of the LAN's subnets (`[ip] lan`, the bridge's
//!   own addresses with their prefixes), never the gateway's own address, the
//!   subnet's network or broadcast address, or anything beyond the LAN; or to
//!   an accessory's own address (`[ip] accessory`: the router of a USB
//!   Ethernet uplink, such as a cellular stick in its router mode), out of
//!   that uplink's interface alone, whatever the routes say; or to a device
//!   on a network joined for a round (`ip.wifi.join`), while joined;
//! - no redirects followed and no proxy, so an answer cannot send a request
//!   somewhere else;
//! - at most 30 s and 48 KiB a request, so an answer fits a 64 KiB message;
//! - nothing of a request or its answer in the log: a device's login rides in
//!   them.
//!
//! Runs as its own process, `pulzr-edge ip <config.toml>`, with its own buffer
//! and MQTT session (client id `<adapter>-ip`) under the same adapter.

use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Result};
use base64::Engine;
use pulzr_protocol as proto;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

use crate::outbox::{now, Outbox};

const MAX_TIMEOUT_MS: u64 = 30_000;
const MAX_BYTES: usize = 49_152;
/// Commands waiting per device before more are refused as busy.
const QUEUE: usize = 32;
/// Devices with a queue at once.
const MAX_DEVICES: usize = 256;

/// `[ip]` in the configuration.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IpCfg {
    /// The LAN's subnets as the gateway holds them: its own address on each,
    /// with the prefix (`192.168.8.1/24`, `10.0.0.2/24`).
    #[serde(default)]
    pub lan: Vec<String>,
    /// Single addresses beyond the LAN that are an accessory's own: the
    /// router of a USB Ethernet uplink (a cellular stick in its router mode,
    /// whose web API is how its codec sets it up), with the interface it is
    /// on. A stick's LAN out of the box is often the site's own
    /// (192.168.1.1), so a request to it goes out that interface only and
    /// never to whatever else the routes give that address.
    #[serde(default)]
    pub accessory: Vec<Accessory>,
    /// The program that joins a Wi-Fi network for a round and leaves it
    /// (PulzrOS `/usr/libexec/pulzr/wifi-join`). Without it `ip.wifi.join` is
    /// refused.
    #[serde(default)]
    pub wifi_join: Option<String>,
}

/// `{address, device}`, or a bare address that any route may reach.
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum Accessory {
    Bound { address: String, device: String },
    Address(String),
}

impl Accessory {
    fn parts(&self) -> (&str, Option<&str>) {
        match self {
            Accessory::Bound { address, device } => (address, Some(device)),
            Accessory::Address(a) => (a, None),
        }
    }
}

/// A network interface's name as Linux allows it.
fn device_name(d: &str) -> bool {
    (1..=15).contains(&d.len())
        && d.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

/// One of the LAN's subnets: the gateway's address on it and the mask.
#[derive(Debug, Clone, Copy)]
struct Subnet {
    own: u32,
    mask: u32,
}

fn parse_subnet(s: &str) -> Result<Subnet> {
    let Some((addr, prefix)) = s.split_once('/') else {
        bail!("[ip] lan {s:?}: an address with its prefix, e.g. 192.168.8.1/24");
    };
    let own: Ipv4Addr = addr.parse()?;
    let prefix: u32 = prefix.parse()?;
    if !(8..=30).contains(&prefix) {
        bail!("[ip] lan {s:?}: a prefix from /8 to /30");
    }
    Ok(Subnet {
        own: own.into(),
        mask: u32::MAX << (32 - prefix),
    })
}

impl IpCfg {
    pub fn validate(&self) -> Result<()> {
        for s in &self.lan {
            parse_subnet(s)?;
        }
        for acc in &self.accessory {
            let (a, device) = acc.parts();
            let ip: Ipv4Addr = a
                .parse()
                .map_err(|_| anyhow::anyhow!("[ip] accessory {a:?}: an IPv4 address"))?;
            if ip.is_unspecified() || ip.is_broadcast() || ip.is_loopback() || ip.is_multicast() {
                bail!("[ip] accessory {a:?}: a device's address");
            }
            if let Some(d) = device {
                if !device_name(d) {
                    bail!("[ip] accessory {a:?}: device {d:?} is not an interface name");
                }
            }
        }
        Ok(())
    }

    fn subnets(&self) -> Vec<Subnet> {
        self.lan
            .iter()
            .filter_map(|s| parse_subnet(s).ok())
            .collect()
    }

    fn accessories(&self) -> Vec<(Ipv4Addr, Option<String>)> {
        self.accessory
            .iter()
            .filter_map(|a| {
                let (address, device) = a.parts();
                Some((address.parse().ok()?, device.map(str::to_string)))
            })
            .collect()
    }
}

/// A network joined for a round (`ip.wifi.join`): the interface the joining
/// program made, the gateway's address and prefix there, and when the
/// program takes it down whatever happens.
#[derive(Debug, Clone)]
pub struct Joined {
    iface: String,
    subnet: Subnet,
    until: std::time::Instant,
}

/// Where requests may go now: the LAN, the accessories, and a joined network.
struct Fence {
    subnets: Vec<Subnet>,
    accessory: Vec<(Ipv4Addr, Option<String>)>,
    joined: Option<Joined>,
}

impl Fence {
    fn of(cfg: &IpCfg, joined: Option<Joined>) -> Self {
        Fence {
            subnets: cfg.subnets(),
            accessory: cfg.accessories(),
            joined: joined.filter(|j| j.until > std::time::Instant::now()),
        }
    }
}

pub type Refusal = (&'static str, &'static str, String);

fn invalid(detail: impl Into<String>) -> Refusal {
    ("refused", "invalid", detail.into())
}

fn unreachable(detail: impl Into<String>) -> Refusal {
    ("failed", "undeliverable", detail.into())
}

fn on(s: &Subnet, n: u32) -> bool {
    let net = s.own & s.mask;
    n & s.mask == net && n != s.own && n != net && n != net | !s.mask
}

/// The address, if it is a device on the LAN (on one of its subnets, and not
/// the gateway, the network or the broadcast address), an accessory's own
/// address, or a device on the network joined for this round.
fn allowed(f: &Fence, address: &str) -> Result<Ipv4Addr, Refusal> {
    let ip: Ipv4Addr = address
        .parse()
        .map_err(|_| invalid("address is an IPv4 address"))?;
    let n = u32::from(ip);
    let ok = f.subnets.iter().any(|s| on(s, n))
        || f.accessory.iter().any(|(a, _)| *a == ip)
        || f.joined.as_ref().is_some_and(|j| on(&j.subnet, n));
    if !ok {
        return Err(invalid(format!(
            "{ip} is not a device on this gateway's LAN"
        )));
    }
    Ok(ip)
}

/// The interface a request must leave by, if any. `via: "wifi"`: the joined
/// network's, so an accessory reachable both over USB and over its Wi-Fi is
/// asked over the Wi-Fi (proving that way in works before USB is given up).
/// Otherwise an accessory's own, when the gateway named one.
fn via<'a>(f: &'a Fence, via: Option<&str>, ip: Ipv4Addr) -> Result<Option<&'a str>, Refusal> {
    match via {
        None => Ok(f
            .accessory
            .iter()
            .find(|(a, _)| *a == ip)
            .and_then(|(_, d)| d.as_deref())),
        Some("wifi") => match &f.joined {
            Some(j) if on(&j.subnet, ip.into()) => Ok(Some(j.iface.as_str())),
            Some(_) => Err(invalid(format!("{ip} is not on the joined network"))),
            None => Err(invalid(
                "via wifi needs a network joined first (ip.wifi.join)",
            )),
        },
        Some(_) => Err(invalid("via: wifi")),
    }
}

fn b64(s: &str) -> Result<Vec<u8>, Refusal> {
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .map_err(|_| invalid("not base64"))
}

fn enc(b: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(b)
}

fn timeout(ms: Option<u64>, default: u64) -> Duration {
    Duration::from_millis(ms.unwrap_or(default).clamp(100, MAX_TIMEOUT_MS))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Http {
    address: String,
    port: Option<u16>,
    method: String,
    path: String,
    #[serde(default)]
    headers: HashMap<String, String>,
    body: Option<String>,
    body_b64: Option<String>,
    timeout_ms: Option<u64>,
    max_bytes: Option<usize>,
    via: Option<String>,
    #[allow(dead_code)]
    label: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tcp {
    address: String,
    port: u16,
    send_b64: Option<String>,
    until_b64: Option<String>,
    max_bytes: Option<usize>,
    timeout_ms: Option<u64>,
    #[allow(dead_code)]
    label: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Udp {
    address: String,
    port: u16,
    send_b64: String,
    #[serde(default)]
    response: bool,
    max_bytes: Option<usize>,
    timeout_ms: Option<u64>,
    #[allow(dead_code)]
    label: Option<String>,
}

fn params<T: serde::de::DeserializeOwned>(p: &Value) -> Result<T, Refusal> {
    serde_json::from_value(p.clone()).map_err(|e| invalid(e.to_string()))
}

/// What an answer is: `Ok(None)` for `delivered`, `Ok(Some(data))` for `ok`.
pub type Answer = Result<Option<Map<String, Value>>, Refusal>;

async fn http(f: &Fence, p: Http) -> Answer {
    let ip = allowed(f, &p.address)?;
    let iface = via(f, p.via.as_deref(), ip)?;
    let method: reqwest::Method = match p.method.as_str() {
        "GET" | "POST" | "PUT" | "PATCH" | "DELETE" | "HEAD" => p.method.parse().unwrap(),
        _ => return Err(invalid("method: GET, POST, PUT, PATCH, DELETE or HEAD")),
    };
    if !p.path.starts_with('/') || p.path.chars().any(char::is_whitespace) {
        return Err(invalid("path starts with / and has no spaces"));
    }
    let body = match (p.body, p.body_b64) {
        (Some(_), Some(_)) => return Err(invalid("body or body_b64, not both")),
        (Some(t), None) => t.into_bytes(),
        (None, Some(b)) => b64(&b)?,
        (None, None) => Vec::new(),
    };
    if body.len() > 65_536 {
        return Err(invalid("a body is at most 64 KiB"));
    }
    let max = p.max_bytes.unwrap_or(MAX_BYTES).min(MAX_BYTES);
    let mut client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(timeout(p.timeout_ms, 10_000));
    if let Some(iface) = iface {
        client = bind(client, iface)?;
    }
    let client = client
        .build()
        .map_err(|e| ("failed", "error", e.to_string()))?;
    let url = format!("http://{ip}:{}{}", p.port.unwrap_or(80), p.path);
    let mut req = client.request(method, url);
    for (k, v) in &p.headers {
        req = req.header(k.as_str(), v.as_str());
    }
    if !body.is_empty() {
        req = req.body(body);
    }
    // Without the URL: it is the device's, but a path may carry a login.
    let gone = |e: reqwest::Error| unreachable(format!("{ip} did not answer: {}", e.without_url()));
    let mut resp = req.send().await.map_err(gone)?;
    let mut headers = Map::new();
    for (k, v) in resp.headers() {
        let v = String::from_utf8_lossy(v.as_bytes()).into_owned();
        match headers.get_mut(k.as_str()) {
            Some(Value::String(s)) => {
                s.push_str(", ");
                s.push_str(&v);
            }
            _ => {
                headers.insert(k.as_str().to_string(), Value::String(v));
            }
        }
    }
    let status = resp.status().as_u16();
    let mut read = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(gone)? {
        if read.len() + chunk.len() > max {
            return Err(("failed", "error", format!("the answer is over {max} bytes")));
        }
        read.extend_from_slice(&chunk);
    }
    let mut d = Map::new();
    d.insert("status".into(), json!(status));
    d.insert("headers".into(), Value::Object(headers));
    match String::from_utf8(read) {
        Ok(text) => d.insert("body".into(), Value::String(text)),
        Err(e) => d.insert("body_b64".into(), Value::String(enc(e.as_bytes()))),
    };
    Ok(Some(d))
}

async fn tcp(f: &Fence, p: Tcp) -> Answer {
    let ip = allowed(f, &p.address)?;
    let deadline = tokio::time::Instant::now() + timeout(p.timeout_ms, 10_000);
    let max = p.max_bytes.unwrap_or(4096).min(MAX_BYTES);
    let until = p.until_b64.as_deref().map(b64).transpose()?;
    let send = p
        .send_b64
        .as_deref()
        .map(b64)
        .transpose()?
        .unwrap_or_default();
    let addr = SocketAddr::from((ip, p.port));
    let iface = via(f, None, ip)?;
    let mut s = tokio::time::timeout_at(deadline, connect(addr, iface))
        .await
        .map_err(|_| unreachable(format!("{addr} did not answer")))?
        .map_err(|e| unreachable(format!("{addr}: {e}")))?;
    if !send.is_empty() {
        tokio::time::timeout_at(deadline, s.write_all(&send))
            .await
            .map_err(|_| unreachable(format!("{addr} took nothing")))?
            .map_err(|e| unreachable(format!("{addr}: {e}")))?;
    }
    let mut read = Vec::new();
    let mut buf = [0u8; 2048];
    while read.len() < max {
        let n = match tokio::time::timeout_at(deadline, s.read(&mut buf)).await {
            Err(_) => break, // what arrived in time is the answer
            Ok(Err(e)) => return Err(unreachable(format!("{addr}: {e}"))),
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => n,
        };
        read.extend_from_slice(&buf[..n.min(max - read.len())]);
        if let Some(u) = &until {
            if !u.is_empty() && read.windows(u.len()).any(|w| w == u.as_slice()) {
                break;
            }
        }
    }
    let mut d = Map::new();
    d.insert("b64".into(), Value::String(enc(&read)));
    Ok(Some(d))
}

async fn udp(f: &Fence, p: Udp) -> Answer {
    let ip = allowed(f, &p.address)?;
    let send = b64(&p.send_b64)?;
    let addr = SocketAddr::from((ip, p.port));
    let sock = tokio::net::UdpSocket::bind("0.0.0.0:0")
        .await
        .map_err(|e| ("failed", "error", e.to_string()))?;
    if let Some(iface) = via(f, None, ip)? {
        bind_udp(&sock, iface)?;
    }
    sock.connect(addr)
        .await
        .map_err(|e| unreachable(format!("{addr}: {e}")))?;
    sock.send(&send)
        .await
        .map_err(|e| unreachable(format!("{addr}: {e}")))?;
    if !p.response {
        return Ok(None);
    }
    let mut buf = vec![0u8; p.max_bytes.unwrap_or(8192).min(MAX_BYTES)];
    let n = tokio::time::timeout(timeout(p.timeout_ms, 2000), sock.recv(&mut buf))
        .await
        .map_err(|_| unreachable(format!("{addr} did not answer")))?
        .map_err(|e| unreachable(format!("{addr}: {e}")))?;
    let mut d = Map::new();
    d.insert("b64".into(), Value::String(enc(&buf[..n])));
    Ok(Some(d))
}

#[cfg(any(target_os = "linux", target_os = "android", target_os = "macos"))]
fn bind(c: reqwest::ClientBuilder, iface: &str) -> Result<reqwest::ClientBuilder, Refusal> {
    Ok(c.interface(iface))
}

#[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
fn bind(_c: reqwest::ClientBuilder, _iface: &str) -> Result<reqwest::ClientBuilder, Refusal> {
    Err(invalid("binding to an interface is not supported here"))
}

async fn connect(addr: SocketAddr, iface: Option<&str>) -> std::io::Result<tokio::net::TcpStream> {
    let Some(iface) = iface else {
        return tokio::net::TcpStream::connect(addr).await;
    };
    let sock = tokio::net::TcpSocket::new_v4()?;
    bind_tcp(&sock, iface)?;
    sock.connect(addr).await
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn bind_tcp(sock: &tokio::net::TcpSocket, iface: &str) -> std::io::Result<()> {
    sock.bind_device(Some(iface.as_bytes()))
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn bind_tcp(_sock: &tokio::net::TcpSocket, _iface: &str) -> std::io::Result<()> {
    Err(std::io::Error::other(
        "binding to an interface is not supported here",
    ))
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn bind_udp(sock: &tokio::net::UdpSocket, iface: &str) -> Result<(), Refusal> {
    sock.bind_device(Some(iface.as_bytes()))
        .map_err(|e| ("failed", "error", e.to_string()))
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn bind_udp(_sock: &tokio::net::UdpSocket, _iface: &str) -> Result<(), Refusal> {
    Err(invalid("binding to an interface is not supported here"))
}

// ── A free subnet ────────────────────────────────────────────────────────────
//
// `ip.subnet.free`: a /24 nothing on the gateway routes, for an accessory's
// codec to move the accessory's own LAN to. A cellular stick's LAN out of the
// box (192.168.1.0/24 on one) is as often as not the site's, and only the
// gateway knows its routes. From 172.31.0.0/16, which home and office routers
// leave alone; the first one free, so the answer is the same each time.

const ROUTES: &str = "/proc/net/route";

/// The (network, mask) of each route in a /proc/net/route table, but the
/// default route, which overlaps everything.
fn routes(table: &str) -> Vec<(u32, u32)> {
    table
        .lines()
        .skip(1)
        .filter_map(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            let dest = u32::from_str_radix(f.get(1)?, 16).ok()?.swap_bytes();
            let mask = u32::from_str_radix(f.get(7)?, 16).ok()?.swap_bytes();
            (mask != 0).then_some((dest & mask, mask))
        })
        .collect()
}

fn free_subnet(f: &Fence, table: &str) -> Option<Ipv4Addr> {
    let mut taken = routes(table);
    taken.extend(f.subnets.iter().map(|s| (s.own & s.mask, s.mask)));
    if let Some(j) = &f.joined {
        taken.push((j.subnet.own & j.subnet.mask, j.subnet.mask));
    }
    taken.extend(f.accessory.iter().map(|(a, _)| (u32::from(*a), u32::MAX)));
    (1..=254u32)
        .map(|n| 0xac1f_0000 | (n << 8))
        .find(|&net| {
            taken
                .iter()
                .all(|&(t, m)| net & m != t && t & 0xffff_ff00 != net)
        })
        .map(Ipv4Addr::from)
}

fn subnet_free(f: &Fence) -> Answer {
    let table = std::fs::read_to_string(ROUTES).unwrap_or_default();
    let net = free_subnet(f, &table).ok_or_else(|| {
        (
            "failed",
            "error",
            "no /24 free in 172.31.0.0/16".to_string(),
        )
    })?;
    let mut d = Map::new();
    d.insert("subnet".into(), json!(format!("{net}/24")));
    d.insert(
        "address".into(),
        json!(Ipv4Addr::from(u32::from(net) | 1).to_string()),
    );
    d.insert("mask".into(), json!("255.255.255.0"));
    Ok(Some(d))
}

/// One request, checked and made, with no network joined (the console's
/// `pulzr-edge ip request`).
pub async fn request(cfg: &IpCfg, name: &str, p: &Value) -> Answer {
    request_in(&Fence::of(cfg, None), name, p).await
}

async fn request_in(f: &Fence, name: &str, p: &Value) -> Answer {
    match name {
        "ip.http" => http(f, params(p)?).await,
        "ip.tcp" => tcp(f, params(p)?).await,
        "ip.udp" => udp(f, params(p)?).await,
        "ip.subnet.free" => subnet_free(f),
        _ => Err((
            "refused",
            "unknown",
            "ip.http, ip.tcp, ip.udp, ip.subnet.free, ip.wifi.join or ip.wifi.leave".into(),
        )),
    }
}

// ── A network joined for a round ────────────────────────────────────────────
//
// An accessory whose only way in is its own Wi-Fi (a cellular stick in its
// modem mode) is reached by joining that network for the length of a round.
// The joining is PulzrOS's (`[ip] wifi_join`): it makes a station interface
// of its own, held in RAM only, and takes it down when told or when the
// window ends, whatever happens here, so the gateway's own network is never
// what depends on this process. The key comes on the program's stdin, never
// its arguments.

const JOIN_MAX_S: u64 = 600;
const JOIN_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Join {
    ssid: String,
    key: Option<String>,
    #[serde(default)]
    hidden: bool,
    security: Option<String>,
    window_s: Option<u64>,
    #[allow(dead_code)]
    address: Option<String>,
    #[allow(dead_code)]
    label: Option<String>,
}

#[derive(Deserialize)]
struct Joining {
    iface: String,
    address: String,
}

async fn run_join(program: &str, args: &[&str], stdin: Option<String>) -> Result<String, Refusal> {
    let mut cmd = tokio::process::Command::new(program);
    cmd.args(args)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    let mut child = cmd
        .spawn()
        .map_err(|e| ("failed", "error", format!("{program}: {e}")))?;
    if let Some(mut pipe) = child.stdin.take() {
        if let Some(s) = stdin {
            let _ = pipe.write_all(s.as_bytes()).await;
        }
        drop(pipe);
    }
    let out = tokio::time::timeout(JOIN_TIMEOUT, child.wait_with_output())
        .await
        .map_err(|_| unreachable("the network was not joined in time"))?
        .map_err(|e| ("failed", "error", e.to_string()))?;
    if !out.status.success() {
        let why = String::from_utf8_lossy(&out.stderr).trim().to_string();
        return Err(unreachable(if why.is_empty() {
            "the network could not be joined".to_string()
        } else {
            why.chars().take(300).collect()
        }));
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

async fn wifi_join(cfg: &IpCfg, joined: &Mutex<Option<Joined>>, p: &Value) -> Answer {
    let Some(program) = cfg.wifi_join.as_deref() else {
        return Err((
            "refused",
            "unknown",
            "this gateway joins no networks".into(),
        ));
    };
    let p: Join = params(p)?;
    if p.ssid.is_empty() || p.ssid.len() > 32 {
        return Err(invalid("ssid is 1 to 32 bytes"));
    }
    let security = p
        .security
        .as_deref()
        .unwrap_or(if p.key.is_some() { "psk2" } else { "none" });
    match (security, p.key.as_deref()) {
        ("none", None) => {}
        ("psk2" | "sae-mixed" | "sae", Some(k)) if (8..=63).contains(&k.len()) => {}
        ("psk2" | "sae-mixed" | "sae", _) => return Err(invalid("key is 8 to 63 characters")),
        _ => return Err(invalid("security: none, psk2, sae-mixed or sae")),
    }
    let window = p.window_s.unwrap_or(120).clamp(15, JOIN_MAX_S);
    let input = json!({"ssid": p.ssid, "key": p.key, "hidden": p.hidden,
                       "security": security, "window_s": window});
    let out = run_join(program, &["start"], Some(input.to_string())).await?;
    let j: Joining = serde_json::from_str(out.trim()).map_err(|_| {
        (
            "failed",
            "error",
            "the join program answered no address".into(),
        )
    })?;
    let subnet = parse_subnet(&j.address).map_err(|_| {
        (
            "failed",
            "error",
            format!("the joined address {:?} is no address/prefix", j.address),
        )
    })?;
    *joined.lock().unwrap() = Some(Joined {
        iface: j.iface.clone(),
        subnet,
        until: std::time::Instant::now() + Duration::from_secs(window),
    });
    let mut d = Map::new();
    d.insert("interface".into(), json!(j.iface));
    d.insert("address".into(), json!(j.address));
    d.insert("window_s".into(), json!(window));
    Ok(Some(d))
}

async fn wifi_leave(cfg: &IpCfg, joined: &Mutex<Option<Joined>>) -> Answer {
    let Some(program) = cfg.wifi_join.as_deref() else {
        return Err((
            "refused",
            "unknown",
            "this gateway joins no networks".into(),
        ));
    };
    joined.lock().unwrap().take();
    run_join(program, &["stop"], None).await?;
    Ok(None)
}

struct Job {
    id: String,
    name: String,
    params: Value,
    expires: Option<f64>,
}

/// One queue per device: a device's requests in the order they came. A
/// network joined for one device's round is the gateway's while it lasts,
/// so every queue sees it.
pub struct Router {
    cfg: Arc<IpCfg>,
    joined: Arc<Mutex<Option<Joined>>>,
    queues: Mutex<HashMap<String, mpsc::Sender<Job>>>,
}

/// One of a device's jobs, with whatever network is joined.
async fn run_job(cfg: &IpCfg, joined: &Mutex<Option<Joined>>, name: &str, p: &Value) -> Answer {
    match name {
        "ip.wifi.join" => wifi_join(cfg, joined, p).await,
        "ip.wifi.leave" => wifi_leave(cfg, joined).await,
        _ => {
            let now = joined.lock().unwrap().clone();
            request_in(&Fence::of(cfg, now), name, p).await
        }
    }
}

impl Router {
    pub fn new(cfg: IpCfg) -> Self {
        Router {
            cfg: Arc::new(cfg),
            joined: Arc::new(Mutex::new(None)),
            queues: Mutex::new(HashMap::new()),
        }
    }

    fn queue(&self, out: &Outbox, key: &str) -> Option<mpsc::Sender<Job>> {
        let mut queues = self.queues.lock().unwrap();
        queues.retain(|_, tx| !tx.is_closed());
        if let Some(tx) = queues.get(key) {
            return Some(tx.clone());
        }
        if queues.len() >= MAX_DEVICES {
            return None;
        }
        let (tx, mut rx) = mpsc::channel::<Job>(QUEUE);
        let (cfg, out, k) = (self.cfg.clone(), out.clone(), key.to_string());
        let joined = self.joined.clone();
        tokio::spawn(async move {
            while let Some(job) = rx.recv().await {
                if job.expires.is_some_and(|t| t < now()) {
                    out.cmd_res(&k, &job.id, "failed", Some("expired"), None, None);
                    continue;
                }
                match run_job(&cfg, &joined, &job.name, &job.params).await {
                    Ok(Some(d)) => out.cmd_res(&k, &job.id, "ok", None, None, Some(d)),
                    Ok(None) => out.cmd_res(&k, &job.id, "delivered", None, None, None),
                    Err((status, reason, detail)) => {
                        out.cmd_res(&k, &job.id, status, Some(reason), Some(&detail), None)
                    }
                }
                // The name and the outcome, never the params or the answer.
                tracing::debug!(key = %k, name = %job.name, "ip request done");
            }
        });
        queues.insert(key.to_string(), tx.clone());
        Some(tx)
    }

    fn handle(&self, out: &Outbox, key: &str, cmd: proto::Cmd) {
        let id = String::from(cmd.id.clone());
        let name = String::from(cmd.name.clone());
        if !name.starts_with("ip.") {
            return; // a command for whatever else speaks for this key
        }
        if cmd.v != proto::v1() {
            return out.cmd_res(
                key,
                &id,
                "refused",
                Some("invalid"),
                Some("unsupported protocol version"),
                None,
            );
        }
        let params = serde_json::to_value(&cmd.params).unwrap_or(Value::Null);
        let job = Job {
            id: id.clone(),
            name,
            params: if params.is_null() { json!({}) } else { params },
            expires: cmd.expires.as_ref().map(|t| f64::from(t.clone())),
        };
        match self.queue(out, key).map(|tx| tx.try_send(job).is_ok()) {
            Some(true) => out.cmd_res(key, &id, "queued", None, None, None),
            _ => out.cmd_res(
                key,
                &id,
                "failed",
                Some("busy"),
                Some("too many requests waiting"),
                None,
            ),
        }
    }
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
        if !key.starts_with("ext:") {
            return; // another module's device
        }
        let raw: Value = match serde_json::from_slice(payload) {
            Ok(v) => v,
            Err(_) => return tracing::warn!(topic, "command is not JSON"),
        };
        if !raw
            .get("name")
            .and_then(Value::as_str)
            .is_some_and(|n| n.starts_with("ip."))
        {
            return;
        }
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
                _ => tracing::warn!(topic, "command without a usable id"),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    fn cfg() -> IpCfg {
        IpCfg {
            lan: vec!["127.0.0.2/8".into()],
            ..Default::default()
        }
    }

    #[test]
    fn only_devices_on_the_lan() {
        let s = Fence::of(
            &IpCfg {
                lan: vec!["192.168.8.1/24".into(), "10.0.0.2/24".into()],
                ..Default::default()
            },
            None,
        );
        assert!(allowed(&s, "10.0.0.112").is_ok());
        assert!(allowed(&s, "192.168.8.20").is_ok());
        for no in [
            "10.0.0.2",
            "192.168.8.1",
            "10.0.0.0",
            "10.0.0.255",
            "10.0.1.5",
            "8.8.8.8",
            "127.0.0.1",
            "cam.local",
        ] {
            let e = allowed(&s, no).unwrap_err();
            assert_eq!((e.0, e.1), ("refused", "invalid"), "{no}");
        }
        assert!(IpCfg {
            lan: vec!["10.0.0.2".into()],
            ..Default::default()
        }
        .validate()
        .is_err());
        assert!(IpCfg {
            lan: vec!["0.0.0.0/0".into()],
            ..Default::default()
        }
        .validate()
        .is_err());
    }

    #[test]
    fn an_accessory_is_its_one_address() {
        let c = IpCfg {
            accessory: vec![Accessory::Address("192.168.11.1".into())],
            ..Default::default()
        };
        assert!(c.validate().is_ok());
        let f = Fence::of(&c, None);
        assert!(allowed(&f, "192.168.11.1").is_ok());
        for no in ["192.168.11.2", "192.168.11.100", "8.8.8.8"] {
            assert!(allowed(&f, no).is_err(), "{no}");
        }
        for bad in ["0.0.0.0", "255.255.255.255", "127.0.0.1", "stick.lan"] {
            assert!(
                IpCfg {
                    accessory: vec![Accessory::Address(bad.into())],
                    ..Default::default()
                }
                .validate()
                .is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn an_accessory_on_its_interface_goes_out_of_it() {
        let c: IpCfg = toml::from_str(
            r#"accessory = [{ address = "192.168.1.1", device = "eth1" }, "192.168.8.1"]"#,
        )
        .unwrap();
        assert!(c.validate().is_ok());
        let f = Fence::of(&c, None);
        let ip = |a: &str| a.parse::<Ipv4Addr>().unwrap();
        assert_eq!(via(&f, None, ip("192.168.1.1")).unwrap(), Some("eth1"));
        assert_eq!(via(&f, None, ip("192.168.8.1")).unwrap(), None);
        let bad: IpCfg =
            toml::from_str(r#"accessory = [{ address = "192.168.1.1", device = "eth1; rm" }]"#)
                .unwrap();
        assert!(bad.validate().is_err());
    }

    #[test]
    fn a_free_subnet_is_one_nothing_routes() {
        // eth0 10.0.0.0/24 and default, usbwan's 192.168.1.0/24, and a
        // 172.31.1.0/24 someone already has.
        let table =
            "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT\n\
            eth0\t00000000\t0100000A\t0003\t0\t0\t10\t00000000\t0\t0\t0\n\
            eth0\t0000000A\t00000000\t0001\t0\t0\t10\t00FFFFFF\t0\t0\t0\n\
            eth1\t0001A8C0\t00000000\t0001\t0\t0\t21\t00FFFFFF\t0\t0\t0\n\
            wg0\t00011FAC\t00000000\t0001\t0\t0\t0\t00FFFFFF\t0\t0\t0\n";
        let c = IpCfg {
            lan: vec!["172.31.2.1/24".into()],
            ..Default::default()
        };
        let f = Fence::of(&c, None);
        assert_eq!(free_subnet(&f, table), Some("172.31.3.0".parse().unwrap()));
        // A route covering the whole pool leaves none.
        let all = format!("{table}x\t00001FAC\t00000000\t0001\t0\t0\t0\t0000FFFF\t0\t0\t0\n");
        assert_eq!(free_subnet(&f, &all), None);
    }

    #[test]
    fn a_joined_network_while_it_lasts() {
        let c = IpCfg::default();
        let j = |secs: i64| Joined {
            iface: "pzjoin0".into(),
            subnet: parse_subnet("192.168.11.57/24").unwrap(),
            until: if secs >= 0 {
                std::time::Instant::now() + Duration::from_secs(secs as u64)
            } else {
                std::time::Instant::now() - Duration::from_secs((-secs) as u64)
            },
        };
        let f = Fence::of(&c, Some(j(60)));
        let ip = allowed(&f, "192.168.11.1").unwrap();
        assert!(
            allowed(&f, "192.168.11.57").is_err(),
            "the gateway's own address"
        );
        assert_eq!(via(&f, Some("wifi"), ip).unwrap(), Some("pzjoin0"));
        assert_eq!(via(&f, None, ip).unwrap(), None);
        assert!(via(&f, Some("usb"), ip).is_err());
        let gone = Fence::of(&c, Some(j(-1)));
        assert!(
            allowed(&gone, "192.168.11.1").is_err(),
            "the window is over"
        );
        assert!(via(&gone, Some("wifi"), ip).is_err());
    }

    /// A join program: answers `start` with an interface and address after
    /// reading the key from stdin into a file, and `stop` by leaving a mark.
    fn join_program(dir: &std::path::Path, answer: &str) -> String {
        use std::os::unix::fs::PermissionsExt;
        let path = dir.join("wifi-join");
        std::fs::write(
            &path,
            format!(
                "#!/bin/sh\ncase \"$1\" in\n start) cat > {d}/stdin; echo '{answer}' ;;\n stop) touch {d}/stopped ;;\nesac\n",
                d = dir.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        path.display().to_string()
    }

    #[tokio::test]
    async fn join_then_requests_then_leave() {
        let dir = std::env::temp_dir().join(format!("pz-join-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let c = IpCfg {
            wifi_join: Some(join_program(
                &dir,
                r#"{"iface":"lo","address":"127.0.0.9/8"}"#,
            )),
            ..Default::default()
        };
        let joined = Mutex::new(None);
        // Nothing beyond the LAN before the join.
        let e = run_job(
            &c,
            &joined,
            "ip.tcp",
            &json!({"address": "127.0.0.1", "port": 9}),
        )
        .await
        .unwrap_err();
        assert_eq!(e.1, "invalid");
        let d = run_job(
            &c,
            &joined,
            "ip.wifi.join",
            &json!({"ssid": "pz-stick", "key": "0123456789abcdef", "hidden": true, "window_s": 60}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            (d["interface"].as_str(), d["address"].as_str()),
            (Some("lo"), Some("127.0.0.9/8"))
        );
        let stdin: Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("stdin")).unwrap()).unwrap();
        assert_eq!(stdin["key"], "0123456789abcdef", "the key goes on stdin");
        assert_eq!(
            (stdin["security"].as_str(), stdin["hidden"].as_bool()),
            (Some("psk2"), Some(true))
        );
        let (port, _t) =
            serve(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok".to_vec());
        let d = run_job(
            &c,
            &joined,
            "ip.http",
            &json!({"address": "127.0.0.1", "port": port, "method": "GET", "path": "/"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            d["body"], "ok",
            "a device on the joined network is reachable"
        );
        assert_eq!(
            run_job(&c, &joined, "ip.wifi.leave", &json!({}))
                .await
                .unwrap(),
            None
        );
        assert!(dir.join("stopped").exists());
        assert!(joined.lock().unwrap().is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_join_is_checked_first() {
        let none = IpCfg::default();
        let joined = Mutex::new(None);
        let e = run_job(&none, &joined, "ip.wifi.join", &json!({"ssid": "x"}))
            .await
            .unwrap_err();
        assert_eq!(e.1, "unknown", "no join program: no joins");
        let c = IpCfg {
            wifi_join: Some("false".into()),
            ..Default::default()
        };
        for p in [
            json!({"ssid": ""}),
            json!({"ssid": "x", "key": "short"}),
            json!({"ssid": "x", "security": "wep", "key": "0123456789"}),
            json!({"ssid": "x", "security": "psk2"}),
        ] {
            let e = run_job(&c, &joined, "ip.wifi.join", &p).await.unwrap_err();
            assert_eq!(e.1, "invalid", "{p}");
        }
        let e = run_job(&c, &joined, "ip.wifi.join", &json!({"ssid": "x"}))
            .await
            .unwrap_err();
        assert_eq!(e.1, "undeliverable", "the program failed");
    }

    /// A one-shot server on loopback: what it read, answered with `reply`.
    fn serve(reply: Vec<u8>) -> (u16, std::thread::JoinHandle<Vec<u8>>) {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = l.local_addr().unwrap().port();
        let t = std::thread::spawn(move || {
            let (mut s, _) = l.accept().unwrap();
            s.set_read_timeout(Some(Duration::from_millis(300)))
                .unwrap();
            let mut got = Vec::new();
            let mut buf = [0u8; 4096];
            while let Ok(n) = s.read(&mut buf) {
                if n == 0 {
                    break;
                }
                got.extend_from_slice(&buf[..n]);
                if got.windows(4).any(|w| w == b"\r\n\r\n") && !got.starts_with(b"POST") {
                    break;
                }
                if got.starts_with(b"POST") && got.ends_with(b"</soap:Envelope>") {
                    break;
                }
            }
            s.write_all(&reply).unwrap();
            got
        });
        (port, t)
    }

    #[tokio::test]
    async fn http_as_the_codec_asked() {
        let (port, t) = serve(b"HTTP/1.1 200 OK\r\nContent-Type: text/xml\r\nContent-Length: 12\r\nConnection: close\r\n\r\n<UserConfig>".to_vec());
        let d = request(
            &cfg(),
            "ip.http",
            &json!({
            "address": "127.0.0.1", "port": port, "method": "POST", "path": "/getUserConfig",
            "headers": {"Content-Type": "application/x-www-form-urlencoded"},
            "body": "<soap:Envelope></soap:Envelope>"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(d["status"], 200);
        assert_eq!(d["headers"]["content-type"], "text/xml");
        assert_eq!(d["body"], "<UserConfig>");
        let sent = String::from_utf8(t.join().unwrap()).unwrap();
        assert!(sent.starts_with("POST /getUserConfig HTTP/1.1"), "{sent}");
        assert!(
            sent.to_lowercase()
                .contains("content-type: application/x-www-form-urlencoded\r\n"),
            "{sent}"
        );
    }

    #[tokio::test]
    async fn a_redirect_is_not_followed_and_bytes_come_back_as_base64() {
        let (port, _t) = serve(b"HTTP/1.1 302 Found\r\nLocation: http://8.8.8.8/\r\nContent-Length: 2\r\nConnection: close\r\n\r\n\xff\x00".to_vec());
        let d = request(
            &cfg(),
            "ip.http",
            &json!({"address": "127.0.0.1", "port": port, "method": "GET", "path": "/"}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            (d["status"].as_u64(), d["body_b64"].as_str()),
            (Some(302), Some("/wA="))
        );
    }

    #[tokio::test]
    async fn an_answer_over_its_limit_fails() {
        let mut reply =
            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n".to_vec();
        reply.extend([b'x'; 100]);
        let (port, _t) = serve(reply);
        let e = request(
            &cfg(),
            "ip.http",
            &json!({"address": "127.0.0.1", "port": port, "method": "GET",
                                                    "path": "/", "max_bytes": 10}),
        )
        .await
        .unwrap_err();
        assert_eq!((e.0, e.1), ("failed", "error"));
    }

    #[tokio::test]
    async fn a_body_over_64_kib_is_refused() {
        let e = request(
            &cfg(),
            "ip.http",
            &json!({"address": "127.0.0.1", "method": "POST", "path": "/",
                    "body": "x".repeat(65_537)}),
        )
        .await
        .unwrap_err();
        assert_eq!((e.0, e.1), ("refused", "invalid"));
    }

    #[tokio::test]
    async fn refused_before_anything_is_sent() {
        for (name, p) in [
            (
                "ip.http",
                json!({"address": "8.8.8.8", "method": "GET", "path": "/"}),
            ),
            (
                "ip.http",
                json!({"address": "127.0.0.1", "method": "CONNECT", "path": "/"}),
            ),
            (
                "ip.http",
                json!({"address": "127.0.0.1", "method": "GET", "path": "x"}),
            ),
            (
                "ip.http",
                json!({"address": "127.0.0.1", "method": "GET", "path": "/", "url": "http://x"}),
            ),
            ("ip.tcp", json!({"address": "127.0.0.2", "port": 22})),
            (
                "ip.udp",
                json!({"address": "127.0.0.1", "port": 9, "send_b64": "!!"}),
            ),
        ] {
            let e = request(&cfg(), name, &p).await.unwrap_err();
            assert_eq!((e.0, e.1), ("refused", "invalid"), "{p}");
        }
        let e = request(
            &cfg(),
            "ip.http",
            &json!({"address": "127.0.0.3", "port": 9, "method": "GET",
                                                    "path": "/", "timeout_ms": 500}),
        )
        .await
        .unwrap_err();
        assert_eq!(e.1, "undeliverable");
    }

    #[tokio::test]
    async fn tcp_reads_until_its_marker() {
        let (port, t) = serve(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\nleft over".to_vec());
        let d = request(&cfg(), "ip.tcp", &json!({"address": "127.0.0.1", "port": port,
            "send_b64": enc(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\n\r\n"), "until_b64": enc(b"\r\n\r\n"),
            "timeout_ms": 2000}))
            .await
            .unwrap()
            .unwrap();
        let got = b64(d["b64"].as_str().unwrap()).unwrap();
        assert!(got.starts_with(b"RTSP/1.0 200 OK"));
        assert!(String::from_utf8(t.join().unwrap())
            .unwrap()
            .starts_with("OPTIONS"));
    }

    #[tokio::test]
    async fn udp_answers_with_the_first_datagram() {
        let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = s.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let mut buf = [0u8; 64];
            let (n, from) = s.recv_from(&mut buf).unwrap();
            s.send_to(&buf[..n].iter().rev().copied().collect::<Vec<_>>(), from)
                .unwrap();
        });
        let d = request(
            &cfg(),
            "ip.udp",
            &json!({"address": "127.0.0.1", "port": port, "send_b64": enc(b"abc"),
                                                   "response": true}),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(d["b64"], enc(b"cba"));
        assert_eq!(
            request(
                &cfg(),
                "ip.udp",
                &json!({"address": "127.0.0.1", "port": port, "send_b64": "AA=="})
            )
            .await
            .unwrap(),
            None
        );
    }
}
