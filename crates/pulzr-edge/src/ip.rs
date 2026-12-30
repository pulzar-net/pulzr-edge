//! IP requests for devices on the gateway's LAN (pulzr-protocol README, "IP
//! requests"): `ip.http`, `ip.grpc`, `ip.tcp` and `ip.udp` for an `ext:` key, made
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
//! - `ip.grpc` is one unary call over h2c (HTTP/2 without TLS) to the same
//!   addresses, as an accessory with a local gRPC API is asked; nothing here
//!   knows its messages, which the codec encodes and decodes;
//! - at most 30 s and 48 KiB a request, so an answer fits a 64 KiB message;
//! - nothing of a request or its answer in the log: a device's login rides in
//!   them.
//!
//! It also runs `usb.smp.*` for a radio accessory's USB update port
//! (`crate::usb_smp`).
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
    /// on; or a device a person attached beyond a wired uplink, by the
    /// address its type names, out of that uplink. A stick's LAN out of the
    /// box is often the site's own (192.168.1.1), so a request to it goes out
    /// that interface only and never to whatever else the routes give that
    /// address.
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grpc {
    address: String,
    port: u16,
    path: String,
    message_b64: String,
    timeout_ms: Option<u64>,
    max_bytes: Option<usize>,
    via: Option<String>,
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

/// `/package.Service/Method`.
fn grpc_path(p: &str) -> bool {
    p.len() <= 256
        && p.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/._".contains(&b))
        && p.strip_prefix('/')
            .and_then(|r| r.split_once('/'))
            .is_some_and(|(service, method)| {
                !service.is_empty() && !method.is_empty() && !method.contains('/')
            })
}

/// grpc-message is percent-encoded (gRPC over HTTP/2).
fn unpercent(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            if let Some(v) = s
                .get(i + 1..i + 3)
                .and_then(|h| u8::from_str_radix(h, 16).ok())
            {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The messages in a response body: each 5-byte frame (flag, length) taken
/// off. A compressed one is refused: none was offered (no grpc-accept-encoding).
fn grpc_messages(mut b: &[u8]) -> Result<Vec<Value>, Refusal> {
    let mut out = Vec::new();
    while !b.is_empty() {
        let cut = || ("failed", "error", "a cut-off gRPC frame".to_string());
        let head = b.get(..5).ok_or_else(cut)?;
        if head[0] != 0 {
            return Err(("failed", "error", "a compressed gRPC message".into()));
        }
        let n = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
        let m = b.get(5..5 + n).ok_or_else(cut)?;
        out.push(Value::String(enc(m)));
        b = &b[5 + n..];
    }
    Ok(out)
}

/// The status a response with no grpc-status stands for (gRPC's HTTP to gRPC
/// status mapping): a 200 without one is UNKNOWN.
fn grpc_status_of_http(status: u16) -> u64 {
    match status {
        400 => 13,
        401 => 16,
        403 => 7,
        404 => 12,
        429 | 502 | 503 | 504 => 14,
        _ => 2,
    }
}

async fn grpc(f: &Fence, p: Grpc) -> Answer {
    let ip = allowed(f, &p.address)?;
    let iface = via(f, p.via.as_deref(), ip)?;
    if !grpc_path(&p.path) {
        return Err(invalid("path is /package.Service/Method"));
    }
    let msg = b64(&p.message_b64)?;
    if msg.len() > 65_536 {
        return Err(invalid("a message is at most 64 KiB"));
    }
    let max = p.max_bytes.unwrap_or(MAX_BYTES).min(MAX_BYTES);
    let addr = SocketAddr::from((ip, p.port));
    let deadline = tokio::time::Instant::now() + timeout(p.timeout_ms, 10_000);
    let late = || unreachable(format!("{addr} did not answer"));
    let gone = |e: &dyn std::fmt::Display| unreachable(format!("{addr}: {e}"));
    let s = tokio::time::timeout_at(deadline, connect(addr, iface))
        .await
        .map_err(|_| late())?
        .map_err(|e| gone(&e))?;
    let (mut send, conn) = tokio::time::timeout_at(
        deadline,
        hyper::client::conn::http2::handshake(
            hyper_util::rt::TokioExecutor::new(),
            hyper_util::rt::TokioIo::new(s),
        ),
    )
    .await
    .map_err(|_| late())?
    .map_err(|e| gone(&e))?;
    let conn = tokio::spawn(conn);
    let mut body = Vec::with_capacity(5 + msg.len());
    body.push(0);
    body.extend((msg.len() as u32).to_be_bytes());
    body.extend(msg);
    let call = async {
        use http_body_util::BodyExt;
        let req = hyper::Request::post(format!("http://{addr}{}", p.path))
            .header("content-type", "application/grpc")
            .header("te", "trailers")
            .body(http_body_util::Full::new(bytes::Bytes::from(body)))
            .map_err(|e| ("failed", "error", e.to_string()))?;
        let (parts, mut resp) = send
            .send_request(req)
            .await
            .map_err(|e| gone(&e))?
            .into_parts();
        let mut read = Vec::new();
        let mut trailers = None;
        while let Some(frame) = resp.frame().await {
            match frame.map_err(|e| gone(&e))?.into_data() {
                Ok(d) => {
                    if read.len() + d.len() > max {
                        return Err(("failed", "error", format!("the answer is over {max} bytes")));
                    }
                    read.extend_from_slice(&d);
                }
                Err(other) => trailers = other.into_trailers().ok(),
            }
        }
        Ok((parts, read, trailers))
    };
    let r = tokio::time::timeout_at(deadline, call).await;
    conn.abort();
    let (parts, read, trailers) = r.map_err(|_| late())??;
    let http_status = parts.status.as_u16();
    // Trailers, or the headers alone for a trailers-only answer (an error
    // with no message).
    let meta = trailers
        .as_ref()
        .filter(|t| t.contains_key("grpc-status"))
        .unwrap_or(&parts.headers);
    let text = |k: &str| meta.get(k).and_then(|v| v.to_str().ok());
    let (grpc_status, grpc_message) = match text("grpc-status").map(str::parse::<u64>) {
        Some(Ok(n)) => (n, text("grpc-message").map(unpercent).unwrap_or_default()),
        _ if http_status != 200 => (
            grpc_status_of_http(http_status),
            format!("HTTP {http_status}"),
        ),
        _ => (2, "no grpc-status".into()),
    };
    let messages = if grpc_status == 0 {
        grpc_messages(&read)?
    } else {
        Vec::new()
    };
    let mut d = Map::new();
    d.insert("ok".into(), json!(grpc_status == 0));
    d.insert("http_status".into(), json!(http_status));
    d.insert("grpc_status".into(), json!(grpc_status));
    d.insert("grpc_message".into(), json!(grpc_message));
    d.insert("messages_b64".into(), Value::Array(messages));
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
// `ip.subnet.free`: a /24 for an accessory's own LAN that no network the
// gateway can find is on. A cellular stick's LAN out of the box
// (192.168.1.0/24 on one) is as often as not the site's, and so is any one
// range picked ahead of time: a gateway goes on whatever network it is given.
// The stick's subnet is a connected route here, and beats the default route,
// so a site network of the same prefix would be shadowed by it.
//
// So the gateway looks, and avoids:
//
//   routes        every prefix it routes, on any device but the stick's own
//   subnets       the LAN's and a joined network's
//   resolvers     the DNS servers its uplinks were given
//   connections   private addresses its own and its LAN's traffic goes to
//   hops          private routers on the way out of each uplink: a TTL probe
//                 toward 1.1.1.1 (UDP, IP_RECVERR, as an unprivileged
//                 traceroute), which is what finds a site's 192.168.1.1
//                 behind the 10.0.0.1 an uplink is given
//
// A prefix it routes is avoided as it is. An address it only saw is avoided
// with its /16, since a site's network around it may be wider than a /24.
//
// The stick's own subnet is kept when none of that clashes with it (`same`).
// Otherwise a /24 is picked from 198.18.0.0/15, which RFC 2544 reserves and
// no site is assigned, then from 10.0.0.0/8, starting at a place the
// accessory's key gives, so it is the same each time and two accessories on
// one gateway start apart.

const ROUTES: &str = "/proc/net/route";
const CONNTRACK: &str = "/proc/net/nf_conntrack";
const RESOLVERS: [&str; 2] = ["/tmp/resolv.conf.d/resolv.conf.auto", "/etc/resolv.conf"];
const PROBE_TO: Ipv4Addr = Ipv4Addr::new(1, 1, 1, 1);
const PROBE_TTL: u8 = 6;
const PROBE_WAIT: Duration = Duration::from_millis(1500);
const CONNTRACK_LINES: usize = 20_000;

/// A route in a /proc/net/route table.
#[derive(Debug, Clone, PartialEq)]
struct Route {
    dev: String,
    net: u32,
    mask: u32,
}

fn routes(table: &str) -> Vec<Route> {
    table
        .lines()
        .skip(1)
        .filter_map(|l| {
            let f: Vec<&str> = l.split_whitespace().collect();
            let dest = u32::from_str_radix(f.get(1)?, 16).ok()?.swap_bytes();
            let mask = u32::from_str_radix(f.get(7)?, 16).ok()?.swap_bytes();
            Some(Route {
                dev: f.first()?.to_string(),
                net: dest & mask,
                mask,
            })
        })
        .collect()
}

/// Where an address was seen, for the answer's `clash`.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Seen {
    Resolver,
    Connection,
    Hop,
}

impl Seen {
    fn says(self) -> &'static str {
        match self {
            Seen::Resolver => "a DNS server an uplink was given",
            Seen::Connection => "an address traffic goes to",
            Seen::Hop => "a router on the way out",
        }
    }
}

/// Addresses a site may own: RFC 1918 and 198.18.0.0/15.
fn private(ip: Ipv4Addr) -> bool {
    ip.is_private() || u32::from(ip) & 0xfffe_0000 == 0xc612_0000
}

fn nameservers(text: &str) -> Vec<Ipv4Addr> {
    text.lines()
        .filter_map(|l| l.trim().strip_prefix("nameserver"))
        .filter_map(|a| a.trim().parse().ok())
        .collect()
}

fn connections(text: &str) -> Vec<Ipv4Addr> {
    let mut out: Vec<Ipv4Addr> = text
        .lines()
        .take(CONNTRACK_LINES)
        .flat_map(|l| l.split_whitespace())
        .filter_map(|w| w.strip_prefix("src=").or_else(|| w.strip_prefix("dst=")))
        .filter_map(|a| a.parse().ok())
        .collect();
    out.sort();
    out.dedup();
    out
}

fn overlaps((a, ma): (u32, u32), (b, mb): (u32, u32)) -> bool {
    let m = ma & mb;
    a & m == b & m
}

fn show((net, mask): (u32, u32)) -> String {
    format!("{}/{}", Ipv4Addr::from(net), mask.count_ones())
}

/// What the gateway found, for one accessory.
struct Survey<'a> {
    /// The accessory asking: its address and device.
    own: Option<(Ipv4Addr, Option<&'a str>)>,
    routes: Vec<Route>,
    seen: Vec<(Ipv4Addr, Seen)>,
    seed: &'a str,
}

#[derive(Debug, PartialEq)]
struct Choice {
    net: u32,
    same: bool,
    clash: Option<String>,
}

const MASK24: u32 = 0xffff_ff00;
const MASK16: u32 = 0xffff_0000;

/// Every prefix to keep clear of, with why.
fn taken(f: &Fence, s: &Survey) -> Vec<((u32, u32), String)> {
    let own_dev = s.own.and_then(|(_, d)| d);
    let own_net = s.own.map(|(a, _)| u32::from(a) & MASK24);
    let mut out = Vec::new();
    for r in &s.routes {
        // The default route overlaps everything; the stick's own device holds
        // the stick's own subnet.
        if r.mask == 0 || Some(r.dev.as_str()) == own_dev {
            continue;
        }
        out.push(((r.net, r.mask), format!("routed out of {}", r.dev)));
    }
    for sub in &f.subnets {
        out.push(((sub.own & sub.mask, sub.mask), "the LAN's".to_string()));
    }
    if let Some(j) = &f.joined {
        let sub = &j.subnet;
        out.push((
            (sub.own & sub.mask, sub.mask),
            "a joined network's".to_string(),
        ));
    }
    for (a, _) in &f.accessory {
        if Some(*a) != s.own.map(|(o, _)| o) {
            out.push(((u32::from(*a) & MASK24, MASK24), format!("accessory {a}'s")));
        }
    }
    for &(ip, how) in &s.seen {
        if !private(ip) {
            continue;
        }
        let n = u32::from(ip);
        // On the stick's own subnet, a resolver or a connection is the stick
        // (traffic to that /24 goes to it). A hop is not: it was seen out of
        // another uplink, so a site network really is there.
        if how != Seen::Hop && Some(n & MASK24) == own_net {
            continue;
        }
        out.push(((n & MASK16, MASK16), format!("{ip} is {}", how.says())));
    }
    out
}

fn fnv(s: &str) -> u32 {
    s.bytes().fold(0x811c_9dc5u32, |h, b| {
        (h ^ b as u32).wrapping_mul(0x0100_0193)
    })
}

fn choose(f: &Fence, s: &Survey) -> Option<Choice> {
    let taken = taken(f, s);
    let clear = |net: u32| {
        taken
            .iter()
            .find(|(t, _)| overlaps(*t, (net, MASK24)))
            .map(|(t, why)| format!("{} overlaps {} ({why})", show((net, MASK24)), show(*t)))
    };
    let mut clash = None;
    if let Some((a, _)) = s.own {
        let net = u32::from(a) & MASK24;
        match clear(net) {
            None => {
                return Some(Choice {
                    net,
                    same: true,
                    clash: None,
                })
            }
            Some(why) => clash = Some(why),
        }
    }
    let h = fnv(s.seed);
    // 198.18.0.0/15 first (512 /24s), then 10.0.0.0/8 (65536).
    let pools: [(u32, u32); 2] = [(0xc612_0000, 512), (0x0a00_0000, 65536)];
    pools.iter().find_map(|&(base, len)| {
        (0..len)
            .map(|i| base | (((h.wrapping_add(i)) % len) << 8))
            .find(|&net| clear(net).is_none())
            .map(|net| Choice {
                net,
                same: false,
                clash: clash.clone(),
            })
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubnetFree {
    address: Option<String>,
    seed: Option<String>,
    #[allow(dead_code)]
    label: Option<String>,
}

/// The private routers on the way out of each uplink (a device with a default
/// route, not an accessory's).
async fn probe_uplinks(f: &Fence, routes: &[Route]) -> Vec<Ipv4Addr> {
    let mut devs: Vec<String> = routes
        .iter()
        .filter(|r| r.mask == 0)
        .filter(|r| {
            !f.accessory
                .iter()
                .any(|(_, d)| d.as_deref() == Some(r.dev.as_str()))
        })
        .map(|r| r.dev.clone())
        .collect();
    devs.sort();
    devs.dedup();
    let mut out = Vec::new();
    for dev in devs {
        match tokio::task::spawn_blocking(move || hops(&dev, PROBE_TO, PROBE_TTL, PROBE_WAIT)).await
        {
            Ok(found) => out.extend(found),
            Err(e) => tracing::warn!("a hop probe failed: {e}"),
        }
    }
    out
}

/// A traceroute out of one device: one UDP socket per TTL, each asking for
/// its ICMP errors (IP_RECVERR), whose offender is the router that dropped
/// it. Needs no raw socket.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn hops(dev: &str, to: Ipv4Addr, max_ttl: u8, wait: Duration) -> Vec<Ipv4Addr> {
    use std::os::fd::AsRawFd;
    let mut socks = Vec::new();
    for ttl in 1..=max_ttl {
        let Ok(sock) = std::net::UdpSocket::bind("0.0.0.0:0") else {
            continue;
        };
        let fd = sock.as_raw_fd();
        let on: libc::c_int = 1;
        let ttl_v: libc::c_int = ttl as libc::c_int;
        // SAFETY: setsockopt with valid pointers and lengths for each option.
        let ok = unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_BINDTODEVICE,
                dev.as_ptr() as *const libc::c_void,
                dev.len() as libc::socklen_t,
            ) == 0
                && libc::setsockopt(
                    fd,
                    libc::IPPROTO_IP,
                    libc::IP_TTL,
                    &ttl_v as *const _ as *const libc::c_void,
                    std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                ) == 0
                && libc::setsockopt(
                    fd,
                    libc::IPPROTO_IP,
                    libc::IP_RECVERR,
                    &on as *const _ as *const libc::c_void,
                    std::mem::size_of::<libc::c_int>() as libc::socklen_t,
                ) == 0
        };
        if !ok || sock.send_to(&[0], (to, 33434 + ttl as u16)).is_err() {
            continue;
        }
        let _ = sock.set_nonblocking(true);
        socks.push(sock);
    }
    let until = std::time::Instant::now() + wait;
    let mut found = Vec::new();
    let mut done = vec![false; socks.len()];
    while std::time::Instant::now() < until && done.iter().any(|d| !d) {
        for (i, sock) in socks.iter().enumerate() {
            if done[i] {
                continue;
            }
            if let Some(ip) = offender(sock.as_raw_fd()) {
                found.push(ip);
                done[i] = true;
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    found
}

/// The offender of the ICMP error queued on a socket, if one is.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn offender(fd: libc::c_int) -> Option<Ipv4Addr> {
    let mut buf = [0u8; 64];
    let mut ctrl = [0u8; 512];
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr() as *mut libc::c_void,
        iov_len: buf.len(),
    };
    // SAFETY: msghdr is plain data; every pointer in it is to a live buffer
    // above, and recvmsg writes within the lengths given.
    unsafe {
        let mut msg: libc::msghdr = std::mem::zeroed();
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = ctrl.as_mut_ptr() as *mut libc::c_void;
        msg.msg_controllen = ctrl.len() as _;
        if libc::recvmsg(fd, &mut msg, libc::MSG_ERRQUEUE | libc::MSG_DONTWAIT) < 0 {
            return None;
        }
        let mut c = libc::CMSG_FIRSTHDR(&msg);
        while !c.is_null() {
            if (*c).cmsg_level == libc::IPPROTO_IP && (*c).cmsg_type == libc::IP_RECVERR {
                let ee = libc::CMSG_DATA(c) as *const libc::sock_extended_err;
                if (*ee).ee_origin == libc::SO_EE_ORIGIN_ICMP {
                    let sin = ee.add(1) as *const libc::sockaddr_in;
                    if (*sin).sin_family as libc::c_int == libc::AF_INET {
                        return Some(Ipv4Addr::from(u32::from_be((*sin).sin_addr.s_addr)));
                    }
                }
            }
            c = libc::CMSG_NXTHDR(&msg, c);
        }
    }
    None
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn hops(_dev: &str, _to: Ipv4Addr, _max_ttl: u8, _wait: Duration) -> Vec<Ipv4Addr> {
    Vec::new()
}

async fn subnet_free(f: &Fence, p: SubnetFree) -> Answer {
    let own = match &p.address {
        None => None,
        Some(a) => {
            let ip: Ipv4Addr = a
                .parse()
                .map_err(|_| invalid("address is an IPv4 address"))?;
            let acc = f
                .accessory
                .iter()
                .find(|(x, _)| *x == ip)
                .ok_or_else(|| invalid(format!("{ip} is not an accessory of this gateway")))?;
            Some((ip, acc.1.as_deref()))
        }
    };
    let table = std::fs::read_to_string(ROUTES).unwrap_or_default();
    let routes = routes(&table);
    let mut seen: Vec<(Ipv4Addr, Seen)> = Vec::new();
    for path in RESOLVERS {
        let text = std::fs::read_to_string(path).unwrap_or_default();
        seen.extend(nameservers(&text).into_iter().map(|a| (a, Seen::Resolver)));
    }
    let ct = std::fs::read_to_string(CONNTRACK).unwrap_or_default();
    seen.extend(connections(&ct).into_iter().map(|a| (a, Seen::Connection)));
    seen.extend(
        probe_uplinks(f, &routes)
            .await
            .into_iter()
            .map(|a| (a, Seen::Hop)),
    );
    let seed = p.seed.unwrap_or_default();
    let survey = Survey {
        own,
        routes,
        seen,
        seed: &seed,
    };
    let c = choose(f, &survey).ok_or_else(|| {
        (
            "failed",
            "error",
            "no /24 free in 198.18.0.0/15 or 10.0.0.0/8".to_string(),
        )
    })?;
    let mut d = Map::new();
    d.insert(
        "subnet".into(),
        json!(format!("{}/24", Ipv4Addr::from(c.net))),
    );
    d.insert(
        "address".into(),
        json!(Ipv4Addr::from(c.net | 1).to_string()),
    );
    d.insert("mask".into(), json!("255.255.255.0"));
    d.insert("same".into(), json!(c.same));
    if let Some(why) = c.clash {
        d.insert("clash".into(), json!(why));
    }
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
        "ip.grpc" => grpc(f, params(p)?).await,
        "ip.tcp" => tcp(f, params(p)?).await,
        "ip.udp" => udp(f, params(p)?).await,
        "ip.subnet.free" => subnet_free(f, params(p)?).await,
        _ => Err((
            "refused",
            "unknown",
            "ip.http, ip.grpc, ip.tcp, ip.udp, ip.subnet.free, ip.wifi.join or ip.wifi.leave"
                .into(),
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
    // Swapped whole on a reload (SIGHUP, after PulzrOS rewrites the file when
    // the LAN or an accessory's uplink changes); each job takes the one in
    // place when it starts and keeps it. A restart instead would cut off the
    // request in flight, and the one that moves a stick's LAN is exactly the
    // request whose uplink change asks for the reload.
    cfg: Arc<std::sync::RwLock<Arc<IpCfg>>>,
    joined: Arc<Mutex<Option<Joined>>>,
    queues: Mutex<HashMap<String, mpsc::Sender<Job>>>,
    /// `[firmware]` hosts and where the image being installed is kept, for
    /// an accessory's `usb.smp.upload`.
    firmware: Arc<(crate::config::FirmwareCfg, Option<std::path::PathBuf>)>,
}

/// The jobs this runs: IP requests, and SMP to an accessory's USB port.
fn ours(name: &str) -> bool {
    name.starts_with("ip.") || name.starts_with("usb.smp.")
}

/// One of a device's jobs, with whatever network is joined.
async fn run_job(
    cfg: &IpCfg,
    joined: &Mutex<Option<Joined>>,
    firmware: &(crate::config::FirmwareCfg, Option<std::path::PathBuf>),
    name: &str,
    p: &Value,
) -> Answer {
    match name {
        "ip.wifi.join" => wifi_join(cfg, joined, p).await,
        "ip.wifi.leave" => wifi_leave(cfg, joined).await,
        _ if name.starts_with("usb.smp.") => {
            crate::usb_smp::run(&firmware.0, firmware.1.as_deref(), name, p).await
        }
        _ => {
            let now = joined.lock().unwrap().clone();
            request_in(&Fence::of(cfg, now), name, p).await
        }
    }
}

impl Router {
    pub fn new(cfg: IpCfg) -> Self {
        Router {
            cfg: Arc::new(std::sync::RwLock::new(Arc::new(cfg))),
            joined: Arc::new(Mutex::new(None)),
            queues: Mutex::new(HashMap::new()),
            firmware: Arc::new(Default::default()),
        }
    }

    /// The `[firmware]` hosts `usb.smp.upload` fetches from, and the
    /// directory the image being installed is kept in.
    pub fn with_firmware(
        mut self,
        firmware: crate::config::FirmwareCfg,
        images: std::path::PathBuf,
    ) -> Self {
        self.firmware = Arc::new((firmware, Some(images)));
        self
    }

    /// New `[ip]` settings for the jobs that start from now on.
    pub fn reload(&self, cfg: IpCfg) {
        *self.cfg.write().unwrap() = Arc::new(cfg);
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
        let firmware = self.firmware.clone();
        tokio::spawn(async move {
            while let Some(job) = rx.recv().await {
                if job.expires.is_some_and(|t| t < now()) {
                    out.cmd_res(&k, &job.id, "failed", Some("expired"), None, None);
                    continue;
                }
                let now_cfg = cfg.read().unwrap().clone();
                match run_job(&now_cfg, &joined, &firmware, &job.name, &job.params).await {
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
        if !ours(&name) {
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
        if !raw.get("name").and_then(Value::as_str).is_some_and(ours) {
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

    // Bench Pi 3's: eth0 is given 10.0.0.0/24 by a router that is itself
    // behind the site's 192.168.1.1; the stick is on eth1 at its factory
    // 192.168.1.1, and the tunnel is wg0.
    const BENCH: &str =
        "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\tMTU\tWindow\tIRTT\n\
        eth0\t00000000\t0100000A\t0003\t0\t0\t10\t00000000\t0\t0\t0\n\
        eth1\t00000000\t0101A8C0\t0003\t0\t0\t21\t00000000\t0\t0\t0\n\
        eth0\t0000000A\t00000000\t0001\t0\t0\t10\t00FFFFFF\t0\t0\t0\n\
        wg0\t01006064\t00000000\t0005\t0\t0\t0\tFFFFFFFF\t0\t0\t0\n\
        eth1\t0001A8C0\t00000000\t0001\t0\t0\t21\t00FFFFFF\t0\t0\t0\n";

    fn stick() -> IpCfg {
        toml::from_str(r#"accessory = [{ address = "192.168.1.1", device = "eth1" }]"#).unwrap()
    }

    fn survey<'a>(
        own: Option<(&str, &'a str)>,
        seen: Vec<(&str, Seen)>,
        seed: &'a str,
    ) -> Survey<'a> {
        Survey {
            own: own.map(|(a, d)| (a.parse().unwrap(), Some(d))),
            routes: routes(BENCH),
            seen: seen
                .into_iter()
                .map(|(a, h)| (a.parse().unwrap(), h))
                .collect(),
            seed,
        }
    }

    fn at(c: &Choice) -> String {
        Ipv4Addr::from(c.net).to_string()
    }

    #[test]
    fn a_stick_on_the_sites_own_network_moves() {
        let f = Fence::of(&stick(), None);
        // The probe out of eth0 met 10.0.0.1, then the site's 192.168.1.1.
        let s = survey(
            Some(("192.168.1.1", "eth1")),
            vec![("10.0.0.1", Seen::Hop), ("192.168.1.1", Seen::Hop)],
            "acc:1",
        );
        let c = choose(&f, &s).unwrap();
        assert!(!c.same);
        assert!(c
            .clash
            .as_deref()
            .unwrap()
            .contains("192.168.1.1 is a router on the way out"));
        assert_eq!(
            c.net & 0xfffe_0000,
            0xc612_0000,
            "from 198.18.0.0/15: {}",
            at(&c)
        );
    }

    #[test]
    fn a_stick_nothing_clashes_with_stays() {
        let f = Fence::of(&stick(), None);
        // Its own route is on its own device, and the gateway talking to it
        // is no site network.
        let s = survey(
            Some(("192.168.1.1", "eth1")),
            vec![
                ("10.0.0.1", Seen::Hop),
                ("192.168.1.1", Seen::Connection),
                ("192.168.1.1", Seen::Resolver),
            ],
            "acc:1",
        );
        let c = choose(&f, &s).unwrap();
        assert_eq!(
            (c.same, at(&c).as_str(), c.clash),
            (true, "192.168.1.0", None)
        );
    }

    #[test]
    fn the_pick_is_steady_and_differs_by_accessory() {
        let f = Fence::of(&stick(), None);
        let hop = || vec![("192.168.1.1", Seen::Hop)];
        let a = choose(&f, &survey(Some(("192.168.1.1", "eth1")), hop(), "acc:1")).unwrap();
        let again = choose(&f, &survey(Some(("192.168.1.1", "eth1")), hop(), "acc:1")).unwrap();
        let b = choose(&f, &survey(Some(("192.168.1.1", "eth1")), hop(), "acc:2")).unwrap();
        assert_eq!(a.net, again.net);
        assert_ne!(a.net, b.net);
    }

    #[test]
    fn whatever_the_gateway_found_is_avoided() {
        // The LAN, routes, another accessory, a resolver's /16 and a
        // connection's /16, with every 198.18 /24 that is left taken by a
        // route, so the pick falls through to 10/8 and must miss 10.0/16
        // (eth0's route, widened by the hop at 10.0.0.1) and 10.20/16.
        let c: IpCfg = toml::from_str(
            r#"lan = ["10.30.0.1/16"]
accessory = [{ address = "192.168.1.1", device = "eth1" }, { address = "10.40.0.1", device = "eth2" }]"#,
        )
        .unwrap();
        let f = Fence::of(&c, None);
        let mut s = survey(
            None,
            vec![
                ("10.0.0.1", Seen::Hop),
                ("10.20.5.5", Seen::Resolver),
                ("10.50.0.9", Seen::Connection),
            ],
            "",
        );
        s.routes.push(Route {
            dev: "x".into(),
            net: 0xc612_0000,
            mask: 0xfffe_0000,
        });
        for seed in ["", "a", "b", "acc:1", "acc:2", "zz"] {
            s.seed = seed;
            let got = choose(&f, &s).unwrap();
            let net16 = got.net & MASK16;
            assert_eq!(got.net >> 24, 10, "{}", at(&got));
            for bad in [
                0x0a00_0000,
                0x0a14_0000,
                0x0a1e_0000,
                0x0a28_0000,
                0x0a32_0000,
            ] {
                assert_ne!(net16, bad, "{} with seed {seed:?}", at(&got));
            }
        }
    }

    #[test]
    fn readers() {
        assert_eq!(
            nameservers("# Interface wan\nnameserver 8.8.8.8\nnameserver 10.0.0.1\nsearch lan\n"),
            vec![Ipv4Addr::new(8, 8, 8, 8), Ipv4Addr::new(10, 0, 0, 1)]
        );
        let ct = "ipv4 2 tcp 6 300 ESTABLISHED src=100.96.0.1 dst=192.168.5.20 sport=1 dport=22 \
                  src=192.168.5.20 dst=100.96.0.1 sport=22 dport=1 [ASSURED]\n";
        assert_eq!(
            connections(ct),
            vec![Ipv4Addr::new(100, 96, 0, 1), Ipv4Addr::new(192, 168, 5, 20)]
        );
        assert!(private("198.19.4.1".parse().unwrap()) && !private("100.96.0.1".parse().unwrap()));
        assert!(routes(BENCH)
            .iter()
            .any(|r| r.dev == "eth1" && r.mask == 0xffff_ff00));
    }

    #[test]
    fn a_reload_reaches_the_next_job_not_the_one_running() {
        let r = Router::new(stick());
        let running = r.cfg.read().unwrap().clone();
        let moved: IpCfg =
            toml::from_str(r#"accessory = [{ address = "198.19.197.1", device = "eth1" }]"#)
                .unwrap();
        r.reload(moved);
        let next = r.cfg.read().unwrap().clone();
        let addr = |c: &IpCfg| c.accessories()[0].0.to_string();
        assert_eq!(
            addr(&running),
            "192.168.1.1",
            "the job in flight keeps what it started with"
        );
        assert_eq!(addr(&next), "198.19.197.1");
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
            &Default::default(),
            "ip.tcp",
            &json!({"address": "127.0.0.1", "port": 9}),
        )
        .await
        .unwrap_err();
        assert_eq!(e.1, "invalid");
        let d = run_job(
            &c,
            &joined,
            &Default::default(),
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
            &Default::default(),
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
            run_job(
                &c,
                &joined,
                &Default::default(),
                "ip.wifi.leave",
                &json!({})
            )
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
        let e = run_job(
            &none,
            &joined,
            &Default::default(),
            "ip.wifi.join",
            &json!({"ssid": "x"}),
        )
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
            let e = run_job(&c, &joined, &Default::default(), "ip.wifi.join", &p)
                .await
                .unwrap_err();
            assert_eq!(e.1, "invalid", "{p}");
        }
        let e = run_job(
            &c,
            &joined,
            &Default::default(),
            "ip.wifi.join",
            &json!({"ssid": "x"}),
        )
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

    // ── ip.grpc, against an in-process HTTP/2 server ──

    type Respond = h2::server::SendResponse<bytes::Bytes>;

    fn framed(m: &[u8]) -> Vec<u8> {
        let mut f = vec![0];
        f.extend((m.len() as u32).to_be_bytes());
        f.extend(m);
        f
    }

    fn grpc_headers(extra: &[(&'static str, &'static str)]) -> http::Response<()> {
        let mut r = http::Response::builder()
            .status(200)
            .header("content-type", "application/grpc");
        for (k, v) in extra {
            r = r.header(*k, *v);
        }
        r.body(()).unwrap()
    }

    fn trailers(status: &'static str, message: Option<&'static str>) -> http::HeaderMap {
        let mut t = http::HeaderMap::new();
        t.insert("grpc-status", status.parse().unwrap());
        if let Some(m) = message {
            t.insert("grpc-message", m.parse().unwrap());
        }
        t
    }

    /// One call answered by `answer`; the task gives back the request's path,
    /// content-type and te, and its body.
    async fn h2_serve(
        answer: impl FnOnce(Respond) + Send + 'static,
    ) -> (
        u16,
        tokio::task::JoinHandle<(String, String, String, Vec<u8>)>,
    ) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let t = tokio::spawn(async move {
            let (s, _) = l.accept().await.unwrap();
            let mut conn = h2::server::handshake(s).await.unwrap();
            let (req, respond) = conn.accept().await.unwrap().unwrap();
            // The connection has to be driven for the body to come in and
            // the answer to go out.
            tokio::spawn(async move { while conn.accept().await.is_some() {} });
            let (parts, mut body) = req.into_parts();
            let mut got = Vec::new();
            while let Some(d) = body.data().await {
                let d = d.unwrap();
                body.flow_control().release_capacity(d.len()).unwrap();
                got.extend_from_slice(&d);
            }
            answer(respond);
            let h = |k: &str| {
                parts
                    .headers
                    .get(k)
                    .map(|v| v.to_str().unwrap().to_string())
                    .unwrap_or_default()
            };
            (
                parts.uri.path().to_string(),
                h("content-type"),
                h("te"),
                got,
            )
        });
        (port, t)
    }

    async fn grpc_call(port: u16, extra: Value) -> Answer {
        let mut p = json!({"address": "127.0.0.1", "port": port,
            "path": "/pkg.Device/Handle", "message_b64": enc(b"\x08\x01"), "timeout_ms": 3000});
        p.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        request(&cfg(), "ip.grpc", &p).await
    }

    #[tokio::test]
    async fn grpc_a_good_call() {
        let (port, t) = h2_serve(|mut r| {
            let mut s = r.send_response(grpc_headers(&[]), false).unwrap();
            s.send_data(framed(b"answer").into(), false).unwrap();
            s.send_trailers(trailers("0", None)).unwrap();
        })
        .await;
        let d = grpc_call(port, json!({})).await.unwrap().unwrap();
        assert_eq!(d["ok"], true);
        assert_eq!(
            (d["http_status"].as_u64(), d["grpc_status"].as_u64()),
            (Some(200), Some(0))
        );
        assert_eq!(d["messages_b64"], json!([enc(b"answer")]));
        let (path, ct, te, body) = t.await.unwrap();
        assert_eq!(
            (path.as_str(), ct.as_str(), te.as_str()),
            ("/pkg.Device/Handle", "application/grpc", "trailers")
        );
        assert_eq!(body, framed(b"\x08\x01"));
    }

    #[tokio::test]
    async fn grpc_a_non_zero_status() {
        let (port, _t) = h2_serve(|mut r| {
            let mut s = r.send_response(grpc_headers(&[]), false).unwrap();
            s.send_trailers(trailers("12", Some("no%20such method %E2%9C%93")))
                .unwrap();
        })
        .await;
        let d = grpc_call(port, json!({})).await.unwrap().unwrap();
        assert_eq!(d["ok"], false);
        assert_eq!(d["grpc_status"], 12);
        assert_eq!(d["grpc_message"], "no such method ✓");
        assert_eq!(d["messages_b64"], json!([]));
    }

    #[tokio::test]
    async fn grpc_trailers_only() {
        let (port, _t) = h2_serve(|mut r| {
            r.send_response(
                grpc_headers(&[("grpc-status", "7"), ("grpc-message", "denied")]),
                true,
            )
            .unwrap();
        })
        .await;
        let d = grpc_call(port, json!({})).await.unwrap().unwrap();
        assert_eq!(
            (d["ok"].as_bool(), d["grpc_status"].as_u64()),
            (Some(false), Some(7))
        );
        assert_eq!(d["grpc_message"], "denied");
    }

    #[tokio::test]
    async fn grpc_two_frames_across_data_frames() {
        let (port, _t) = h2_serve(|mut r| {
            let mut s = r.send_response(grpc_headers(&[]), false).unwrap();
            let mut all = framed(b"one");
            all.extend(framed(b"second"));
            let (a, b) = all.split_at(10); // the second frame starts in the first DATA
            s.send_data(a.to_vec().into(), false).unwrap();
            s.send_data(b.to_vec().into(), false).unwrap();
            s.send_trailers(trailers("0", None)).unwrap();
        })
        .await;
        let d = grpc_call(port, json!({})).await.unwrap().unwrap();
        assert_eq!(d["messages_b64"], json!([enc(b"one"), enc(b"second")]));
    }

    #[tokio::test]
    async fn grpc_an_answer_over_its_limit_fails() {
        let (port, _t) = h2_serve(|mut r| {
            let mut s = r.send_response(grpc_headers(&[]), false).unwrap();
            s.send_data(framed(&[7u8; 100]).into(), false).unwrap();
            s.send_trailers(trailers("0", None)).unwrap();
        })
        .await;
        let e = grpc_call(port, json!({"max_bytes": 10})).await.unwrap_err();
        assert_eq!((e.0, e.1), ("failed", "error"));
    }

    #[tokio::test]
    async fn grpc_refused_before_anything_is_sent() {
        for p in [
            json!({"address": "8.8.8.8", "port": 9200, "path": "/a.B/C", "message_b64": ""}),
            json!({"address": "127.0.0.1", "port": 9200, "path": "/a.B", "message_b64": ""}),
            json!({"address": "127.0.0.1", "port": 9200, "path": "/a.B/C/D", "message_b64": ""}),
            json!({"address": "127.0.0.1", "port": 9200, "path": "/a.B/C", "message_b64": "!!"}),
            json!({"address": "127.0.0.1", "port": 9200, "path": "/a.B/C", "message_b64": "", "via": "usb"}),
        ] {
            let e = request(&cfg(), "ip.grpc", &p).await.unwrap_err();
            assert_eq!((e.0, e.1), ("refused", "invalid"), "{p}");
        }
    }
}
