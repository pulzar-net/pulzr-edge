//! mcumgr's SMP over a USB serial port, for a gateway accessory with an
//! MCUboot update port (a Bluetooth dongle's CDC ACM, beside its HCI): the
//! same image list and upload as over Bluetooth ([`crate::smp`]), framed as
//! mcumgr's console transport. Run by `pulzr-edge ip` for an `ext:` key.
//!
//! | Intent | Params | `ok` data |
//! |---|---|---|
//! | `usb.smp.images` | `usb {vid, pid, serial?, port?}`, `wait_s` (up to 120: wait for it to come back, after a reset) | `images: [{image?, slot, version, hash, active, confirmed, pending, permanent, bootable}]` |
//! | `usb.smp.reset` | `usb` | nothing: the device restarts (read `usb.smp.images` with `wait_s` to see it back) |
//! | `usb.smp.upload` | `usb`, `url` (https, a `[firmware]` host), `sha256` (of the file), `size` | `before`, `slot1 {hash, version}`, `size`, `bytes`, `resumed_from`, `seconds`, or `already: true` |
//!
//! `usb` is the platform's record of the accessory, never the codec's: the
//! port is the one the kernel says that USB device provides (by its serial,
//! else where it is plugged in), so nothing names a tty. An upload ends with
//! the device reset into a test boot; it confirms the image itself.
//!
//! A Bluetooth dongle's controller does not survive its flash being written
//! while it scans (the BU840XE asserts, and its watchdog resets it on the old
//! image), so an upload holds the gateway's Bluetooth: `pulzr-ble hold`
//! before the first byte, `pulzr-ble resume` once the device is back on the
//! new image and has confirmed it (or [`MAX_WAIT_S`] has passed), whether the
//! upload worked or not. No hook (not PulzrOS, or no Bluetooth add-on): the
//! upload runs as it is.
//!
//! Console framing (Zephyr `mcumgr_serial_tx_pkt`): the packet's length + 2
//! (big-endian), the packet, its CRC-16/XMODEM (big-endian), in base64, cut
//! into lines of at most 127 bytes, each its own base64: the first starts
//! `06 09`, the rest `04 14`, and each ends with `\n`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::smp::{error, invalid, undeliverable, Fail, Link, Smp};

/// Image bytes per upload request. Zephyr's serial transport reassembles a
/// request into one 384-byte buffer (MCUMGR_TRANSPORT_NETBUF_SIZE's
/// default), length and CRC included: 256 with the first request's header
/// and fields is about 340.
const CHUNK: usize = 256;
/// Base64 characters a line carries: 127 less the marker and the newline,
/// in whole groups of four.
const LINE: usize = 124;
const MAX_WAIT_S: u64 = 120;
/// PulzrOS's Bluetooth service, held around an upload.
const BLE_HOOK: &str = "/usr/sbin/pulzr-ble";

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsbId {
    vid: String,
    pid: String,
    serial: Option<String>,
    port: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Images {
    usb: UsbId,
    wait_s: Option<u64>,
    #[allow(dead_code)]
    label: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reset {
    usb: UsbId,
    #[allow(dead_code)]
    label: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Upload {
    usb: UsbId,
    url: String,
    sha256: String,
    size: Option<u64>,
    #[allow(dead_code)]
    label: Option<String>,
}

/// Runs a `usb.smp.*` intent.
pub async fn run(
    firmware: &crate::config::FirmwareCfg,
    images: Option<&Path>,
    name: &str,
    p: &Value,
) -> Result<Option<Map<String, Value>>, Fail> {
    let parse = |e: serde_json::Error| invalid(e.to_string());
    let mut d = Map::new();
    match name {
        "usb.smp.images" => {
            let p: Images = serde_json::from_value(p.clone()).map_err(parse)?;
            let wait = Duration::from_secs(p.wait_s.unwrap_or(0).min(MAX_WAIT_S));
            let list = with_port(&p.usb, wait, |mut smp| async move { smp.images().await }).await?;
            d.insert("images".into(), Value::Array(list));
        }
        "usb.smp.reset" => {
            let p: Reset = serde_json::from_value(p.clone()).map_err(parse)?;
            let mut smp = Smp::new(Serial::open(&port_of(&p.usb, Path::new("/"))?)?, CHUNK);
            smp.reset().await;
        }
        "usb.smp.upload" => {
            let p: Upload = serde_json::from_value(p.clone()).map_err(parse)?;
            let path = crate::smp::fetch(firmware, images, &p.url, &p.sha256, p.size).await?;
            let image = std::fs::read(&path).map_err(|e| error(e.to_string()))?;
            let hash = crate::smp::image_hash(&image).map_err(invalid)?;
            ble("hold").await;
            let r = async {
                let mut smp = Smp::new(Serial::open(&port_of(&p.usb, Path::new("/"))?)?, CHUNK);
                let d = smp.upload(&image, &hash, |_, _| {}).await?;
                if d.contains_key("slot1") {
                    back_on(&p.usb, &hex::encode(&hash)).await;
                }
                Ok::<_, Fail>(d)
            }
            .await;
            ble("resume").await;
            d = r?;
        }
        _ => {
            return Err((
                "refused",
                "unknown",
                "usb.smp.images, usb.smp.reset or usb.smp.upload".into(),
            ))
        }
    }
    Ok(Some(d))
}

/// `pulzr-ble hold` or `resume`, when PulzrOS's Bluetooth is installed.
async fn ble(arg: &str) {
    if !Path::new(BLE_HOOK).exists() {
        return;
    }
    let r = tokio::process::Command::new(BLE_HOOK)
        .arg(arg)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .await;
    if !r.as_ref().is_ok_and(|s| s.success()) {
        tracing::warn!(?r, "pulzr-ble {arg} failed");
    }
}

/// Waits, up to [`MAX_WAIT_S`], for the device to come back from its reset
/// running the image with `hash`, confirmed: its first answer is what
/// confirms it, so the Bluetooth held for the upload resumes only after.
async fn back_on(usb: &UsbId, hash: &str) {
    let until = tokio::time::Instant::now() + Duration::from_secs(MAX_WAIT_S);
    while tokio::time::Instant::now() < until {
        if let Ok(mut smp) = port_of(usb, Path::new("/"))
            .and_then(|p| Serial::open(&p))
            .map(|l| Smp::new(l, CHUNK))
        {
            if smp.images().await.is_ok_and(|i| confirmed(&i, hash)) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Slot 0 runs the image with `hash`, confirmed.
fn confirmed(images: &[Value], hash: &str) -> bool {
    crate::smp::slot(images, 0).is_some_and(|s| s["hash"] == hash && s["confirmed"] == true)
}

/// `f` on the device's port; within `wait`, again until it answers (a device
/// coming back from a reset is gone a while, then enumerates again).
async fn with_port<T, F, Fut>(usb: &UsbId, wait: Duration, f: F) -> Result<T, Fail>
where
    F: Fn(Smp<Serial>) -> Fut,
    Fut: std::future::Future<Output = Result<T, Fail>>,
{
    let until = tokio::time::Instant::now() + wait;
    loop {
        let r = match port_of(usb, Path::new("/")).and_then(|p| Serial::open(&p)) {
            Ok(link) => f(Smp::new(link, CHUNK)).await,
            Err(e) => Err(e),
        };
        if r.is_ok() || tokio::time::Instant::now() >= until {
            return r;
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// The tty the kernel says this USB device provides, under `root`.
fn port_of(usb: &UsbId, root: &Path) -> Result<PathBuf, Fail> {
    pick(usb, &pulzr_probe::sysfs::serial_ports(root))
        .map(|name| root.join("dev").join(name))
        .ok_or_else(|| undeliverable(format!("USB {}:{} is not plugged in", usb.vid, usb.pid)))
}

/// By its serial when it has one, else by where it is plugged in. The serial
/// ignores case: PulzrOS reports it lowercased (`usb-modems`), sysfs has it as
/// the device says it.
fn pick<'a>(usb: &UsbId, ports: &'a [pulzr_probe::sysfs::SerialPort]) -> Option<&'a str> {
    ports
        .iter()
        .find(|p| {
            p.usb.vid.eq_ignore_ascii_case(&usb.vid)
                && p.usb.pid.eq_ignore_ascii_case(&usb.pid)
                && match (&usb.serial, &usb.port) {
                    (Some(s), _) => p
                        .usb
                        .serial
                        .as_deref()
                        .is_some_and(|x| x.eq_ignore_ascii_case(s)),
                    (None, Some(port)) => p.usb.port == *port,
                    (None, None) => true,
                }
        })
        .map(|p| p.name.as_str())
}

/// CRC-16/XMODEM (Zephyr's `crc16_itu_t` from 0).
fn crc16(data: &[u8]) -> u16 {
    let mut crc = 0u16;
    for &b in data {
        crc ^= u16::from(b) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc
}

/// One SMP packet as console lines.
fn encode(packet: &[u8]) -> Vec<u8> {
    let mut raw = Vec::with_capacity(packet.len() + 4);
    raw.extend_from_slice(&((packet.len() + 2) as u16).to_be_bytes());
    raw.extend_from_slice(packet);
    raw.extend_from_slice(&crc16(packet).to_be_bytes());
    let text = STANDARD.encode(&raw);
    let mut out = Vec::new();
    for (i, line) in text.as_bytes().chunks(LINE).enumerate() {
        out.extend_from_slice(if i == 0 { &[0x06, 0x09] } else { &[0x04, 0x14] });
        out.extend_from_slice(line);
        out.push(b'\n');
    }
    out
}

/// Console lines back into SMP packets; anything else on the port (a log
/// line) is skipped, and a packet whose CRC does not check is dropped.
#[derive(Default)]
struct Lines {
    line: Vec<u8>,
    packet: Vec<u8>,
    want: Option<usize>,
}

impl Lines {
    fn feed(&mut self, bytes: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        for &b in bytes {
            if b != b'\n' {
                if self.line.len() < 512 {
                    self.line.push(b);
                }
                continue;
            }
            let line = std::mem::take(&mut self.line);
            let line = line.strip_suffix(b"\r").unwrap_or(&line);
            let (first, rest) = match line {
                [0x06, 0x09, rest @ ..] => (true, rest),
                [0x04, 0x14, rest @ ..] if self.want.is_some() => (false, rest),
                _ => continue,
            };
            let Ok(bytes) = STANDARD.decode(rest) else {
                self.want = None;
                continue;
            };
            if first {
                if bytes.len() < 2 {
                    continue;
                }
                self.want = Some(usize::from(u16::from_be_bytes([bytes[0], bytes[1]])));
                self.packet = bytes[2..].to_vec();
            } else {
                self.packet.extend_from_slice(&bytes);
            }
            if let Some(n) = self.want.filter(|n| self.packet.len() >= *n) {
                self.want = None;
                if n >= 2 && crc16(&self.packet[..n]) == 0 {
                    out.extend_from_slice(&self.packet[..n - 2]);
                }
            }
        }
        out
    }
}

/// SMP on a USB serial port.
struct Serial {
    port: tokio_serial::SerialStream,
    lines: Lines,
}

impl Serial {
    fn open(path: &Path) -> Result<Serial, Fail> {
        use tokio_serial::SerialPortBuilderExt;
        // A CDC ACM port has no baud rate of its own; the setting is ignored.
        let port = tokio_serial::new(path.to_string_lossy(), 115_200)
            .open_native_async()
            .map_err(|e| undeliverable(format!("{}: {e}", path.display())))?;
        Ok(Serial {
            port,
            lines: Lines::default(),
        })
    }
}

impl Link for Serial {
    async fn send(&mut self, packet: &[u8]) -> Result<(), Fail> {
        self.port
            .write_all(&encode(packet))
            .await
            .map_err(|e| undeliverable(format!("the port: {e}")))
    }

    async fn recv(&mut self, deadline: tokio::time::Instant) -> Result<Option<Vec<u8>>, Fail> {
        let mut buf = [0u8; 512];
        loop {
            let n = match tokio::time::timeout_at(deadline, self.port.read(&mut buf)).await {
                Err(_) => return Ok(None),
                Ok(Err(e)) => return Err(undeliverable(format!("the port: {e}"))),
                Ok(Ok(0)) => return Err(undeliverable("the port closed")),
                Ok(Ok(n)) => n,
            };
            let got = self.lines.feed(&buf[..n]);
            if !got.is_empty() {
                return Ok(Some(got));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pulzr_probe::sysfs::{SerialPort, Usb};

    #[test]
    fn back_on_means_slot_0_runs_it_confirmed() {
        let img = |slot: u64, hash: &str, confirmed: bool| serde_json::json!({"slot": slot, "hash": hash, "confirmed": confirmed});
        assert!(confirmed(&[img(0, "aa", true), img(1, "bb", false)], "aa"));
        // The new image running its test boot: not yet.
        assert!(!confirmed(&[img(0, "aa", false), img(1, "bb", true)], "aa"));
        // The old image still running, the new one pending in slot 1.
        assert!(!confirmed(&[img(0, "bb", true), img(1, "aa", false)], "aa"));
        assert!(!confirmed(&[], "aa"));
    }

    #[test]
    fn crc_is_xmodem() {
        assert_eq!(crc16(b"123456789"), 0x31c3);
    }

    #[test]
    fn packets_go_out_and_come_back_in_lines() {
        // Short, and long enough for three lines.
        for len in [8usize, 300] {
            let packet: Vec<u8> = (0..len).map(|i| i as u8).collect();
            let wire = encode(&packet);
            let lines: Vec<&[u8]> = wire
                .split(|b| *b == b'\n')
                .filter(|l| !l.is_empty())
                .collect();
            assert!(lines.iter().all(|l| l.len() < 127), "a line over 127 bytes");
            assert_eq!(&lines[0][..2], &[0x06, 0x09]);
            assert!(lines[1..].iter().all(|l| l[..2] == [0x04, 0x14]));
            // A log line before it, and the answer in odd pieces.
            let mut rx = Lines::default();
            let mut got = rx.feed(b"<inf> some log\n");
            for piece in wire.chunks(7) {
                got.extend(rx.feed(piece));
            }
            assert_eq!(got, packet);
        }
    }

    #[test]
    fn a_packet_that_does_not_check_is_dropped() {
        let mut wire = encode(&[1, 2, 3, 4, 5, 6, 7, 8]);
        wire[4] ^= 0x01; // one base64 character changed
        assert!(Lines::default().feed(&wire).is_empty());
    }

    #[test]
    fn the_port_is_the_devices_by_serial_then_by_where_it_is() {
        let port = |name: &str, pid: &str, serial: Option<&str>, at: &str| SerialPort {
            name: name.into(),
            usb: Usb {
                vid: "2fe3".into(),
                pid: pid.into(),
                serial: serial.map(Into::into),
                port: at.into(),
                ..Default::default()
            },
        };
        let ports = [
            port("ttyACM0", "000b", Some("AAAA"), "1-1.2"),
            port("ttyACM1", "000b", Some("F1A03527780757A6"), "1-1.3"),
        ];
        let id = |serial: Option<&str>, at: Option<&str>| UsbId {
            vid: "2fe3".into(),
            pid: "000b".into(),
            serial: serial.map(Into::into),
            port: at.map(Into::into),
        };
        assert_eq!(
            pick(&id(Some("F1A03527780757A6"), Some("1-1.2")), &ports),
            Some("ttyACM1")
        );
        assert_eq!(
            pick(&id(Some("f1a03527780757a6"), None), &ports),
            Some("ttyACM1")
        );
        assert_eq!(pick(&id(None, Some("1-1.3")), &ports), Some("ttyACM1"));
        assert_eq!(pick(&id(Some("gone"), None), &ports), None);
        assert_eq!(
            pick(
                &UsbId {
                    pid: "000c".into(),
                    ..id(None, None)
                },
                &ports
            ),
            None
        );
    }

    /// The image list from a real dongle, when a run names its port
    /// (`USB_SMP_PORT=/dev/cu.usbmodem1303`); an upload too with
    /// `USB_SMP_IMAGE=zephyr.signed.bin`, which resets it into a test boot.
    #[tokio::test]
    async fn a_real_dongle_if_given() {
        let Some(port) = std::env::var_os("USB_SMP_PORT") else {
            return;
        };
        let mut smp = Smp::new(Serial::open(Path::new(&port)).unwrap(), CHUNK);
        let images = smp.images().await.unwrap();
        println!("{}", serde_json::to_string_pretty(&images).unwrap());
        assert!(images.iter().any(|i| i["slot"] == 0 && i["active"] == true));
        if let Some(file) = std::env::var_os("USB_SMP_IMAGE") {
            let image = std::fs::read(file).unwrap();
            let hash = crate::smp::image_hash(&image).unwrap();
            let d = smp
                .upload(&image, &hash, |s, v| println!("{s} {v}"))
                .await
                .unwrap();
            println!("{}", serde_json::to_string_pretty(&d).unwrap());
        }
    }
}
