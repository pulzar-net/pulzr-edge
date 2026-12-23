//! mcumgr's SMP (img_mgmt and os_mgmt) for an MCUboot device, over any
//! transport: a Bluetooth connection ([`crate::ble`]'s `ble.smp.*`) or a USB
//! serial port ([`crate::usb_smp`]'s `usb.smp.*`). The transport only moves
//! SMP packets ([`Link`]); fetching an image, the image list, the upload, the
//! test boot and the reset are the same on both.
//!
//! An upload:
//! 1. Fetches the image once ([`fetch`]): kept as `<sha256>.bin` until another
//!    image is fetched, so a retry does not download it again. A size or
//!    SHA-256 that does not match is refused before the device is touched.
//! 2. Reads the image list. Slot 0 already the image: `{already: true}`.
//! 3. Uploads, from the offset the device answers: a device that holds part
//!    of the same image (the same `sha`) answers where it got to.
//! 4. Slot 1's hash must be the image's own (its MCUboot SHA-256 TLV).
//! 5. Marks it for a test boot (`confirm: false`) and resets the device. The
//!    gateway never confirms an image: the device does, once it has run.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use ciborium::Value as Cbor;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

pub type Fail = (&'static str, &'static str, String);

pub fn invalid(d: impl Into<String>) -> Fail {
    ("refused", "invalid", d.into())
}
pub fn undeliverable(d: impl Into<String>) -> Fail {
    ("failed", "undeliverable", d.into())
}
pub fn error(d: impl Into<String>) -> Fail {
    ("failed", "error", d.into())
}

const OP_READ: u8 = 0;
const OP_WRITE: u8 = 2;
const GRP_OS: u16 = 0;
const GRP_IMG: u16 = 1;
const IMG_STATE: u8 = 0;
const IMG_UPLOAD: u8 = 1;
const OS_RESET: u8 = 5;
/// mcumgr's MGMT_ERR_EACCESSDENIED.
const ACCESS_DENIED: i128 = 11;

/// What carries SMP packets to a device and back.
pub(crate) trait Link {
    /// Sends one SMP packet (header and body).
    async fn send(&mut self, packet: &[u8]) -> Result<(), Fail>;
    /// The next bytes the device sent, SMP packets back to back in any
    /// pieces; `None` once `deadline` passes with nothing.
    async fn recv(&mut self, deadline: tokio::time::Instant) -> Result<Option<Vec<u8>>, Fail>;
}

/// An SMP client on a link: requests numbered, answers matched to them.
pub(crate) struct Smp<L> {
    pub link: L,
    seq: u8,
    rx: Vec<u8>,
    /// Image bytes per upload request: what the device's SMP buffer takes
    /// with the request around it.
    chunk: usize,
}

impl<L: Link> Smp<L> {
    pub fn new(link: L, chunk: usize) -> Self {
        Smp {
            link,
            seq: 0,
            rx: Vec::new(),
            chunk,
        }
    }

    pub async fn images(&mut self) -> Result<Vec<Value>, Fail> {
        let rsp = self
            .request(OP_READ, GRP_IMG, IMG_STATE, vec![], Duration::from_secs(15))
            .await?;
        Ok(get(&rsp, "images")
            .and_then(Cbor::as_array)
            .map(|a| a.iter().map(image_json).collect())
            .unwrap_or_default())
    }

    pub async fn request(
        &mut self,
        op: u8,
        group: u16,
        id: u8,
        body: Vec<(&str, Cbor)>,
        wait: Duration,
    ) -> Result<Cbor, Fail> {
        self.seq = self.seq.wrapping_add(1);
        let body = Cbor::Map(body.into_iter().map(|(k, v)| (Cbor::from(k), v)).collect());
        let mut payload = Vec::new();
        ciborium::into_writer(&body, &mut payload).map_err(|e| error(e.to_string()))?;
        let mut frame = vec![op, 0];
        frame.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        frame.extend_from_slice(&group.to_be_bytes());
        frame.extend_from_slice(&[self.seq, id]);
        frame.extend_from_slice(&payload);
        self.link.send(&frame).await?;
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            while self.rx.len() >= 8 {
                let n = 8 + usize::from(u16::from_be_bytes([self.rx[2], self.rx[3]]));
                if self.rx.len() < n {
                    break;
                }
                let f: Vec<u8> = self.rx.drain(..n).collect();
                if f[6] != self.seq {
                    continue; // the late answer to a request that timed out
                }
                let v: Cbor = if n == 8 {
                    Cbor::Map(vec![])
                } else {
                    ciborium::from_reader(&f[8..]).map_err(|e| error(format!("SMP answer: {e}")))?
                };
                return rc(v, group, id);
            }
            match self.link.recv(deadline).await? {
                Some(bytes) => self.rx.extend(bytes),
                None => {
                    return Err(error(format!(
                        "no SMP answer (group {group}, command {id}) in {} s",
                        wait.as_secs()
                    )))
                }
            }
        }
    }

    /// Restarts the device. It may reset before it answers, so no answer is
    /// not a failure: read the image list after it to tell it came back.
    pub async fn reset(&mut self) {
        let _ = self
            .request(OP_WRITE, GRP_OS, OS_RESET, vec![], Duration::from_secs(5))
            .await;
    }

    /// Steps 2 to 5 of an upload; `stage(name, data)` as each is reached.
    /// The link is not closed: the device resets, and the caller lets go.
    pub async fn upload(
        &mut self,
        image: &[u8],
        hash: &[u8],
        stage: impl Fn(&str, Value),
    ) -> Result<Map<String, Value>, Fail> {
        let started = Instant::now();
        let before = self.images().await?;
        let hex_hash = hex::encode(hash);
        let mut d = Map::new();
        d.insert("before".into(), Value::Array(before.clone()));
        if slot(&before, 0).is_some_and(|s| s["hash"] == hex_hash.as_str()) {
            d.insert("already".into(), json!(true));
            return Ok(d);
        }
        let len = image.len();
        let mut resumed_from = 0;
        if slot(&before, 1).is_some_and(|s| s["hash"] == hex_hash.as_str()) {
            resumed_from = len; // already there in full
        } else {
            let sha = Sha256::digest(image).to_vec();
            let mut off = 0usize;
            let mut sent_percent = 0;
            // Each request moves the offset on; past this many it is going round.
            let mut left = len / self.chunk * 3 + 16;
            while off < len {
                left = left
                    .checked_sub(1)
                    .ok_or_else(|| error("the upload is not moving forward"))?;
                let end = (off + self.chunk).min(len);
                let mut body = vec![
                    ("off", Cbor::from(off as u64)),
                    ("data", Cbor::Bytes(image[off..end].to_vec())),
                ];
                if off == 0 {
                    body.push(("image", Cbor::from(0u64)));
                    body.push(("len", Cbor::from(len as u64)));
                    body.push(("sha", Cbor::Bytes(sha.clone())));
                }
                let rsp = self
                    .request(OP_WRITE, GRP_IMG, IMG_UPLOAD, body, Duration::from_secs(30))
                    .await?;
                let next = get(&rsp, "off")
                    .and_then(|v| v.as_integer())
                    .and_then(|i| usize::try_from(i128::from(i)).ok())
                    .filter(|n| *n <= len)
                    .ok_or_else(|| error("the device answered no offset"))?;
                if off == 0 && next > end {
                    // It held part of this image from an earlier try.
                    resumed_from = next;
                }
                off = next;
                let percent = off * 100 / len;
                if percent >= sent_percent + 10 || off == len {
                    sent_percent = percent;
                    stage(
                        "upload",
                        json!({"percent": percent, "off": off, "size": len}),
                    );
                }
            }
        }
        let after = self.images().await?;
        let slot1 = slot(&after, 1).ok_or_else(|| error("the upload ended with slot 1 empty"))?;
        if slot1["hash"] != hex_hash.as_str() {
            return Err(error(format!(
                "slot 1 holds {}, not the image ({hex_hash})",
                slot1["hash"]
            )));
        }
        stage("verified", json!({"hash": hex_hash}));
        // A test boot: MCUboot runs it once; the device confirms it itself or
        // goes back to the old image.
        self.request(
            OP_WRITE,
            GRP_IMG,
            IMG_STATE,
            vec![
                ("hash", Cbor::Bytes(hash.to_vec())),
                ("confirm", Cbor::Bool(false)),
            ],
            Duration::from_secs(15),
        )
        .await?;
        stage("test", json!({}));
        self.reset().await;
        stage("reset", json!({}));
        d.insert(
            "slot1".into(),
            json!({"hash": hex_hash, "version": slot1["version"]}),
        );
        d.insert("size".into(), json!(len));
        d.insert("bytes".into(), json!(len - resumed_from));
        d.insert("resumed_from".into(), json!(resumed_from));
        d.insert(
            "seconds".into(),
            json!((started.elapsed().as_secs_f64() * 10.0).round() / 10.0),
        );
        Ok(d)
    }
}

/// Image 0's entry for a slot in an image list.
pub(crate) fn slot(images: &[Value], n: u64) -> Option<Value> {
    images
        .iter()
        .find(|i| i["slot"] == n && i.get("image").is_none_or(|x| *x == 0))
        .cloned()
}

/// The image at `url`, fetched now or kept from an earlier try under
/// `images`, its size and SHA-256 checked. `url` must be https on one of
/// `firmware`'s hosts.
pub async fn fetch(
    firmware: &crate::config::FirmwareCfg,
    images: Option<&Path>,
    url: &str,
    sha: &str,
    size: Option<u64>,
) -> Result<PathBuf, Fail> {
    if sha.len() != 64
        || !sha
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(invalid("sha256 is 64 lower-case hex digits"));
    }
    let file = url.starts_with("file://") && std::env::var_os("PULZR_EDGE_OTA_FILE_URLS").is_some();
    if url.len() > 2048 || !(file || firmware.allows(url)) {
        return Err(invalid(
            "url must be https on one of this gateway's firmware hosts",
        ));
    }
    let dir = images.ok_or_else(|| error("this gateway keeps no images"))?;
    std::fs::create_dir_all(dir).map_err(|e| error(e.to_string()))?;
    let path = dir.join(format!("{sha}.bin"));
    if check(&path, sha, size).is_ok() {
        return Ok(path);
    }
    // Only one image is kept: the one being installed.
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let _ = std::fs::remove_file(e.path());
    }
    let part = dir.join(format!("{sha}.part"));
    crate::config::fetch_image(url, &part)
        .await
        .map_err(error)?;
    if let Err(e) = check(&part, sha, size) {
        let _ = std::fs::remove_file(&part);
        return Err(invalid(e));
    }
    std::fs::rename(&part, &path).map_err(|e| error(e.to_string()))?;
    Ok(path)
}

fn check(path: &Path, sha: &str, size: Option<u64>) -> Result<(), String> {
    let bytes = std::fs::read(path).map_err(|e| e.to_string())?;
    if let Some(s) = size.filter(|s| *s != bytes.len() as u64) {
        return Err(format!("the image is {} bytes, not {s}", bytes.len()));
    }
    let got = hex::encode(Sha256::digest(&bytes));
    if got != sha {
        return Err(format!(
            "the image's SHA-256 is {got}, not the one asked for"
        ));
    }
    Ok(())
}

/// The image's own hash, as MCUboot and the device's image list give it:
/// the SHA-256 TLV after the image (over its header, body and protected
/// TLVs), not a hash of the file.
pub fn image_hash(f: &[u8]) -> Result<Vec<u8>, String> {
    let u16le = |o: usize| {
        f.get(o..o + 2)
            .map(|b| u16::from_le_bytes([b[0], b[1]]) as usize)
    };
    let u32le = |o: usize| {
        f.get(o..o + 4)
            .map(|b| u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize)
    };
    if u32le(0) != Some(0x96f3_b83d) {
        return Err("not an MCUboot image (no header magic)".into());
    }
    let (hdr, prot, size) = (
        u16le(8).unwrap_or(0),
        u16le(10).unwrap_or(0),
        u32le(12).unwrap_or(0),
    );
    // The protected area (its own info header) comes first; then the
    // unprotected one, whose info header counts itself in its total.
    let mut at = hdr + size + prot;
    if u16le(at) != Some(0x6907) {
        return Err("no TLV area after the image".into());
    }
    let end = at + u16le(at + 2).unwrap_or(0);
    at += 4;
    while at + 4 <= end.min(f.len()) {
        let (kind, len) = (u16le(at).unwrap_or(0), u16le(at + 2).unwrap_or(0));
        if kind == 0x10 && len == 32 {
            return f
                .get(at + 4..at + 36)
                .map(<[u8]>::to_vec)
                .ok_or_else(|| "a truncated SHA-256 TLV".into());
        }
        at += 4 + len;
    }
    Err("the image has no SHA-256 TLV".into())
}

/// The answer, or its `rc` (SMP v1) or `err {group, rc}` (v2) as a failure.
fn rc(v: Cbor, group: u16, id: u8) -> Result<Cbor, Fail> {
    let int = |x: Option<&Cbor>| x.and_then(Cbor::as_integer).map(i128::from).unwrap_or(0);
    let code = int(get(&v, "rc"));
    let v2 = int(get(&v, "err").and_then(|e| get(e, "rc")));
    if code == ACCESS_DENIED {
        return Err(undeliverable(
            "the device refused SMP on this connection: authenticate first",
        ));
    }
    if code != 0 || v2 != 0 {
        return Err(error(format!(
            "SMP error {} (group {group}, command {id})",
            if code != 0 { code } else { v2 }
        )));
    }
    Ok(v)
}

fn get<'v>(m: &'v Cbor, k: &str) -> Option<&'v Cbor> {
    m.as_map()?
        .iter()
        .find(|(key, _)| key.as_text() == Some(k))
        .map(|(_, v)| v)
}

fn image_json(i: &Cbor) -> Value {
    let mut o = Map::new();
    for (k, v) in i.as_map().into_iter().flatten() {
        let Some(k) = k.as_text() else { continue };
        let v = match v {
            Cbor::Integer(n) => json!(i128::from(*n) as i64),
            Cbor::Bool(b) => json!(b),
            Cbor::Text(t) => json!(t),
            Cbor::Bytes(b) => json!(hex::encode(b)),
            _ => continue,
        };
        o.insert(k.into(), v);
    }
    Value::Object(o)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A minimal MCUboot image: header, body, and an unprotected TLV area
    /// with a SHA-256 and a key hash.
    pub fn fake_image(body: &[u8], hash: [u8; 32]) -> Vec<u8> {
        let mut f = Vec::new();
        f.extend_from_slice(&0x96f3_b83du32.to_le_bytes());
        f.extend_from_slice(&0u32.to_le_bytes());
        f.extend_from_slice(&32u16.to_le_bytes()); // header size
        f.extend_from_slice(&0u16.to_le_bytes()); // protected TLVs
        f.extend_from_slice(&(body.len() as u32).to_le_bytes());
        f.extend_from_slice(&0u32.to_le_bytes()); // flags
        f.extend_from_slice(&[1, 6, 1, 0, 0, 0, 0, 0]); // 1.6.1+0
        f.extend_from_slice(&[0; 4]);
        f.extend_from_slice(body);
        f.extend_from_slice(&0x6907u16.to_le_bytes());
        f.extend_from_slice(&(4u16 + 36 + 36).to_le_bytes());
        f.extend_from_slice(&0x01u16.to_le_bytes()); // key hash first
        f.extend_from_slice(&32u16.to_le_bytes());
        f.extend_from_slice(&[0xaa; 32]);
        f.extend_from_slice(&0x10u16.to_le_bytes());
        f.extend_from_slice(&32u16.to_le_bytes());
        f.extend_from_slice(&hash);
        f
    }

    #[test]
    fn finds_the_sha256_tlv() {
        let f = fake_image(b"firmware", [7; 32]);
        assert_eq!(image_hash(&f).unwrap(), vec![7; 32]);
        assert!(image_hash(b"not an image").is_err());
        assert!(image_hash(&f[..f.len() - 40]).is_err());
    }

    #[test]
    fn answers_codes_as_failures() {
        let m = |k: &str, v: Cbor| Cbor::Map(vec![(Cbor::from(k), v)]);
        assert!(rc(m("off", Cbor::from(768u64)), 1, 1).is_ok());
        assert_eq!(
            rc(m("rc", Cbor::from(11u64)), 1, 1).unwrap_err().1,
            "undeliverable"
        );
        assert_eq!(rc(m("rc", Cbor::from(3u64)), 1, 1).unwrap_err().1, "error");
        let v2 = m(
            "err",
            Cbor::Map(vec![
                (Cbor::from("group"), Cbor::from(1u64)),
                (Cbor::from("rc"), Cbor::from(5u64)),
            ]),
        );
        assert_eq!(rc(v2, 1, 1).unwrap_err().1, "error");
        let img = Cbor::Map(vec![
            (Cbor::from("slot"), Cbor::from(1u64)),
            (Cbor::from("hash"), Cbor::Bytes(vec![0xab, 0xcd])),
            (Cbor::from("pending"), Cbor::Bool(true)),
        ]);
        assert_eq!(
            image_json(&img),
            json!({"slot": 1, "hash": "abcd", "pending": true})
        );
    }

    #[test]
    fn a_real_image_if_given() {
        // A signed image from a real build, when a run points at one.
        let Some(p) = std::env::var_os("MCUBOOT_IMAGE") else {
            return;
        };
        let f = std::fs::read(p).unwrap();
        assert_eq!(image_hash(&f).unwrap().len(), 32);
    }
}
