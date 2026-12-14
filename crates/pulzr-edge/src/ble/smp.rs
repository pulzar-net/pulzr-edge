//! Firmware updates over Bluetooth: mcumgr's SMP (img_mgmt and os_mgmt) on
//! the connection a device's intents hold ([`super::session`]), for an
//! MCUboot device such as Zephyr builds.
//!
//! | Intent | Params | `ok` data |
//! |---|---|---|
//! | `ble.smp.upload` | `url` (https, a `[firmware]` host), `sha256` (of the file), `size`, `version` (a label) | `before`, `slot1 {hash, version}`, `size`, `bytes`, `resumed_from`, `seconds`, or `already: true` |
//! | `ble.smp.images` | none | `images: [{image?, slot, version, hash, active, confirmed, pending, permanent, bootable}]` |
//!
//! `ble.smp.upload` is [`crate::smp`]'s upload on the held connection.
//!
//! One upload at a time per gateway (`failed busy` otherwise). Each step goes
//! out as the device's `ota.progress` event: `{stage: "upload", percent, off,
//! size}` every 10 %, then `verified {hash}`, `test` and `reset`. A device that refuses SMP on
//! the connection (access denied: it wants its own authentication first,
//! which its codec makes) and a connection that drops answer
//! `failed undeliverable`: the platform authenticates again and resends,
//! and the upload resumes.

use bluetooth_adv::Uuid;
use bluetooth_host::gatt::Characteristic;
use serde::Deserialize;
use serde_json::{json, Map, Value};
use tokio::sync::broadcast;

use super::commands::Router;
use super::session::{connect, error, invalid, undeliverable, Fail, Held, Job};
use crate::outbox::Outbox;
use crate::smp::{Link, Smp};

const SERVICE: &str = "8d53dc1d-1db7-4cd3-868b-8a527460aa84";
const CHAR: &str = "da2e7828-fbce-4e01-ae9e-261174997c48";
/// Image bytes per upload request: what a 1 KB SMP buffer (Zephyr's
/// usual) takes with the request around it.
const CHUNK: usize = 768;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Upload {
    url: String,
    sha256: String,
    size: Option<u64>,
    #[allow(dead_code)]
    version: Option<String>,
    #[allow(dead_code)]
    id: Option<String>,
    #[allow(dead_code)]
    label: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Images {
    #[allow(dead_code)]
    id: Option<String>,
    #[allow(dead_code)]
    label: Option<String>,
}

/// Runs `ble.smp.upload` or `ble.smp.images` for `target`.
pub(super) async fn run(
    router: &Router,
    out: &Outbox,
    target: &str,
    held: &mut Option<Held>,
    job: &Job,
) -> Result<Option<Map<String, Value>>, Fail> {
    if job.name == "ble.smp.images" {
        let _: Images =
            serde_json::from_value(job.params.clone()).map_err(|e| invalid(e.to_string()))?;
        let mut smp = Smp::new(
            Gatt::open(connect(router, target, held).await?).await?,
            CHUNK,
        );
        let images = smp.images().await?;
        let mut d = Map::new();
        d.insert("images".into(), Value::Array(images));
        return Ok(Some(d));
    }
    let p: Upload =
        serde_json::from_value(job.params.clone()).map_err(|e| invalid(e.to_string()))?;
    let Ok(_one) = router.smp_upload.try_lock() else {
        return Err((
            "failed",
            "busy",
            "another upload is running on this gateway".into(),
        ));
    };
    let path = crate::smp::fetch(
        &router.firmware,
        router.images.as_deref(),
        &p.url,
        &p.sha256,
        p.size,
    )
    .await?;
    let image = std::fs::read(&path).map_err(|e| error(e.to_string()))?;
    let hash = crate::smp::image_hash(&image).map_err(invalid)?;
    let h = connect(router, target, held).await?;
    let r = upload(h, out, &job.key, &image, &hash).await;
    if held.as_ref().is_some_and(|h| h.lost) {
        *held = None;
    }
    r
}

async fn upload(
    h: &mut Held,
    out: &Outbox,
    key: &str,
    image: &[u8],
    hash: &[u8],
) -> Result<Option<Map<String, Value>>, Fail> {
    // Each step as it is reached: `ota.progress {stage, ...}` on the device.
    let stage = |name: &str, mut more: Value| {
        more["stage"] = json!(name);
        out.event(key, "ota.progress", more, None);
    };
    let mut smp = Smp::new(Gatt::open(h).await?, CHUNK);
    let r = smp.upload(image, hash, stage).await;
    if r.as_ref().is_ok_and(|d| d.contains_key("slot1")) {
        // Reset: the link goes with it.
        let _ = smp.link.h.conn.disconnect().await;
        smp.link.h.lost = true;
    }
    r.map(Some)
}

/// SMP on the held connection: requests written in pieces of the ATT MTU,
/// answers taken from the characteristic's notifications.
struct Gatt<'a> {
    h: &'a mut Held,
    ch: Characteristic,
}

impl<'a> Gatt<'a> {
    async fn open(h: &'a mut Held) -> Result<Gatt<'a>, Fail> {
        let (s, c) = (
            Uuid::parse(SERVICE).expect("uuid"),
            Uuid::parse(CHAR).expect("uuid"),
        );
        let ch = h
            .char(s, c)
            .await
            .map_err(|_| error("the device has no SMP service"))?;
        h.subscribe(s, c).await?;
        Ok(Gatt { h, ch })
    }
}

impl Link for Gatt<'_> {
    async fn send(&mut self, frame: &[u8]) -> Result<(), Fail> {
        let gone = |e: bluetooth_host::Error| match e {
            bluetooth_host::Error::Disconnected => undeliverable("the device disconnected"),
            e => error(e.to_string()),
        };
        let piece = usize::from(self.h.conn.att_mtu()).saturating_sub(3).max(20);
        for p in frame.chunks(piece) {
            self.h
                .conn
                .gatt()
                .write_without_response(self.ch.value_handle, p)
                .await
                .map_err(gone)?;
        }
        Ok(())
    }

    async fn recv(&mut self, deadline: tokio::time::Instant) -> Result<Option<Vec<u8>>, Fail> {
        loop {
            self.h.pump();
            if let Some(q) = self.h.frames.get_mut(&self.ch.value_handle) {
                let got: Vec<u8> = q.drain(..).flatten().collect();
                if !got.is_empty() {
                    return Ok(Some(got));
                }
            }
            if self.h.lost {
                return Err(undeliverable("the device disconnected"));
            }
            match tokio::time::timeout_at(deadline, self.h.events.recv()).await {
                Ok(Ok(e)) => self.h.event(e),
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => {}
                Ok(Err(_)) => self.h.lost = true,
                Err(_) => return Ok(None),
            }
        }
    }
}
