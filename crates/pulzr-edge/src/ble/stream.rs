//! `ble.subscribe`: a device's notifications, streamed to the platform in
//! batches for as long as asked, on the connection its intents hold.
//!
//! | Intent | Params | `ok` data |
//! |---|---|---|
//! | `ble.subscribe` | `id`, `service`, `char`, `seconds` (1–900), `start` / `stop` `{service, char, b64}`, `batch_ms` (500–10 000, default 2000), `context` | `stream` |
//! | `ble.unsubscribe` | `id`, `stream` | `frames`, `bytes`, `batches` |
//!
//! The answer comes as soon as the device is subscribed and `start` is
//! written; the frames follow as events on the device's key:
//!
//! - `ble.frames` `{stream, seq, t0, frames: [[dt_ms, b64], …], context?}`: `t0` the
//!   gateway's clock at the batch's first frame (epoch s), `dt_ms` each
//!   frame's time after it. One per `batch_ms`, sooner past [`MAX_BATCH`].
//! - `ble.frames.end` `{stream, frames, bytes, batches, reason}`: `done`
//!   (`seconds` ran out), `unsubscribed`, `closed` (`ble.close`) or
//!   `disconnected`. `stop` is written first when the link is still there.
//!
//! `context` is the codec's, opaque here (at most [`MAX_CONTEXT`] bytes of
//! JSON) and carried on every event of the stream: an S7 seals its
//! notifications under keys from the connection's challenge, so what decodes
//! a batch needs the challenge the codec subscribed under, whichever batch it
//! is and whatever else the platform has kept.
//!
//! The connection stays up while a stream runs (no idle close), and the
//! device's other intents run alongside it: a debug-level write mid-stream
//! is an ordinary `ble.write`. A debug stream is a few KB a second at most,
//! so a batch is a few KB, not one message per sample.

use std::time::{Duration, Instant};

use base64::Engine;
use bluetooth_adv::Uuid;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use super::session::{connect, error, invalid, Fail, Held, Job};
use crate::outbox::{now, Outbox};

/// The most frame bytes held before a batch goes early.
pub const MAX_BATCH: usize = 32 * 1024;
/// The most JSON a stream's `context` may be: it rides on every batch.
pub const MAX_CONTEXT: usize = 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Write {
    service: String,
    char: String,
    b64: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Subscribe {
    #[allow(dead_code)]
    id: Option<String>,
    service: String,
    char: String,
    seconds: u64,
    start: Option<Write>,
    stop: Option<Write>,
    batch_ms: Option<u64>,
    context: Option<Map<String, Value>>,
    #[allow(dead_code)]
    label: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Unsubscribe {
    #[allow(dead_code)]
    id: Option<String>,
    stream: String,
    #[allow(dead_code)]
    label: Option<String>,
}

type Target = (Uuid, Uuid, Vec<u8>);

fn target(w: &Write) -> Result<Target, Fail> {
    let u = |s: &str| Uuid::parse(s).ok_or_else(|| invalid(format!("{s:?} is not a UUID")));
    let b = base64::engine::general_purpose::STANDARD
        .decode(&w.b64)
        .map_err(|e| invalid(format!("not base64: {e}")))?;
    Ok((u(&w.service)?, u(&w.char)?, b))
}

/// One characteristic's notifications, being streamed.
pub(super) struct Stream {
    pub id: String,
    stop: Option<Target>,
    until: Instant,
    batch: Duration,
    t0: f64,
    first: Option<Instant>,
    buf: Vec<Value>,
    held: usize,
    seq: u32,
    frames: u64,
    bytes: u64,
    batches: u32,
    context: Option<Value>,
}

impl Stream {
    pub fn push(&mut self, v: &[u8]) {
        let t = now();
        if self.first.is_none() {
            self.first = Some(Instant::now());
            self.t0 = t;
        }
        let dt = ((t - self.t0) * 1000.0).max(0.0).round() as u64;
        self.buf.push(json!([
            dt,
            base64::engine::general_purpose::STANDARD.encode(v)
        ]));
        self.held += v.len();
        self.frames += 1;
        self.bytes += v.len() as u64;
    }

    fn due(&self) -> bool {
        self.held >= MAX_BATCH || self.first.is_some_and(|f| f.elapsed() >= self.batch)
    }

    fn flush(&mut self, out: &Outbox, key: &str) {
        if self.buf.is_empty() {
            return;
        }
        let frames = std::mem::take(&mut self.buf);
        let mut e = json!({"stream": self.id, "seq": self.seq, "t0": self.t0, "frames": frames});
        if let Some(c) = &self.context {
            e["context"] = c.clone();
        }
        out.event(key, "ble.frames", e, None);
        self.seq += 1;
        self.batches += 1;
        self.held = 0;
        self.first = None;
    }

    fn summary(&self) -> Map<String, Value> {
        let mut d = Map::new();
        d.insert("frames".into(), json!(self.frames));
        d.insert("bytes".into(), json!(self.bytes));
        d.insert("batches".into(), json!(self.batches));
        d
    }
}

/// Ends a stream: the rest of its frames, `stop` and the unsubscribe when
/// the link is up, then `ble.frames.end`.
async fn end(
    out: &Outbox,
    key: &str,
    h: &mut Held,
    handle: u16,
    reason: &str,
) -> Map<String, Value> {
    h.pump();
    let Some(mut s) = h.streams.remove(&handle) else {
        return Map::new();
    };
    if !h.lost {
        if let Some((svc, c, v)) = s.stop.take() {
            if let Ok(ch) = h.char(svc, c).await {
                let _ = h.conn.gatt().write(ch.value_handle, &v).await;
            }
        }
        h.unsubscribe(handle).await;
    }
    s.flush(out, key);
    let d = s.summary();
    let mut e = d.clone();
    e.insert("stream".into(), json!(s.id));
    e.insert("reason".into(), json!(reason));
    if let Some(c) = s.context.take() {
        e.insert("context".into(), c);
    }
    out.event(key, "ble.frames.end", Value::Object(e), None);
    d
}

/// `ble.subscribe` and `ble.unsubscribe`.
pub(super) async fn run(
    router: &super::commands::Router,
    out: &Outbox,
    target_key: &str,
    held: &mut Option<Held>,
    job: &Job,
) -> Result<Option<Map<String, Value>>, Fail> {
    if job.name == "ble.unsubscribe" {
        let p: Unsubscribe =
            serde_json::from_value(job.params.clone()).map_err(|e| invalid(e.to_string()))?;
        let h = held
            .as_mut()
            .ok_or_else(|| invalid(format!("no stream {}", p.stream)))?;
        let handle = h
            .streams
            .iter()
            .find(|(_, s)| s.id == p.stream)
            .map(|(k, _)| *k)
            .ok_or_else(|| invalid(format!("no stream {}", p.stream)))?;
        return Ok(Some(end(out, target_key, h, handle, "unsubscribed").await));
    }
    let p: Subscribe =
        serde_json::from_value(job.params.clone()).map_err(|e| invalid(e.to_string()))?;
    if !(1..=900).contains(&p.seconds) {
        return Err(invalid("seconds is 1 to 900"));
    }
    let batch = p.batch_ms.unwrap_or(2000);
    if !(500..=10_000).contains(&batch) {
        return Err(invalid("batch_ms is 500 to 10000"));
    }
    let (svc, c) = (
        Uuid::parse(&p.service).ok_or_else(|| invalid("service is not a UUID"))?,
        Uuid::parse(&p.char).ok_or_else(|| invalid("char is not a UUID"))?,
    );
    let context = p.context.map(Value::Object);
    if context
        .as_ref()
        .is_some_and(|c| c.to_string().len() > MAX_CONTEXT)
    {
        return Err(invalid(format!("context is over {MAX_CONTEXT} bytes")));
    }
    let start = p.start.as_ref().map(target).transpose()?;
    let stop = p.stop.as_ref().map(target).transpose()?;
    let h = connect(router, target_key, held).await?;
    let handle = h.subscribe(svc, c).await?;
    if h.streams.contains_key(&handle) {
        return Err(invalid("that characteristic is already streaming"));
    }
    let id = format!("{:016x}", rand_id());
    h.streams.insert(
        handle,
        Stream {
            id: id.clone(),
            stop,
            until: Instant::now() + Duration::from_secs(p.seconds),
            batch: Duration::from_millis(batch),
            t0: 0.0,
            first: None,
            buf: Vec::new(),
            held: 0,
            seq: 0,
            frames: 0,
            bytes: 0,
            batches: 0,
            context,
        },
    );
    if let Some((s, c, v)) = start {
        let r = async {
            let ch = h.char(s, c).await?;
            h.conn
                .gatt()
                .write(ch.value_handle, &v)
                .await
                .map_err(|e| error(format!("writing start: {e}")))
        }
        .await;
        if let Err(e) = r {
            end(out, target_key, h, handle, "failed").await;
            return Err(e);
        }
    }
    let mut d = Map::new();
    d.insert("stream".into(), json!(id));
    Ok(Some(d))
}

/// Sends what is due and ends what ran out. `None` held, or a lost link,
/// ends them all.
pub(super) async fn service(
    out: &Outbox,
    key: &str,
    held: &mut Option<Held>,
    reason: Option<&str>,
) {
    let Some(h) = held.as_mut() else { return };
    h.pump();
    let lost = h.lost || !h.conn.is_connected();
    let handles: Vec<u16> = h.streams.keys().copied().collect();
    for handle in handles {
        let s = h.streams.get_mut(&handle).expect("listed");
        let why = if lost {
            Some("disconnected")
        } else if reason.is_some() {
            reason
        } else if Instant::now() >= s.until {
            Some("done")
        } else {
            None
        };
        match why {
            Some(r) => {
                end(out, key, h, handle, r).await;
            }
            None if s.due() => s.flush(out, key),
            None => {}
        }
    }
}

fn rand_id() -> u64 {
    let mut b = [0u8; 8];
    // ring is already a dependency of the ble feature (setup's sealing).
    let _ = ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut b);
    u64::from_le_bytes(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_subscribe_carries_the_codecs_context() {
        let p: Subscribe = serde_json::from_value(json!({
            "id": "ble:e1d57dfffeeb7a76", "service": "4d7d0001-8b2b-4f4e-9a8e-3c5b6f1d2e70",
            "char": "4d7d0006-8b2b-4f4e-9a8e-3c5b6f1d2e70", "seconds": 60,
            "context": {"challenge_b64": "AAECAwQFBgcICQoLDA0ODw=="}
        }))
        .unwrap();
        assert_eq!(
            p.context.unwrap()["challenge_b64"],
            "AAECAwQFBgcICQoLDA0ODw=="
        );
        assert!(serde_json::from_value::<Subscribe>(json!({
            "service": "fff0", "char": "fff1", "seconds": 1, "context": "not an object"
        }))
        .is_err());
    }

    #[test]
    fn frames_batch_by_time_and_size() {
        let mut s = Stream {
            id: "x".into(),
            stop: None,
            until: Instant::now(),
            batch: Duration::from_secs(3600),
            t0: 0.0,
            first: None,
            buf: Vec::new(),
            held: 0,
            seq: 0,
            frames: 0,
            bytes: 0,
            batches: 0,
            context: Some(json!({"challenge_b64": "AAECAw=="})),
        };
        assert!(!s.due(), "nothing held");
        s.push(&[1, 2, 3]);
        assert!(!s.due());
        assert_eq!(s.buf[0][0], 0, "the first frame is t0");
        s.push(&vec![0; MAX_BATCH]);
        assert!(s.due(), "a full batch goes early");
        assert_eq!((s.frames, s.bytes), (2, 3 + MAX_BATCH as u64));
        s.batch = Duration::ZERO;
        s.buf.truncate(1);
        s.held = 3;
        assert!(s.due(), "and the time");
    }
}
