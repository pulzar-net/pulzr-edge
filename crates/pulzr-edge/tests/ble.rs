//! The `ble` module.
//!
//! `up_matches_the_protocol` checks the body against the protocol's own JSON
//! Schema. `bumble_*` run the whole module against Google's Bumble: a
//! virtual Bluetooth controller (over H4 on TCP, as a real one is reached)
//! and a scripted beacon on the same simulated radio link,
//! `tests/bumble/beacon.py`. They skip without `BUMBLE_PYTHON` unless
//! `BUMBLE_REQUIRED` is set (CI).

#![cfg(target_endian = "little")]

use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use base64::Engine;
use pulzr_edge::ble::{self, commands::Router, window::Window, BleCfg};
use pulzr_edge::mqtt::Dispatch;
use pulzr_edge::outbox::Outbox;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const EUI: &str = "aabbccddeeff0011";
/// The KKM S7S parking sensor frame the scripted beacon sends (Eddystone
/// service data, KSensor type 0x21).
const KSENSOR: &str = "020106 1116aafe21001b0bb81980ffff0002000301";

fn schema_check(kind: &str, body: &Value) {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../pulzr-protocol/schema/protocol.schema.json");
    let mut schema: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    schema["$ref"] = json!(format!("#/$defs/{kind}"));
    let v = jsonschema::validator_for(&schema).unwrap();
    let errs: Vec<String> = v.iter_errors(body).map(|e| e.to_string()).collect();
    assert!(errs.is_empty(), "{kind}: {errs:?}\n{body}");
}

fn drain(out: &Outbox) -> Vec<(String, Value)> {
    let mut v = Vec::new();
    while let Some(e) = out.peek() {
        out.ack(&e);
        v.push((e.topic, serde_json::from_slice(&e.payload).unwrap()));
    }
    v
}

#[test]
fn up_matches_the_protocol() {
    let dir = tempfile::tempdir().unwrap();
    let out = Outbox::open(dir.path(), &format!("edge-{EUI}"), EUI, 1 << 20).unwrap();
    let mut w = Window::new(vec![vec![0xbc, 0x57, 0x29]], -127);
    let data = hex::decode(KSENSOR.replace(' ', "")).unwrap();
    w.add(
        &bluetooth_host::Report {
            address: "BC:57:29:00:00:01".parse().unwrap(),
            identity: None,
            rssi: -61,
            tx_power: Some(-4),
            primary_phy: bluetooth_host::Phy::Le1m,
            secondary_phy: None,
            sid: None,
            periodic_interval: None,
            connectable: false,
            scannable: false,
            directed: false,
            legacy: true,
            direct_address: None,
            data: data.clone(),
            scan_response: None,
            truncated: false,
            time: SystemTime::now(),
        },
        1_791_784_502.0,
    );
    for parsed in [false, true] {
        let h = w.drain().pop().unwrap_or_else(|| panic!("heard"));
        out.up_body(
            &ble::key_for(&h.device()),
            ble::up_body(&h, &out.via(), parsed),
        );
        let (topic, body) = drain(&out).pop().unwrap();
        assert_eq!(
            topic,
            format!("pulzr/a/edge-{EUI}/d/ble:bc5729fffe000001/up")
        );
        schema_check("up", &body);
        assert_eq!(
            body["raw"]["b64"],
            base64::engine::general_purpose::STANDARD.encode(&data)
        );
        assert_eq!(body["rx"][0]["via"], format!("gw:{EUI}"));
        assert_eq!(body["rx"][0]["rssi"].as_f64(), Some(-61.0));
        assert_eq!(body["link"]["ble"]["adv"], "adv_nonconn_ind");
        assert!(
            body["link"]["ble"].get("adv_type").is_none(),
            "no class: fPort 0, as before"
        );
        assert_eq!(body["link"]["ble"]["tx_power"], -4);
        assert!(body["link"]["ble"].get("phy").is_none(), "1M: as before");
        if parsed {
            assert_eq!(body["link"]["ble"]["parsed"]["beacons"][0]["format"], "kkm");
        } else {
            assert!(body["link"]["ble"].get("parsed").is_none());
        }
        // The next interval: the same device again.
        w.add(
            &bluetooth_host::Report {
                address: "BC:57:29:00:00:01".parse().unwrap(),
                identity: None,
                rssi: -61,
                tx_power: Some(-4),
                primary_phy: bluetooth_host::Phy::Le1m,
                secondary_phy: None,
                sid: None,
                periodic_interval: None,
                connectable: false,
                scannable: false,
                directed: false,
                legacy: true,
                direct_address: None,
                data: data.clone(),
                scan_response: None,
                truncated: false,
                time: SystemTime::now(),
            },
            1_791_784_512.0,
        );
    }
    // Heard on the Coded PHY (long range): an extended advertisement, flagged.
    w.drain();
    w.add(
        &bluetooth_host::Report {
            address: "BC:57:29:00:00:01".parse().unwrap(),
            identity: None,
            rssi: -97,
            tx_power: None,
            primary_phy: bluetooth_host::Phy::LeCoded,
            secondary_phy: Some(bluetooth_host::Phy::LeCoded),
            sid: Some(1),
            periodic_interval: None,
            connectable: false,
            scannable: false,
            directed: false,
            legacy: false,
            direct_address: None,
            data: data.clone(),
            scan_response: None,
            truncated: false,
            time: SystemTime::now(),
        },
        1_791_784_522.0,
    );
    let h = w.drain().pop().unwrap_or_else(|| panic!("heard"));
    out.up_body(
        &ble::key_for(&h.device()),
        ble::up_body(&h, &out.via(), false),
    );
    let (_, body) = drain(&out).pop().unwrap();
    schema_check("up", &body);
    assert_eq!(body["link"]["ble"]["phy"], "coded");
    assert_eq!(body["link"]["ble"]["adv"], "ext_nonconn");
}

#[test]
fn other_modules_keys_are_not_answered() {
    let dir = tempfile::tempdir().unwrap();
    let out = Outbox::open(dir.path(), &format!("edge-{EUI}"), EUI, 1 << 20).unwrap();
    let router = Arc::new(Router::new(true));
    let cmd = br#"{"v":1,"id":"abcdefgh-1","name":"register.write","params":{}}"#;
    router.dispatch(
        &out,
        &format!("pulzr/a/edge-{EUI}/d/modbus:{EUI}.bus1.1/cmd"),
        cmd,
    );
    router.dispatch(&out, &format!("pulzr/a/edge-{EUI}/d/gw:{EUI}/cmd"), cmd);
    assert!(drain(&out).is_empty());
    // A device this gateway never heard: another gateway may reach it.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let read =
            br#"{"v":1,"id":"abcdefgh-2","name":"gatt.read","params":{"characteristic":"2a19"}}"#;
        router.dispatch(
            &out,
            &format!("pulzr/a/edge-{EUI}/d/ble:bc5729fffe000001/cmd"),
            read,
        );
    });
    let res = drain(&out);
    assert_eq!(res[0].1["status"], "failed");
    assert_eq!(res[0].1["reason"], "undeliverable");
    schema_check("cmdResult", &res[0].1);
}

// ------------------------------------------------------------------ Bumble

struct Peer {
    _child: tokio::process::Child,
    stdin: tokio::process::ChildStdin,
    lines: tokio::io::Lines<BufReader<tokio::process::ChildStdout>>,
    port: u16,
}

impl Peer {
    async fn start() -> Option<Peer> {
        Peer::script("beacon.py", &[]).await
    }

    /// One of tests/bumble's scripts, on a free port, with `args` after it.
    async fn script(name: &str, args: &[&str]) -> Option<Peer> {
        let py = match std::env::var("BUMBLE_PYTHON") {
            Ok(p) => p,
            Err(_) if std::env::var("BUMBLE_REQUIRED").is_ok() => {
                panic!("BUMBLE_PYTHON is not set")
            }
            Err(_) => {
                eprintln!("skipping: set BUMBLE_PYTHON to a Python with bumble installed");
                return None;
            }
        };
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut child = tokio::process::Command::new(py)
            .arg(format!(
                "{}/tests/bumble/{name}",
                env!("CARGO_MANIFEST_DIR")
            ))
            .arg(port.to_string())
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let stdin = child.stdin.take().unwrap();
        let lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let mut p = Peer {
            _child: child,
            stdin,
            lines,
            port,
        };
        p.expect("ready").await;
        Some(p)
    }

    async fn expect(&mut self, event: &str) -> Value {
        loop {
            let line = tokio::time::timeout(Duration::from_secs(30), self.lines.next_line())
                .await
                .unwrap_or_else(|_| panic!("timed out waiting for the beacon's {event:?}"))
                .unwrap()
                .unwrap_or_else(|| panic!("the beacon exited before {event:?}"));
            let v: Value = serde_json::from_str(&line).unwrap_or(Value::Null);
            assert_ne!(v["event"], "error", "{line}");
            if v["event"] == event {
                return v;
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bumble_publishes_beacons_and_answers_gatt() {
    let Some(mut peer) = Peer::start().await else {
        return;
    };
    peer.expect("advertising").await;
    let dir = tempfile::tempdir().unwrap();
    let out = Outbox::open(
        &dir.path().join("outbox"),
        &format!("edge-{EUI}"),
        EUI,
        1 << 20,
    )
    .unwrap();
    let cfg = BleCfg {
        enabled: true,
        transport: format!("tcp:127.0.0.1:{}", peer.port),
        interval_secs: 1,
        admit: vec!["F1:22:33".into()],
        admit_all: false,
        min_rssi: -127,
        active: false,
        parsed: true,
        commands: true,
        // Bumble's simulated link carries LE data for random addresses only.
        random_address: true,
        long_range: Some(false),
    };
    let router = Arc::new(Router::new(true));
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(ble::run(
        cfg,
        dir.path().join("keys"),
        out.clone(),
        router.clone(),
        stop_rx,
    ));

    // An up for the beacon, with its KSensor frame decoded in link.ble.parsed.
    let key = "ble:f12233fffe445566";
    let mut seen = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let up = loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no up for {key}: {seen:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        let msgs = drain(&out);
        if let Some((_, b)) = msgs
            .iter()
            .find(|(t, _)| t.ends_with(&format!("/d/{key}/up")))
        {
            break b.clone();
        }
        seen.extend(msgs.into_iter().map(|(t, _)| t));
    };
    schema_check("up", &up);
    let raw = base64::engine::general_purpose::STANDARD
        .decode(up["raw"]["b64"].as_str().unwrap())
        .unwrap();
    assert!(
        hex::encode(&raw).contains("aafe21"),
        "{}",
        hex::encode(&raw)
    );
    assert_eq!(up["link"]["ble"]["parsed"]["beacons"][0]["format"], "kkm");
    assert!(up["rx"][0]["rssi"].is_number());

    // A GATT read through the device's key: queued, delivered, ok with the value.
    let cmd = json!({"v": 1, "id": "read-0001", "name": "gatt.read",
        "params": {"characteristic": "2a19"}});
    router.dispatch(
        &out,
        &format!("pulzr/a/edge-{EUI}/d/{key}/cmd"),
        cmd.to_string().as_bytes(),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut statuses = Vec::new();
    let ok = loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no answer: {statuses:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        let res: Vec<Value> = drain(&out)
            .into_iter()
            .filter(|(t, _)| t.ends_with(&format!("/d/{key}/cmd/res")))
            .map(|(_, b)| b)
            .collect();
        for r in &res {
            schema_check("cmdResult", r);
            statuses.push(r["status"].as_str().unwrap().to_string());
        }
        if let Some(r) = res
            .iter()
            .find(|r| r["status"] == "ok" || r["status"] == "failed")
        {
            break r.clone();
        }
    };
    assert_eq!(ok["status"], "ok", "{ok}");
    assert_eq!(
        ok["data"]["value"],
        base64::engine::general_purpose::STANDARD.encode([87u8])
    );
    assert_eq!(
        statuses[..2],
        ["queued".to_string(), "delivered".to_string()]
    );

    let _ = stop_tx.send(true);
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let _ = peer.stdin.write_all(b"stop\n").await;
}

/// Final answers (`ok` or a failure) for these command ids, keyed by id.
async fn answers(
    out: &Outbox,
    key: &str,
    ids: &[&str],
) -> std::collections::HashMap<String, Value> {
    let mut got = std::collections::HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
    while got.len() < ids.len() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "answers so far: {got:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        for (t, b) in drain(out) {
            if !t.ends_with(&format!("/d/{key}/cmd/res")) {
                continue;
            }
            schema_check("cmdResult", &b);
            if b["status"] != "queued" && b["status"] != "delivered" {
                got.insert(b["id"].as_str().unwrap().to_string(), b);
            }
        }
    }
    got
}

fn send(router: &Arc<Router>, out: &Outbox, key: &str, id: &str, name: &str, params: Value) {
    let cmd = json!({"v": 1, "id": id, "name": name, "params": params});
    router.dispatch(
        out,
        &format!("pulzr/a/edge-{EUI}/d/{key}/cmd"),
        cmd.to_string().as_bytes(),
    );
}

/// A codec's raw intents (the `ble.gatt` executor), in the codec's own
/// order: the notify that carries a write's answer comes after the write,
/// and is still listening before the write is made.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bumble_runs_a_codec_round_on_one_connection() {
    let Some(mut peer) = Peer::start().await else {
        return;
    };
    peer.expect("advertising").await;
    let dir = tempfile::tempdir().unwrap();
    let out = Outbox::open(
        &dir.path().join("outbox"),
        &format!("edge-{EUI}"),
        EUI,
        1 << 20,
    )
    .unwrap();
    let cfg = BleCfg {
        enabled: true,
        transport: format!("tcp:127.0.0.1:{}", peer.port),
        interval_secs: 1,
        admit: vec!["F1:22:33".into()],
        admit_all: false,
        min_rssi: -127,
        active: false,
        parsed: false,
        commands: true,
        random_address: true,
        // Unset, the default: 1M and Coded, which Bumble's controller has.
        // The round still finds and holds the device.
        long_range: None,
    };
    let router = Arc::new(Router::new(true));
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(ble::run(
        cfg,
        dir.path().join("keys"),
        out.clone(),
        router.clone(),
        stop_rx,
    ));
    let key = "ble:f12233fffe445566";
    // Scanning: the beacon's first up.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !drain(&out)
        .iter()
        .any(|(t, _)| t.ends_with(&format!("/d/{key}/up")))
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "never heard the beacon"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // The health check's marker: the controller is up.
    assert!(dir.path().join("up").exists());

    // Found by its Eddystone service data, with its key as the id.
    send(
        &router,
        &out,
        key,
        "scan-0001",
        "ble.scan",
        json!({"services": ["feaa"], "timeout_ms": 10000}),
    );
    let a = answers(&out, key, &["scan-0001"]).await;
    let scan = &a["scan-0001"];
    assert_eq!(scan["status"], "ok", "{scan}");
    let dev = &scan["data"]["devices"][0];
    assert_eq!(dev["id"], key);
    assert!(dev["adv"]["service_data"]["feaa"].is_string(), "{dev}");
    // Nothing that does not offer the service.
    send(
        &router,
        &out,
        key,
        "scan-0002",
        "ble.scan",
        json!({"services": ["fd6f"], "timeout_ms": 300}),
    );
    let a = answers(&out, key, &["scan-0002"]).await;
    assert_eq!(a["scan-0002"]["reason"], "undeliverable", "{a:?}");
    // A scan for everything is not a gateway's to make.
    send(&router, &out, key, "scan-0003", "ble.scan", json!({}));
    assert_eq!(
        answers(&out, key, &["scan-0003"]).await["scan-0003"]["reason"],
        "invalid"
    );

    // One round, back to back: read, write, then the notify for the write's answer.
    let hello = base64::engine::general_purpose::STANDARD.encode(b"hello");
    send(
        &router,
        &out,
        key,
        "gatt-0001",
        "ble.read",
        json!({"id": key, "service": "180a", "char": "2a23"}),
    );
    send(
        &router,
        &out,
        key,
        "gatt-0002",
        "ble.write",
        json!({"id": key, "service": "fea0", "char": "fea1", "b64": hello}),
    );
    send(
        &router,
        &out,
        key,
        "gatt-0003",
        "ble.notify",
        json!({"id": key, "service": "fea0", "char": "fea2", "count": 1, "timeout_ms": 10000}),
    );
    let a = answers(&out, key, &["gatt-0001", "gatt-0002", "gatt-0003"]).await;
    assert_eq!(
        a["gatt-0001"]["data"]["b64"],
        base64::engine::general_purpose::STANDARD.encode(hex::decode("665544fffe3322f1").unwrap()),
        "{a:?}"
    );
    assert_eq!(a["gatt-0002"]["status"], "ok", "{a:?}");
    assert_eq!(
        a["gatt-0003"]["data"]["frames_b64"],
        json!([base64::engine::general_purpose::STANDARD.encode(b"ok:hello")]),
        "{a:?}"
    );
    peer.expect("written").await;

    // The next round on the same connection (one `connected`), with until_b64.
    let again = base64::engine::general_purpose::STANDARD.encode(b"again");
    send(
        &router,
        &out,
        key,
        "gatt-0004",
        "ble.write",
        json!({"id": key, "service": "fea0", "char": "fea1", "b64": again, "response": true}),
    );
    send(
        &router,
        &out,
        key,
        "gatt-0005",
        "ble.notify",
        json!({"id": key, "service": "fea0", "char": "fea2", "until_b64": base64::engine::general_purpose::STANDARD.encode(b"in")}),
    );
    let a = answers(&out, key, &["gatt-0004", "gatt-0005"]).await;
    assert_eq!(
        a["gatt-0005"]["data"]["frames_b64"],
        json!([base64::engine::general_purpose::STANDARD.encode(b"ok:again")]),
        "{a:?}"
    );
    // A notify nobody answers times out, saying how many frames it had.
    send(
        &router,
        &out,
        key,
        "gatt-0006",
        "ble.notify",
        json!({"id": key, "service": "fea0", "char": "fea2", "timeout_ms": 300}),
    );
    let a = answers(&out, key, &["gatt-0006"]).await;
    assert_eq!(a["gatt-0006"]["detail"], "timed out with 0 frames", "{a:?}");

    send(
        &router,
        &out,
        key,
        "gatt-0007",
        "ble.close",
        json!({"id": key}),
    );
    assert_eq!(
        answers(&out, key, &["gatt-0007"]).await["gatt-0007"]["status"],
        "ok"
    );
    // A device it never heard: another executor may reach it.
    send(
        &router,
        &out,
        "ble:bc5729fffe000009",
        "gatt-0008",
        "ble.read",
        json!({"service": "180a", "char": "2a23"}),
    );
    let a = answers(&out, "ble:bc5729fffe000009", &["gatt-0008"]).await;
    assert_eq!(a["gatt-0008"]["reason"], "undeliverable");

    let _ = stop_tx.send(true);
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(!dir.path().join("up").exists());
    let _ = peer.stdin.write_all(b"stop\n").await;
}

/// An MCUboot image as the platform serves it: header (version 1.6.1),
/// body, and an unprotected TLV area with its SHA-256.
fn mcuboot_image(body_len: usize) -> Vec<u8> {
    use sha2::Digest;
    let body: Vec<u8> = (0..body_len).map(|i| (i * 7 % 251) as u8).collect();
    let mut f = Vec::new();
    f.extend_from_slice(&0x96f3_b83du32.to_le_bytes());
    f.extend_from_slice(&0u32.to_le_bytes());
    f.extend_from_slice(&32u16.to_le_bytes());
    f.extend_from_slice(&0u16.to_le_bytes());
    f.extend_from_slice(&(body.len() as u32).to_le_bytes());
    f.extend_from_slice(&0u32.to_le_bytes());
    f.extend_from_slice(&[1, 6, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    f.extend_from_slice(&body);
    let hash = sha2::Sha256::digest(&f);
    f.extend_from_slice(&0x6907u16.to_le_bytes());
    f.extend_from_slice(&40u16.to_le_bytes());
    f.extend_from_slice(&0x10u16.to_le_bytes());
    f.extend_from_slice(&32u16.to_le_bytes());
    f.extend_from_slice(&hash);
    f
}

/// `ble.smp.upload` end to end: the image list, an upload the device drops
/// partway, the retry resuming from the device's offset with the kept
/// image (the source is gone by then), the slot-1 check, the test mark and
/// the reset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bumble_smp_upload_resumes_after_a_drop() {
    use sha2::Digest;
    let Some(mut peer) = Peer::script("smp_peer.py", &["40000"]).await else {
        return;
    };
    peer.expect("advertising").await;
    let dir = tempfile::tempdir().unwrap();
    let image = mcuboot_image(100_000);
    let src = dir.path().join("zephyr.signed.bin");
    std::fs::write(&src, &image).unwrap();
    std::env::set_var("PULZR_EDGE_OTA_FILE_URLS", "1");
    let out = Outbox::open(
        &dir.path().join("outbox"),
        &format!("edge-{EUI}"),
        EUI,
        1 << 24,
    )
    .unwrap();
    let cfg = BleCfg {
        enabled: true,
        transport: format!("tcp:127.0.0.1:{}", peer.port),
        interval_secs: 1,
        admit: vec!["F12233445577".into()],
        admit_all: false,
        min_rssi: -127,
        active: false,
        parsed: false,
        commands: true,
        random_address: true,
        long_range: Some(false),
    };
    let router =
        Arc::new(Router::new(true).with_firmware(Default::default(), dir.path().join("images")));
    let (_stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(ble::run(
        cfg,
        dir.path().join("keys"),
        out.clone(),
        router.clone(),
        stop_rx,
    ));
    let key = "ble:f12233fffe445577";
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while !drain(&out)
        .iter()
        .any(|(t, _)| t.ends_with(&format!("/d/{key}/up")))
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "never heard the device"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    send(&router, &out, key, "images-01", "ble.smp.images", json!({}));
    let a = answers(&out, key, &["images-01"]).await;
    assert_eq!(a["images-01"]["status"], "ok", "{}", a["images-01"]);
    assert_eq!(a["images-01"]["data"]["images"][0]["version"], "1.6.0");

    let params = json!({
        "url": format!("file://{}", src.display()),
        "sha256": hex::encode(sha2::Sha256::digest(&image)),
        "size": image.len(),
        "version": "1.6.1",
    });
    send(
        &router,
        &out,
        key,
        "upload-01",
        "ble.smp.upload",
        params.clone(),
    );
    peer.expect("drop").await;
    let a = answers(&out, key, &["upload-01"]).await;
    assert_eq!(a["upload-01"]["status"], "failed", "{}", a["upload-01"]);
    assert_eq!(a["upload-01"]["reason"], "undeliverable");

    // Fetched once: the retry works from the kept copy.
    std::fs::remove_file(&src).unwrap();
    send(&router, &out, key, "upload-02", "ble.smp.upload", params);
    let resumed = peer.expect("resume").await;
    assert!(resumed["off"].as_u64().unwrap() >= 40_000, "{resumed}");
    peer.expect("uploaded").await;
    peer.expect("test").await;
    peer.expect("reset").await;
    // `answers` drops events, so the stages are looked for as it goes.
    let mut stages = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(40);
    let mut a = std::collections::HashMap::new();
    while !a.contains_key("upload-02") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no answer to upload-02"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        for (t, b) in drain(&out) {
            if t.ends_with(&format!("/d/{key}/event")) && b["name"] == "ota.progress" {
                schema_check("event", &b);
                stages.push(b["data"]["stage"].as_str().unwrap().to_string());
            } else if t.ends_with("/cmd/res") && b["id"] == "upload-02" && b["status"] != "queued" {
                a.insert("upload-02".to_string(), b);
            }
        }
    }
    stages.dedup();
    assert_eq!(stages, ["upload", "verified", "test", "reset"]);
    let ok = &a["upload-02"];
    assert_eq!(ok["status"], "ok", "{ok}");
    let d = &ok["data"];
    assert_eq!(d["size"], image.len());
    assert!(d["resumed_from"].as_u64().unwrap() >= 40_000, "{d}");
    assert_eq!(
        d["bytes"].as_u64().unwrap() + d["resumed_from"].as_u64().unwrap(),
        image.len() as u64
    );
    assert_eq!(d["slot1"]["version"], "1.6.1");
    assert_eq!(d["slot1"]["hash"].as_str().unwrap().len(), 64);
    assert_eq!(d["before"][0]["version"], "1.6.0");
    let _ = peer.stdin.write_all(b"\n").await;
}

/// The setup service, end to end: a phone finds the gateway by the service
/// UUID, reads `identity`, asks for a WiFi scan, sends a network and a bundle
/// in chunks, and hears `adopted` before the service goes. The helper here is
/// a shell script standing in for the gateway's own.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bumble_setup_service_adopts_from_a_phone() {
    let Some(mut phone) = Peer::script("setup_phone.py", &[]).await else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path().display();
    let helper = dir.path().join("helper");
    std::fs::write(
        &helper,
        format!(
            r#"#!/bin/sh
D="{d}"
case "$1" in
status)
    if [ -f "$D/adopted" ]; then
        echo '{{"advertise":false,"state":{{"state":"adopted"}}}}'
    else
        echo '{{"advertise":true,"service_data":"869aee12599cc5bb","identity":{{"eui":"869aee12599cc5bb","board":"rpi3"}},"state":{{"state":"unadopted","wifi":"'"$(cat "$D/wifi" 2>/dev/null)"'"}}}}'
    fi ;;
wifi-scan) echo '[{{"ssid":"Site","signal":-50,"security":"psk"}}]' ;;
hello) echo '{{"eui":"869aee12599cc5bb","nonce":"'"$2"'","certSha256":"'"$3"'","registered":true,"sig":"'"$(printf %064d 1)"'","sigQr":"'"$(printf %064d 2)"'"}}' ;;
wifi-set) cat > "$D/wifi.json"; printf joining > "$D/wifi" ;;
bundle) cp "$2" "$D/bundle"; touch "$D/adopted" ;;
refuse) echo "$2" >> "$D/refused" ;;
*) exit 2 ;;
esac
"#
        ),
    )
    .unwrap();
    std::fs::set_permissions(&helper, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(ble::run_setup(
        format!("tcp:127.0.0.1:{}", phone.port),
        // Bumble's simulated link carries LE data for random addresses only.
        true,
        dir.path().join("keys"),
        ble::setup::SetupCfg {
            command: helper.clone(),
            poll: Duration::from_millis(500),
        },
        stop_rx,
    ));

    let found = phone.expect("found").await;
    assert_eq!(found["name"], "Pulzar");
    let id = phone.expect("identity").await;
    assert_eq!(id["value"]["eui"], "869aee12599cc5bb");
    assert_eq!(id["value"]["board"], "rpi3");
    // Longer than a notification carries at an iPhone's MTU: read after it.
    let hello = phone.expect("hello").await;
    assert_eq!(hello["value"]["nonce"], "1765100000.phone-nonce");
    assert_eq!(hello["value"]["sig"].as_str().unwrap().len(), 64);
    assert_eq!(hello["binding_ok"], true, "the hello signs both keys");
    let scan = phone.expect("wifi_scan").await;
    assert_eq!(scan["value"][0]["ssid"], "Site");
    phone.expect("bundle_sent").await;
    let mut states = Vec::new();
    loop {
        let s = phone.expect("state").await;
        let st = s["value"]["state"].as_str().unwrap().to_string();
        states.push(s["value"].clone());
        if st == "adopted" {
            break;
        }
    }
    assert!(states.iter().any(|s| s["wifi"] == "joining"), "{states:?}");
    let wifi: Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("wifi.json")).unwrap()).unwrap();
    assert_eq!(wifi, json!({"ssid": "Site", "key": "hunter22"}));
    assert_eq!(
        std::fs::read(dir.path().join("bundle")).unwrap(),
        b"signed-bundle-".repeat(40)
    );
    let refused = std::fs::read_to_string(dir.path().join("refused")).unwrap();
    assert!(
        refused.contains("not sealed"),
        "a bundle in the clear is refused: {refused}"
    );
    let _ = phone.stdin.write_all(b"\n").await;
    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
}
