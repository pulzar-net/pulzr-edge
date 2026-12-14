// A module's own binary (pulzr-edge-zigbee and the rest) is built with that
// module's feature alone, so the imports and helpers of the processes it does
// not run go unused there; the default build, which CI lints, has them all.
#![cfg_attr(
    not(all(feature = "modbus", feature = "ip")),
    allow(unused_imports, dead_code)
)]

use anyhow::{Context, Result};
use pulzr_edge::{config::Config, mqtt, outbox::Outbox};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::watch;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let first = args.next();
    let (ble, path): (bool, PathBuf) = match first.as_deref() {
        Some("--version" | "-V") => {
            println!("pulzr-edge {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Some("--help" | "-h") | None => usage(),
        Some("radio") => return radio(args.collect()).await,
        Some("ip") => match (args.next(), args.next(), args.next()) {
            (Some(cmd), Some(p), Some(op)) if cmd == "request" => {
                return ip_request(Config::load(std::path::Path::new(&p))?, &op).await
            }
            (Some(p), None, None) => {
                return run_ip(PathBuf::from(&p), Config::load(std::path::Path::new(&p))?).await
            }
            _ => usage(),
        },
        Some("ble-setup") => {
            let (Some(transport), Some(dir)) = (args.next(), args.next()) else {
                usage()
            };
            tracing_subscriber::fmt()
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| "info".into()),
                )
                .init();
            let command = args.next().unwrap_or_else(|| "pulzr-setup".into());
            return run_ble_setup(transport, dir.into(), command.into()).await;
        }
        Some("ble") => match args.next() {
            Some(p) => (true, p.into()),
            None => usage(),
        },
        Some(p) => (false, p.into()),
    };
    let cfg = Config::load(&path)?;

    let filter =
        tracing_subscriber::EnvFilter::try_new(&cfg.log.level).unwrap_or_else(|_| "info".into());
    let sub = tracing_subscriber::fmt().with_env_filter(filter);
    if cfg.log.json {
        sub.json().init();
    } else {
        sub.init();
    }

    if ble {
        return run_ble(cfg).await;
    }
    run_modbus(cfg, path).await
}

/// `pulzr-edge <config>`: the Modbus buses.
#[cfg(feature = "modbus")]
async fn run_modbus(cfg: Config, path: PathBuf) -> Result<()> {
    use pulzr_edge::config::BusKind;
    use pulzr_edge::modbus::{bus, regmap::RegisterMap};
    use std::collections::HashMap;
    use tokio::sync::mpsc;

    let adapter = cfg.adapter();
    let out = Outbox::open(
        &cfg.state_dir,
        &adapter,
        &cfg.gateway_eui,
        cfg.buffer.max_bytes,
    )?;
    tracing::info!(version = env!("CARGO_PKG_VERSION"), %adapter, queued = out.pending(), "pulzr-edge starting");

    let (stop_tx, stop_rx) = watch::channel(false);
    let base = path.parent().map(PathBuf::from).unwrap_or_default();
    let mut router = bus::Router::default();
    let mut tasks = Vec::new();
    let mut maps: HashMap<PathBuf, Arc<RegisterMap>> = HashMap::new();
    for b in &cfg.buses {
        let (tx, rx) = mpsc::channel(32);
        let mut units = Vec::new();
        for u in &b.units {
            let file = base.join(&u.map);
            let map = match maps.get(&file) {
                Some(m) => m.clone(),
                None => {
                    let m = Arc::new(RegisterMap::load(&file)?);
                    maps.insert(file, m.clone());
                    m
                }
            };
            let key = cfg.device_key(&b.id, u.id);
            router.add(&key, map.clone(), tx.clone());
            units.push(bus::UnitSpec {
                key,
                unit: u.id,
                map,
                offline_after: u.offline_after,
            });
        }
        let kind = match &b.kind {
            BusKind::Rtu {
                serial,
                baud,
                parity,
                data_bits,
                stop_bits,
            } => BusKind::Rtu {
                serial: serial.clone(),
                baud: *baud,
                parity: parity.clone(),
                data_bits: *data_bits,
                stop_bits: *stop_bits,
            },
            BusKind::Tcp { address } => BusKind::Tcp {
                address: address.clone(),
            },
        };
        let s = bus::BusSettings {
            id: b.id.clone(),
            kind,
            timeout: Duration::from_millis(b.timeout_ms),
            retries: b.retries,
            backoff: Duration::from_millis(b.backoff_ms),
            turnaround: Duration::from_millis(b.turnaround_ms),
        };
        tasks.push(tokio::spawn(bus::run(
            s,
            units,
            out.clone(),
            rx,
            stop_rx.clone(),
        )));
    }

    let opts = mqtt::options(&cfg.broker, &adapter).context("broker options")?;
    let session = tokio::spawn(mqtt::run(
        opts,
        cfg.broker.clone(),
        out.clone(),
        Arc::new(router),
        stop_rx.clone(),
    ));

    shutdown_signal().await;
    tracing::info!("shutting down");
    let _ = stop_tx.send(true);
    for t in tasks {
        let _ = tokio::time::timeout(Duration::from_secs(10), t).await;
    }
    let _ = tokio::time::timeout(Duration::from_secs(5), session).await;
    out.flush();
    tracing::info!(left_in_buffer = out.pending(), "stopped");
    Ok(())
}

#[cfg(not(feature = "modbus"))]
async fn run_modbus(_cfg: Config, _path: PathBuf) -> Result<()> {
    anyhow::bail!("this pulzr-edge runs no Modbus buses; that is pulzr-edge's own binary")
}

fn usage() -> ! {
    eprintln!(
        "usage: pulzr-edge <config.toml>                       Modbus
       pulzr-edge ble <config.toml>                   Bluetooth LE ([ble] in the config)
       pulzr-edge ble-setup <transport> <dir> [command]  only the setup service a phone app adopts
                                                      the gateway through (command: pulzr-setup)
       pulzr-edge ip <config.toml>                    requests to LAN devices ([ip] in the config)
       pulzr-edge ip request <config.toml> <op> < params.json  one request (ip.http, ip.tcp, ip.udp)
       pulzr-edge radio serve <radio id> <config.toml>  a radio module (docs/radio-modules.md in PulzrOS)
       pulzr-edge radio <radio id> <op> < params.json   one op, as the console API sends it"
    );
    std::process::exit(2);
}

/// `pulzr-edge radio`: run a radio's module, or send it one op. The op's
/// params come on stdin, never the command line, because they may carry a
/// network key. Prints the result; on a refusal prints the reason on stderr
/// and exits 2 (bad request), 1 (refused or busy) or 3 (no module running).
async fn radio(args: Vec<String>) -> Result<()> {
    use pulzr_edge::radio::{self, control, Paths};
    let mut paths = Paths::default();
    if let Ok(run) = std::env::var("PULZR_EDGE_RUN") {
        paths.run = run.into();
    }
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["serve", id, config] => {
            let cfg = Config::load(std::path::Path::new(config))?;
            let filter = tracing_subscriber::EnvFilter::try_new(&cfg.log.level)
                .unwrap_or_else(|_| "info".into());
            tracing_subscriber::fmt().with_env_filter(filter).init();
            radio::serve(cfg, id, paths).await
        }
        [id, op] if radio::valid_radio_id(id) => {
            use std::io::Read;
            let mut input = String::new();
            std::io::stdin().read_to_string(&mut input)?;
            let params: serde_json::Value = if input.trim().is_empty() {
                serde_json::json!({})
            } else {
                match serde_json::from_str(&input) {
                    Ok(v) => v,
                    Err(_) => {
                        eprintln!("The request is not JSON.");
                        std::process::exit(2);
                    }
                }
            };
            let answer = control::ask(&paths.socket(id), id, op, params).await;
            if answer["ok"] == true {
                println!("{}", answer["result"]);
                return Ok(());
            }
            eprintln!(
                "{}",
                answer["error"]
                    .as_str()
                    .unwrap_or("The radio module refused.")
            );
            std::process::exit(match answer["code"].as_str() {
                Some("bad-request") => 2,
                Some("no-module") => 3,
                _ => 1,
            });
        }
        _ => usage(),
    }
}

/// `pulzr-edge ble`: the gateway's Bluetooth controller, as its own process
/// with its own buffer and MQTT session (client id `<adapter>-ble`) under
/// the same adapter and broker login.
#[cfg(not(all(target_endian = "little", feature = "ble")))]
async fn run_ble(_cfg: Config) -> Result<()> {
    anyhow::bail!(
        "this pulzr-edge has no Bluetooth (pulzr-edge-ble has it, on little-endian machines)"
    )
}

#[cfg(all(target_endian = "little", feature = "ble"))]
async fn run_ble(cfg: Config) -> Result<()> {
    let Some(ble) = cfg.ble.clone().filter(|b| b.enabled) else {
        tracing::warn!("Bluetooth is off ([ble] enabled = false); nothing to do");
        std::process::exit(3);
    };
    let adapter = cfg.adapter();
    let dir = cfg.state_dir.join("ble");
    let out = Outbox::open(
        &dir.join("outbox"),
        &adapter,
        &cfg.gateway_eui,
        cfg.buffer.max_bytes,
    )?;
    tracing::info!(version = env!("CARGO_PKG_VERSION"), %adapter, transport = %ble.transport, queued = out.pending(), "pulzr-edge ble starting");
    let (stop_tx, stop_rx) = watch::channel(false);
    let router = Arc::new(
        pulzr_edge::ble::commands::Router::new(ble.commands)
            .with_firmware(cfg.firmware.clone(), dir.join("images")),
    );
    let opts = mqtt::options(&cfg.broker, &format!("{adapter}-ble")).context("broker options")?;
    let session = tokio::spawn(mqtt::run(
        opts,
        cfg.broker.clone(),
        out.clone(),
        Arc::new(router.clone()),
        stop_rx.clone(),
    ));
    let radio = tokio::spawn(pulzr_edge::ble::run(
        ble,
        dir.join("keys"),
        out.clone(),
        router,
        stop_rx,
    ));
    shutdown_signal().await;
    tracing::info!("shutting down");
    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(10), radio).await;
    let _ = tokio::time::timeout(Duration::from_secs(5), session).await;
    out.flush();
    tracing::info!(left_in_buffer = out.pending(), "stopped");
    Ok(())
}

/// `pulzr-edge ble-setup`: the setup service alone, for a gateway with no
/// broker login yet (src/ble/setup.rs).
#[cfg(not(all(target_endian = "little", feature = "ble")))]
async fn run_ble_setup(_t: String, _dir: PathBuf, _command: PathBuf) -> Result<()> {
    anyhow::bail!(
        "this pulzr-edge has no Bluetooth (pulzr-edge-ble has it, on little-endian machines)"
    )
}

#[cfg(all(target_endian = "little", feature = "ble"))]
async fn run_ble_setup(transport: String, dir: PathBuf, command: PathBuf) -> Result<()> {
    tracing::info!(version = env!("CARGO_PKG_VERSION"), transport = %transport, command = %command.display(), "pulzr-edge ble-setup starting");
    let (stop_tx, stop_rx) = watch::channel(false);
    let cfg = pulzr_edge::ble::setup::SetupCfg {
        command,
        poll: Duration::from_secs(5),
    };
    let task = tokio::spawn(async move {
        pulzr_edge::ble::run_setup(transport.clone(), false, dir, cfg, stop_rx).await
    });
    tokio::select! {
        r = task => return r?,
        _ = shutdown_signal() => {}
    }
    let _ = stop_tx.send(true);
    Ok(())
}

#[cfg(not(feature = "ip"))]
async fn run_ip(_path: PathBuf, _cfg: Config) -> Result<()> {
    anyhow::bail!("this pulzr-edge makes no IP requests (pulzr-edge-ip does)")
}

/// `pulzr-edge ip request <config> <op> < params.json`: one request to a LAN
/// device, fenced to the config's `[ip] lan` as the daemon's are, for the
/// gateway console's MCP tools and an author trying a codec's requests by
/// hand. The params come on stdin (they may carry a device's password); the
/// answer is one JSON line: `{"ok": true, "answer": {...}}` with what the
/// request answered (an HTTP request's `status`, `headers` and `body` or
/// `body_b64`; a TCP or UDP one's `b64`), or `{"ok": false, "status":
/// "refused" | "failed", "reason", "error"}`.
#[cfg(feature = "ip")]
async fn ip_request(cfg: Config, op: &str) -> Result<()> {
    let Some(ip) = cfg.ip.clone() else {
        anyhow::bail!("no [ip] in the config");
    };
    let mut input = String::new();
    std::io::Read::read_to_string(&mut std::io::stdin(), &mut input)?;
    let params: serde_json::Value =
        serde_json::from_str(&input).context("the params on stdin are JSON")?;
    let out = match pulzr_edge::ip::request(&ip, op, &params).await {
        Ok(answer) => serde_json::json!({"ok": true, "answer": answer.unwrap_or_default()}),
        Err((status, reason, error)) => {
            serde_json::json!({"ok": false, "status": status, "reason": reason, "error": error})
        }
    };
    println!("{out}");
    Ok(())
}

#[cfg(not(feature = "ip"))]
async fn ip_request(_cfg: Config, _op: &str) -> Result<()> {
    anyhow::bail!("this pulzr-edge makes no IP requests (pulzr-edge-ip does)")
}

/// `pulzr-edge ip`: requests to the LAN's devices for their codecs, as its own
/// process with its own buffer and MQTT session (client id `<adapter>-ip`).
#[cfg(feature = "ip")]
async fn run_ip(path: PathBuf, cfg: Config) -> Result<()> {
    let filter =
        tracing_subscriber::EnvFilter::try_new(&cfg.log.level).unwrap_or_else(|_| "info".into());
    tracing_subscriber::fmt().with_env_filter(filter).init();
    let Some(ip) = cfg.ip.clone() else {
        tracing::warn!("no [ip] in the config; nothing to do");
        std::process::exit(3);
    };
    let adapter = cfg.adapter();
    let out = Outbox::open(
        &cfg.state_dir.join("ip"),
        &adapter,
        &cfg.gateway_eui,
        cfg.buffer.max_bytes,
    )?;
    tracing::info!(version = env!("CARGO_PKG_VERSION"), %adapter, subnets = ip.lan.len(), "pulzr-edge ip starting");
    let (stop_tx, stop_rx) = watch::channel(false);
    let router = Arc::new(pulzr_edge::ip::Router::new(ip).with_firmware(
        cfg.firmware.clone(),
        cfg.state_dir.join("ip").join("images"),
    ));
    let opts = mqtt::options(&cfg.broker, &format!("{adapter}-ip")).context("broker options")?;
    let session = tokio::spawn(mqtt::run(
        opts,
        cfg.broker.clone(),
        out.clone(),
        Arc::new(router.clone()),
        stop_rx,
    ));
    // SIGHUP: the file again, its [ip] for every job from now on. The broker
    // session, the buffer and the jobs in flight carry on.
    tokio::spawn(async move {
        use tokio::signal::unix::{signal, SignalKind};
        let Ok(mut hup) = signal(SignalKind::hangup()) else {
            return;
        };
        while hup.recv().await.is_some() {
            match Config::load(&path).map(|c| c.ip) {
                Ok(Some(ip)) => {
                    tracing::info!(
                        subnets = ip.lan.len(),
                        accessories = ip.accessory.len(),
                        "[ip] reloaded"
                    );
                    router.reload(ip);
                }
                Ok(None) => tracing::warn!("no [ip] in the reloaded config; keeping the last"),
                Err(e) => tracing::warn!("reloading {}: {e:#}; keeping the last", path.display()),
            }
        }
    });
    shutdown_signal().await;
    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(5), session).await;
    out.flush();
    Ok(())
}

async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
}
