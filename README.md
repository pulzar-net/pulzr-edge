# pulzr-edge

[![CI](https://github.com/pulzar-net/pulzr-edge/actions/workflows/ci.yml/badge.svg)](https://github.com/pulzar-net/pulzr-edge/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/pulzar-net/pulzr-edge?label=release)](https://github.com/pulzar-net/pulzr-edge/releases)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

The daemon that turns a [PulzrOS](https://oss.pulzr.net/PulzrOS/) gateway
into one front door for every wire and radio around it. Modbus meters,
Bluetooth LE sensors, Zigbee and Z-Wave networks, Matter devices and IP
devices on the LAN each become devices in
[Pulzr Net](https://app.pulzr.net). They share one protocol, keep their
readings through outages, and take commands back. It is static Rust, one
binary per module, small enough that a module fits on a 32 MB router.

**[PulzrOS docs](https://oss.pulzr.net/PulzrOS/)** ·
**[Add-ons](https://oss.pulzr.net/PulzrOS/addons.html)** ·
**[Radio modules](https://oss.pulzr.net/PulzrOS/radio-modules.html)** ·
**[Plugged-in radios](https://oss.pulzr.net/PulzrOS/usb-radios.html)** ·
**[Releases](https://github.com/pulzar-net/pulzr-edge/releases)**

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/edge-flow-dark.svg">
  <img alt="Devices on the left (Modbus meters, Bluetooth LE sensors, Zigbee, Z-Wave and Matter devices, IP devices on the LAN) each connect to their own pulzr-edge process on a PulzrOS gateway. Every process writes to an on-disk store-and-forward queue and its own MQTT session, which carry up and state messages to the Pulzr Net broker at app.pulzr.net, where codecs decode frames into readings for device pages, dashboards, alerts, the API and agents. Commands come back down and are answered queued, sent, delivered, then ok, refused or failed. pulzr-probe names each radio as it is plugged in." src="docs/images/edge-flow-light.svg">
</picture>

- **The gateway sees what's plugged in.** `pulzr-probe` ships in every
  PulzrOS image. It names a Zigbee, Z-Wave, Thread, Bluetooth or LoRaWAN
  radio the moment it is plugged in, without writing a byte to a port it
  cannot name. That matters because the same USB serial chips sit inside the
  RS-485 adapters on live Modbus buses. Pulzr Net then offers the add-on
  for it.
- **One process per bus or radio.** Each module is its own binary, installed
  as its own [add-on](https://oss.pulzr.net/PulzrOS/addons.html). A gateway
  carries only what it runs, and one stack failing never takes another down.
  The radio stacks are this project's own:
  [zigbee-bridge](https://github.com/pulzar-net/zigbee-bridge),
  [zwave-bridge](https://github.com/pulzar-net/zwave-bridge),
  [bluetooth-bridge](https://github.com/pulzar-net/bluetooth-bridge) and
  [matter-bridge](https://github.com/pulzar-net/matter-bridge), in Rust, with
  no BlueZ, Zigbee2MQTT or Z-Wave JS on the gateway.
- **Raw where the cloud decodes, readings where the gateway can.** A Modbus
  register map turns registers into named readings on the gateway. A Zigbee
  frame or a Bluetooth advertisement goes up as received, and Pulzr Net
  decodes it with the device's codec, from catalogs like
  [zigbee-codec-catalog](https://github.com/pulzar-net/zigbee-codec-catalog).
  A new device type needs a codec, not a firmware update.
- **Nothing is lost offline.** Everything goes through a bounded on-disk
  queue. When the uplink drops, readings wait. When it returns, they go
  oldest first, each until the broker acknowledges it. A per-device `seq`
  that only moves forward lets the platform drop repeats.
- **Commands come back down,** checked before anything is written:
  `settings.set`, `register.write`, `gatt.write`, `zigbee.zcl`. Each is
  answered on `cmd/res` as it goes: `queued`, `sent`, `delivered`, then `ok`,
  `refused` or `failed`.
- **People change networks, not messages.** Forming, pairing, backing up and
  restoring a Zigbee or Z-Wave network only happens through the gateway's
  console API, from a person signed in to Pulzr Net, never over MQTT. Network
  keys stay in a root-only file on the gateway, and backups go over HTTPS.

## Modules

| Module | Binary (add-on) | Devices | Keys |
|---|---|---|---|
| Modbus RTU and TCP | `pulzr-edge` (pulzr-modbus) | meters, PLCs, drives on RS-485 or the LAN | `modbus:<gateway>.<bus>.<unit>` |
| Bluetooth LE | `pulzr-edge-ble` (pulzr-ble) | advertising sensors and beacons, GATT devices | `ble:<EUI-64>` |
| Zigbee | `pulzr-edge-zigbee` (pulzr-zigbee) | a coordinator on an EmberZNet, Z-Stack or deCONZ dongle | `zigbee:<IEEE>` |
| Z-Wave | `pulzr-edge-zwave` (pulzr-zwave) | a controller on a Serial API stick, S0, S2, SmartStart | `zwave:<home id>.<node>` |
| Matter | `pulzr-edge-matter` (pulzr-matter) | the gateway as a controller in its organization's fabric | `matter:<fabric>.<node>` |
| IP requests | `pulzr-edge ip` | HTTP, gRPC, TCP and UDP to LAN devices, made for their codecs | `ext:<id>` |

Every binary is pulzr-edge built with one feature. `cargo build` with the
defaults builds them all into one, for development and the tests.

## Quick start

### On a PulzrOS gateway

1. [Flash PulzrOS](https://oss.pulzr.net/PulzrOS/getting-started.html) and
   adopt the gateway in [Pulzr Net](https://app.pulzr.net).
2. Plug in a radio. Pulzr Net offers what fits the radio the gateway found,
   such as **Turn On Bluetooth** or **Set Up Zigbee Network**. Accepting
   installs the add-on, which is signed and built for exactly the release
   the gateway runs. Modbus is an add-on too, and its buses and register
   maps live in `/etc/pulzr-edge/`.
3. Pair devices from the gateway's page. Their readings arrive on their own
   pages.

### On your machine, with no hardware

The Modbus simulator answers from the same register maps the daemon reads.
Any local MQTT broker will do.

```sh
cargo build --features sim --bin pulzr-edge --bin pulzr-edge-sim
mosquitto -p 1883 &
target/debug/pulzr-edge-sim --listen 127.0.0.1:5020 \
  --unit 17 --map examples/maps/generic-energy-meter.toml &

mkdir -p /tmp/pulzr-edge && echo local > /tmp/pulzr-edge/password
cp examples/maps/generic-energy-meter.toml /tmp/pulzr-edge/
cat > /tmp/pulzr-edge/config.toml <<'TOML'
gateway_eui = "aabbccddeeff0011"
state_dir = "/tmp/pulzr-edge/state"

[broker]
host = "127.0.0.1"
port = 1883
tls = false                  # a local test broker only
username = "aabbccddeeff0011"
password_file = "/tmp/pulzr-edge/password"

[[bus]]
id = "lan-0"
kind = "tcp"
address = "127.0.0.1:5020"

[[bus.unit]]
id = 17
map = "generic-energy-meter.toml"   # relative to this file
TOML

target/debug/pulzr-edge /tmp/pulzr-edge/config.toml &
mosquitto_sub -p 1883 -t 'pulzr/#' -v
```

```
pulzr/a/edge-aabbccddeeff0011/d/modbus:aabbccddeeff0011.lan-0.17/state {"online":true,"package":"example-energy-meter",...}
pulzr/a/edge-aabbccddeeff0011/d/modbus:aabbccddeeff0011.lan-0.17/up {"r":[{"v":{"power":169.2,"voltage":56.3,...}}],"seq":0,...}
```

## Protocol

Topics are `pulzr/a/<adapter>/d/<key>/{up,state,settings,event,cmd/res}` out
and `pulzr/a/<adapter>/d/<key>/cmd` in, over MQTT 5 and TLS. The adapter id
defaults to `edge-<gateway-eui>`; with a client certificate, it must match
the name in it. The messages are the Pulzr adapter
protocol, version 1. Its JSON Schema is
[`crates/pulzr-protocol/schema/protocol.schema.json`](crates/pulzr-protocol/schema/protocol.schema.json),
and the daemon builds every message through types generated from it.

## Modbus

### What it does

- Each Modbus unit is a device with the key `modbus:<gateway-eui>.<bus>.<unit>`.
- Polls each unit on its register map's schedule, one request in flight per bus
  (polls and writes never interleave), with a timeout, retries and backoff.
- Reports a field on **change past its deadband** or when its **heartbeat** runs
  out, as `up` with a per-device `seq`, `r`, `rx` and `link.modbus`.
- Publishes per-unit `state` (`online`, `last_heard`, `package`) when a unit stops
  answering (after `offline_after` failed polls) and when it comes back.
- Takes `cmd` for `settings.set` and `register.write`, only for registers the map
  marks writable, and answers `cmd/res` with `queued`, `sent`, `delivered`, `ok`
  (write echoed by the device), or `refused` (`invalid`, `unknown`) / `failed`
  (`expired`, `busy`, `undeliverable`, `error`). A successful write also publishes
  `settings` with `by` set to the command id.
- Everything it publishes goes through a bounded on-disk queue first. While the
  broker is away messages wait; on reconnect they are sent oldest first, one at a
  time, each until its PubAck. `seq` is kept per device on disk and only moves
  forward across restarts (gapless after a clean stop; after a crash it skips
  ahead, which the platform's `seq` dedup accepts).

### Configuration

`pulzr-edge <config.toml>`. See `examples/config.toml`.

```toml
gateway_eui = "aabbccddeeff0011"
state_dir = "/var/lib/pulzr-edge"       # buffer and seq counters

[broker]
host = "mqtt.example.net"
port = 8883
ca = "/etc/ssl/certs/ca-certificates.crt"
username = "aabbccddeeff0011"            # the gateway's broker login ...
password_file = "/var/run/pulzr-edge/password"
# ... or a client certificate of its own instead of the two lines above:
# cert = "/etc/pulzr-edge/client.pem"
# key = "/etc/pulzr-edge/client.key"

[buffer]
max_bytes = 8388608

[[bus]]                                  # RS-485
id = "rs485-0"
kind = "rtu"
serial = "/dev/ttyUSB0"
baud = 9600                              # parity "none"|"even"|"odd", data_bits, stop_bits
timeout_ms = 1000
retries = 2

[[bus.unit]]
id = 17
map = "maps/generic-energy-meter.toml"   # relative to the config file

[[bus]]                                  # Modbus TCP
id = "lan-0"
kind = "tcp"
address = "192.168.1.50:502"

[[bus.unit]]
id = 1
map = "maps/generic-energy-meter.toml"
```

Broker auth is `cert` + `key` (mutual TLS) or `username` + `password_file`, never
both and never neither; config load refuses it otherwise. `password_file` holds
the password alone (a trailing newline is trimmed) and is read at every connect,
so a rotated token is picked up on the next reconnect without a restart. With
either, TLS verifies the server against `ca`. `tls = false` in `[broker]` is for a local test broker only. Put `state_dir` on
storage that survives reboots and tolerates writes (the buffer is append-only and
the `seq` file is rewritten once per 1000 messages per device, but a small flash
overlay is still the wrong place).

### Register map

TOML or JSON (by file extension), validated on load and described by
[`schema/register-map.schema.json`](schema/register-map.schema.json). It is the
Modbus part of a device package: which registers exist and what they mean.

```toml
# ILLUSTRATIVE: a made-up energy meter. Addresses and scaling are invented to show the
# format, not taken from any vendor's documentation.
schema = 0
model = "example-energy-meter"
poll_interval = 10
heartbeat = 300

[[fields]]
id = "power"             # reading key in `up`
function = 4             # read: 1 coils, 2 discrete inputs, 3 holding, 4 input registers
address = 4              # zero-based, as on the wire
type = "f32"             # u16 i16 u32 i32 f32 bool
unit = "W"
deadband = 10            # report when it moved by more than this (0 = any change)
poll_interval = 5

[[fields]]
id = "energy"
function = 4
address = 6
type = "u32"
word_order = "little"    # words: big (AB CD, default) or little (CD AB)
byte_order = "big"       # bytes inside a word: big (default) or little
scale = 0.01             # engineering value = raw * scale + offset
unit = "kWh"
heartbeat = 900

[[fields]]
id = "report_period"
function = 3
address = 100
type = "u16"
writable = true          # settings.set / register.write may change it
min = 1                  # limits applied to writes
max = 3600
```

The full example is `examples/maps/generic-energy-meter.toml`.

- A 32 bit value on the wire as `12 34 56 78` is `word_order = big, byte_order =
  big`; `56 78 12 34` is `little` words; `34 12 78 56` is `little` bytes; both
  reversed is `78 56 34 12`.
- `bool` is a coil or discrete input (functions 1, 2), or a register that is
  non-zero (3, 4), or one bit of a register with `bit = n`.
- Writable: functions 1 and 3 only. The write function is derived (5 for a coil,
  6 for one register, 16 for two) and `write_function` overrides it (5, 15, 6, 16)
  for devices that insist on one.
- Fields within `max_gap` registers (default 4) of each other, same function and
  poll interval, share one request.

#### Commands

```json
{ "v": 1, "id": "c7e1a2b3-0001", "name": "settings.set", "params": { "report_period": 60, "relay": true } }
{ "v": 1, "id": "c7e1a2b3-0002", "name": "register.write", "params": { "field": "report_period", "value": 60 } }
{ "v": 1, "id": "c7e1a2b3-0003", "name": "register.write", "params": { "address": 100, "function": 3, "value": 60 } }
```

All of a command's writes are checked before the first one is made; any field that
is not writable, unknown, out of range or of the wrong type refuses the whole
command with `invalid`.

### Simulator

`pulzr-edge-sim` is a Modbus TCP device simulator for testing the whole Modbus path
on a gateway without hardware. It reads the same register maps as the daemon and
uses the daemon's own codec, so word order, byte order, scale and types match.

```sh
pulzr-edge-sim --listen 127.0.0.1:5020 --unit 17 --map examples/maps/generic-energy-meter.toml \
               [--unit 18 --map other.toml]...
```

Point a `tcp` bus of the daemon at it. Readable fields follow a slow sine or random
walk inside the field's `min`/`max` (else 0 to 100, widened to cross the deadband);
bools toggle now and then. Writable fields (functions 1 and 3) accept functions 5, 6,
15 and 16 and keep the value, so `settings.set` and `register.write` round-trip; any
other write answers illegal data address. Every write is logged (`RUST_LOG=info`).
Build it from source with `cargo build --release --features sim --bin pulzr-edge-sim`;
releases publish `pulzr-edge-sim-<arch>-linux-musl` next to the daemon.

## Bluetooth LE (`pulzr-edge ble`)

The gateway's own Bluetooth controller, through `bluetooth-host` from
[bluetooth-bridge](https://github.com/pulzar-net/bluetooth-bridge) (a host
stack over raw HCI: the Linux HCI user channel, H4 serial, or TCP; no BlueZ).
It runs as its own process, `pulzr-edge ble <config.toml>`, with its own
buffer under `state_dir/ble` and its own MQTT session (client id
`<adapter>-ble`) under the same adapter and login. It runs only with
`[ble] enabled = true`, and an empty `admit` list is refused unless
`admit_all = true`.

- Each device heard is `ble:<EUI-64>` (its address, or the identity its
  private address resolves to, with `fffe` in the middle). Once per
  `interval_secs` it gets one `up`: the latest advertising data (and scan
  response) as `raw`, the best RSSI of the interval in `rx`, and `link.ble`
  (`adv`, the PDU kind such as `adv_nonconn_ind`; `tx_power`; `phy: "coded"`
  when the latest advertisement came on the LE Coded PHY; and with `parsed = true`
  every AD field and decoded beacon). The platform's BLE stage decodes `raw`
  as it does for every adapter.
- `long_range` scans the LE Coded PHY (long range, S=8) as well as 1M, with
  extended scanning, half of every 100 ms on each. Unset, it is on whenever
  the controller has Coded scanning (a BU840XE does) and 1M only otherwise.
  `long_range = false` opts out: 1M only, all the time. `long_range = true`
  on a controller without Coded scanning logs a warning and scans 1M.
- The controller is the device `ble:<its EUI-64>`: `state` online while the
  stack runs, and the intents `ble.advertise` (`data`, `scan_response`,
  `interval_ms`, `connectable`, `legacy`; answers `ok {set}`) and
  `ble.advertise.stop` (`set`).
- A device's key takes `gatt.discover`, `gatt.read` (`characteristic`,
  `service`) and `gatt.write` (`characteristic`, `value` base64, `response`),
  all with `secure` to pair or encrypt first: `queued`, `delivered` once
  connected, then `ok` (with `value` or `services`), `failed undeliverable`
  when this gateway has not heard it connectable or cannot connect.
- Every process of an adapter receives the adapter's commands: the Modbus
  process answers only `modbus:` keys and the BLE process only `ble:` keys.

Tests: `tests/ble.rs` checks the bodies against the protocol schema, and runs
the module end to end against Google's Bumble (a virtual controller and a
scripted beacon, `tests/bumble/beacon.py`) in CI.

## IP requests (`pulzr-edge ip`)

Requests to devices on the gateway's LAN, made for their device type's codec
([IP devices](https://app.pulzr.net/docs/ip-devices)): `ip.http`, `ip.grpc`, `ip.tcp` and `ip.udp` for
an `ext:` key, in order per device, `ip.wifi.join` and `ip.wifi.leave` for
an accessory reached over its own Wi-Fi, and `ip.subnet.free`, which an
accessory's codec moves the accessory's own LAN by. It answers the
accessory's own /24 (`same: true`) when nothing the gateway finds clashes with
it, else a /24 from 198.18.0.0/15, then 10.0.0.0/8, seeded by `seed` (the
accessory's key) and clear of: every route but those on the accessory's own
device, the LAN's and a joined network's subnets, other accessories, and the
/16 around each private address seen as an uplink's DNS server, in the
connection table, or as a router on the way out of an uplink (a TTL probe
toward 1.1.1.1, unprivileged, by IP_RECVERR). `clash` says what the old one
overlapped. The codec runs in Pulzr and knows the
device (an IP camera's settings API); this knows nothing about any device. It
runs as its own process, `pulzr-edge ip <config.toml>`, with its own buffer
under `state_dir/ip` and its own MQTT session (client id `<adapter>-ip`). SIGHUP re-reads the file's `[ip]` for every request from then on,
without dropping the broker session or a request in flight.

It also runs mcumgr SMP over an accessory's USB serial port, for a radio
accessory such as a Bluetooth dongle with an update port beside its HCI:
`usb.smp.images` (`{usb, wait_s}`, the image list, retried for up to 120 s
while the port comes back), `usb.smp.reset` (`{usb}`, a restart, for an
accessory that is up but stuck) and `usb.smp.upload` (`{usb, url, sha256,
size}`: the image fetched under `[firmware]` as `ble.smp.upload` fetches one,
then uploaded, marked for a test boot and reset). An upload holds the
gateway's Bluetooth (`/usr/sbin/pulzr-ble hold`, PulzrOS's, when there is one)
and resumes it (`pulzr-ble resume`) once the accessory is back on the new
image and has confirmed it, or after 120 s: a dongle's controller does not
survive its flash being written while it scans. `usb` is the accessory's USB id
(`vid`, `pid`, and `serial` or `port`), matched against the serial ports
pulzr-probe sees. The framing is Zephyr's SMP console: base64 lines of at
most 127 bytes, CRC-16/XMODEM, 256-byte chunks.

```toml
[ip]
lan = ["192.168.8.1/24", "10.0.0.2/24"]   # the gateway's addresses on the LAN, with their prefixes
accessory = [{ address = "192.168.1.1", device = "eth1" }]  # an accessory's own address, and the interface it is out of
wifi_join = "/usr/libexec/pulzr/wifi-join" # joins a network for a round; key on stdin
```

| Fence | |
|---|---|
| Where | Only an address on one of `lan`'s subnets, never the gateway's own, the network or the broadcast address; an address in `accessory`, out of its `device` only (a stick's LAN out of the box is often the site's own, 192.168.1.0/24); or, while joined, a device on the joined network. The address is the platform's (the device's record), never the codec's |
| Joins | `wifi_join start` reads `{ssid, key, hidden, security, window_s}` on stdin and prints `{iface, address}`; `wifi_join stop` leaves. The program owns the window: it leaves when it ends whatever this process does. `via: "wifi"` binds a request to the joined interface |
| HTTP | No redirects, no proxy; `ip.http` answers `status`, `headers` and `body` (or `body_b64`) |
| gRPC | `ip.grpc` `{address, port, path: "/pkg.Service/Method", message_b64, timeout_ms?, max_bytes?, via?, label?}` is one unary call over h2c (HTTP/2 with prior knowledge, no TLS, no compression). `message_b64` is the request message as the codec encoded it; this adds the 5-byte frame. It answers `{ok, http_status, grpc_status, grpc_message, messages_b64}`: each response message with its frame taken off, the status from the trailers or, for a trailers-only answer, the headers (with none, gRPC's HTTP mapping: a 200 is 2, UNKNOWN), `grpc_message` percent-decoded, and `ok` only when `grpc_status` is 0. A non-zero status is an answer, not a failure |
| Size | A body or a read at most 48 KiB; over it is `failed error` |
| Time | `timeout_ms` at most 30 s; no answer in time is `failed undeliverable` |
| Log | The key and the request's name, never its params or answer: a device's login rides in them |

## Radio modules

`pulzr-edge radio serve <radio id> <config>` runs one coordinator, a Zigbee
or Z-Wave network on a radio pulzr-probe found, as a process of its own with
its own buffer and MQTT session (client id `<adapter>-<radio id>`). Its
protocol and keys are in `/etc/pulzr-edge/radios/<radio id>.json` (0600), its
port comes from pulzr-probe's report, and it is driven through a root-only
control socket, `/var/run/pulzr-edge/radio/<radio id>.sock`:

```sh
echo '{"seconds": 180}' | pulzr-edge radio usb-10c4_ea60-9e2adbd1 permit
```

Params come on stdin, never the command line, because they may carry a key.
Every change comes from a person through the gateway's console API, never
MQTT. The ops, events, backups and the person-only rule are the contract in
PulzrOS's [Radio modules](https://oss.pulzr.net/PulzrOS/radio-modules.html);
a stack implements `radio::RadioModule` and adds itself to `radio::factory`.

## pulzr-probe

What radios are plugged into this gateway, for PulzrOS's claim report and its
retained MQTT state (`radios.detected`, pulzr-protocol's `detectedRadio`).
PulzrOS ships it in every image, not as an add-on, so a gateway can say what it
has before anything is installed; it has to stay under 500 KB on flash
(squashfs, so xz-compressed: about 200 KB on aarch64; release.yml fails the
build otherwise), which is why it has no async runtime and no argument parser.
The binary itself is about 490 KB on aarch64 and 740 KB on mipsel, most of it
std's backtrace support and musl.

```sh
pulzr-probe                       # scan: write /var/run/pulzr-probe/radios.json and print it
pulzr-probe identify <radio id>   # a person's Identify: probe a port nobody could name
pulzr-probe assign <radio id> modbus|none   # "This is a Modbus adapter", or undo it
pulzr-probe check [radios.json]   # check a table
pulzr-probe sx130x --spi <slot>   # read one SPI concentrator slot, for a LoRaWAN stack's own detection

  --spi <spidev>[:<reset>[:<power>[:<companion reset>...]]]   a concentrator slot on SPI (boot scan only)
  --gpiochip <path>                                           the lines' chip (/dev/gpiochip0)
  --claimed <protocol>                                        its stack owns these radios: name, never ask
  --skip-port <usb port>                                      one of the gateway's own parts is on it: never list, never ask
```

1. **Identity from sysfs**, never from the port's name: USB vendor and product
   id, manufacturer, product and serial strings, interface number and physical
   port path (`1-1.2`), for every `ttyUSB*`, `ttyACM*` and USB Bluetooth
   controller (`hciN`). An onboard UART or Bluetooth chip is the board's to
   declare and is not listed.
2. **Named from `radios.json`.** A match on a unique USB id (ConBee II
   `1cf1:0030`, a Z-Wave controller's `0658:0200`) or, for an id in `bridges`,
   a product string that names a radio ("Home Assistant Connect ZBT-1",
   "SLZB-07", "ConBee III"). A bridge chip (CP210x, CH9102, CH340, FTDI,
   PL2303) is never named by its id: those sit inside the RS-485 adapters
   Modbus sites use, and a probe frame on a live fieldbus is garbage on it.
   `pulzr-probe check` (and the test suite, on the table that ships) refuses
   a bridge entry with no product string, a product string under four
   characters, and two entries that could both match one device. The table
   grows by product strings, never by widening a match.
3. **Probed only when named**, only with the probes its entry lists, never
   while any process has the port open, never once a person has said it is a
   Modbus adapter. An adapter nobody could name is `unidentified` with
   `probe: not-allowed` until a person runs Identify on it from the console;
   what Identify finds is kept in `/etc/pulzr-probe/decisions.json` with the
   Modbus assignments. A radio still in the same place keeps its `since` and its
   answer and is not asked again on the next hotplug event.

What a probe asks sits behind `probe::Prober`, and `Builtin` is what ships:

| Kind | Frames | From |
|---|---|---|
| `zwave-serial` | NAK, `GET_SERIAL_API_CAPABILITIES`; then, only from a controller, its version, id, init data, capabilities and RF region (reads only) | `zwave_serial::probe` in pulzar-net/zwave-bridge (feature `zwave`, on by default) |
| `spinel` | `NCP_VERSION` and `CAPS` over HDLC-lite (reads only) | pulzr-probe's own `spinel.rs` |
| `ezsp` | ASH RST, EZSP `version`, `getValue(VERSION_INFO)`, `getEui64`, the manufacturer and board tokens (reads only) | `zigbee_host::probe` in pulzar-net/zigbee-bridge (feature `zigbee`, on by default) |
| `znp` | the CC2652 bootloader-skip byte, SYS_PING, SYS_VERSION, UTIL_GET_DEVICE_INFO (reads only) | `zigbee_host::probe`, zigbee-bridge v0.2.0 |
| `deconz` | VERSION, MAC_ADDRESS (reads only) | `zigbee_host::probe`, zigbee-bridge v0.2.0 |
| `sx130x-usb` | `REQ_PING` to Semtech's USB reference MCU, which answers its unique id and firmware (reads only) | pulzr-probe's own `sx130x.rs`, frames from sx1302_hal's `loragw_mcu.c` |
| `sx130x-spi` | one reset with the slot's own lines, then the SX1302/3 `COMMON_VERSION` or SX1301 version register | pulzr-probe's own `sx130x.rs`, frames from sx1302_hal's `loragw_spi.c` |

A kind with no probe built in answers `probe: unavailable`: the adapter is
reported as the table says it ships (`protocol`, `ncp`) and nothing is written
to its port. Each probe is bounded (about 3 s) and closes the
port before it returns.

LoRaWAN concentrators on SPI (a Pi's HAT) have no discovery, so the caller
names each slot with `--spi`, with the lines the board wires to it, and a slot
is listed (`bus: spi`, `spi-spidev0.0`) only when a real version answers
(0x10 SX1302, 0x12 SX1303, 0x67 SX1301): an empty header reads 0x00, 0xff or
a constant. The lines are only those, never a sweep (trying lines until one
resets a chip put a Waveshare HAT's GNSS into standby), and are held through
the GPIO character device for the read and handed back after, since
concentratord claims the same ones. A scan without `--spi` keeps what the last
one found: only a boot scan pulses a reset. Once the gateway's LoRaWAN stack is
installed it passes `--claimed lorawan`, and a concentrator is named and never
asked.

A USB port given as `--skip-port` is left out altogether: PulzrOS passes the
ports of the gateway's own parts, its cellular modem and a power board's serial
bridge. A modem's AT and diagnostic ports are cellular's, not radios; listed,
an EG95 was four unidentified serial adapters on one port.

Coordinators on the LAN (SLZB-06, UZG-01) come from mDNS: PulzrOS saves
`ubus call umdns browse` to `/var/run/pulzr-probe/mdns.json`, and a service type
in the table's `lan` list becomes a radio with `bus: lan`.

## Repository layout

| Path | What |
|---|---|
| `crates/pulzr-protocol` | message types generated at build time from `schema/protocol.schema.json` with [typify](https://crates.io/crates/typify); round-trip and schema tests against the protocol repo's examples |
| `crates/pulzr-edge` | the daemon: `config`, `buffer`, `outbox`, `mqtt`, `modbus/`, `ble/`, `radio/` (the radio module contract and control socket), `zigbee/`, `zwave/`, `matter`, `ip`, and the simulator (`sim`) |
| `crates/pulzr-probe` | names the radios plugged into a gateway; `radios.json` is its table of known adapters |
| `schema/register-map.schema.json` | JSON Schema of the register map, generated from the Rust types |
| `examples/` | a config and one register map for a made-up energy meter |

The protocol crate keeps a copy of the protocol schema. To take a new version of
the contract, copy `schema/protocol.schema.json` and the `examples/` from the
protocol repo into `crates/pulzr-protocol/{schema,tests/fixtures}` and run the
tests. Cross-field rules the Rust types cannot carry (`seq` or `dedup`; a reason
with `refused` and `failed`) are stripped for generation and checked against the
schema in the tests; the daemon builds its messages through the generated types so
the string patterns (ids, keys, reading names) are enforced when it publishes.

## Build and test

```sh
cargo test --workspace            # unit tests, protocol round trips, in-process Modbus TCP server
UPDATE_SCHEMA=1 cargo test -p pulzr-edge --test schema   # regenerate schema/register-map.schema.json
cargo build --release
```

Release builds are size optimised (`opt-level = "s"`, LTO, stripped, abort on panic).

### Targets

Gateways run musl, and the release binaries are static. A tag `v<version>`
(the workspace version) runs `.github/workflows/release.yml`, which runs the
whole test suite for each target under qemu-user, builds, and publishes the
binaries with a `SHA256SUMS`:

| Asset | Target | PulzrOS arch |
|---|---|---|
| `pulzr-edge-aarch64-linux-musl` | `aarch64-unknown-linux-musl` | `aarch64_cortex-a53`, `-a72`, `-a76` (Pi 3, 4, 5) |
| `pulzr-edge-mipsel-linux-musl` | `mipsel-unknown-linux-musl` | `mipsel_24kc` (RAK7268, RAK7289, GL-SFT1200) |
| `pulzr-edge-mips-linux-musl` | `mips-unknown-linux-musl` | `mips_24kc` (Dragino LPS8N) |

`pulzr-edge-sim-*` and `pulzr-probe-*` are published the same way.

By hand, with [zig](https://ziglang.org) and
[cargo-zigbuild](https://github.com/rust-cross/cargo-zigbuild):

```sh
rustup target add aarch64-unknown-linux-musl
cargo zigbuild --release -p pulzr-edge --target aarch64-unknown-linux-musl

# mipsel is tier 3: std is built on nightly, and zig supplies musl's C runtime
rustup toolchain install nightly --profile minimal -c rust-src
RUSTFLAGS="-C target-feature=+crt-static -C link-self-contained=no" \
  cargo +nightly zigbuild --release -p pulzr-edge \
  --target mipsel-unknown-linux-musl -Zbuild-std=std,panic_abort
```

`ring` (under `rustls`) has no MIPS assembly and compiles its portable C there:
slower handshakes, same results. The release workflow pins the nightly it was
tested with.

## Not done yet

- Native RS-485 ports and direction control (`TIOCSRS485`) for boards that
  have one; today RTU relies on a USB adapter that handles direction itself.
- A Modbus unit scan, a `settings` snapshot at start, and function 15/16
  batching of adjacent writes.

## License

Apache-2.0. Maintained by [Pulzr](https://github.com/pulzar-net).
