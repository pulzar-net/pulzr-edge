"""A scripted phone for pulzr-edge's setup service test.

Like beacon.py: two virtual controllers on one simulated link, one reached
by the module under test over H4 on TCP. This one is a phone app: it scans
for the setup service UUID, connects,
reads `identity`, asks for a signed hello, subscribes to `state` and
`wifi_scan`, asks for a WiFi scan,
sends a WiFi network, then a bundle in chunks, and reports what it saw.

    python setup_phone.py PORT

Events go to stdout as JSON lines. A line on stdin ends it.
"""

import asyncio
import hashlib
import json
import os
import sys

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey, X25519PublicKey
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305
from cryptography.hazmat.primitives.kdf.hkdf import HKDF

from bumble.controller import Controller
from bumble.core import UUID, AdvertisingData
from bumble.device import Device, Peer
from bumble.hci import Address
from bumble.host import Host
from bumble.link import LocalLink
from bumble.transport import open_transport
from bumble.transport.common import AsyncPipeSink

BASE = "5A11{:04X}-3ADF-46A6-8BEF-8EEDB30A9DB7"
SERVICE, IDENTITY, BUNDLE, WIFI_SCAN, WIFI_SET, STATE, HELLO = (UUID(BASE.format(n)) for n in range(7))


def emit(event, **kw):
    print(json.dumps({"event": event, **kw}), flush=True)


async def main():
    port = int(sys.argv[1])
    link = LocalLink()
    transport = await open_transport(f"tcp-server:127.0.0.1:{port}")
    Controller("DUT", host_source=transport.source, host_sink=transport.sink, link=link)
    controller = Controller("PHONE", link=link)
    phone = Device(address=Address("F1:22:33:44:55:88"), host=Host(controller, AsyncPipeSink(controller)))
    await phone.power_on()
    emit("ready")

    found = asyncio.get_running_loop().create_future()

    def on_advert(adv):
        uuids = adv.data.get(AdvertisingData.COMPLETE_LIST_OF_128_BIT_SERVICE_CLASS_UUIDS) or []
        if SERVICE not in uuids or found.done():
            return
        # Bumble's simulated link answers a scan request with the advertising
        # data again, never the set's scan response, so the service data
        # (scan_response() in setup.rs, unit-tested there) is not checked here.
        found.set_result(adv)

    phone.on("advertisement", on_advert)
    await phone.start_scanning(active=True)
    adv = await found
    await phone.stop_scanning()
    emit("found", address=str(adv.address), name=adv.data.get(AdvertisingData.COMPLETE_LOCAL_NAME))

    connection = await phone.connect(adv.address)
    peer = Peer(connection)
    await peer.request_mtu(185)  # what an iPhone asks for
    await peer.discover_services([SERVICE])
    service = peer.get_services_by_uuid(SERVICE)[0]
    await service.discover_characteristics()
    ch = {c.uuid: c for c in service.characteristics}

    identity = json.loads(await peer.read_value(ch[IDENTITY]))
    emit("identity", value=identity)

    # A notification says the value changed and carries at most MTU - 3
    # bytes of it: a WiFi list is read whole, a state when it was cut.
    states = asyncio.Queue()
    scans = asyncio.Queue()
    await peer.subscribe(ch[STATE], lambda v: states.put_nowait(bytes(v)))
    await peer.subscribe(ch[WIFI_SCAN], lambda v: scans.put_nowait(None))

    # The hello carries the phone's X25519 key; the gateway answers with its
    # own, the binding the gateway signed covers both, and both derive the
    # key the bundle is sealed under (what the app does with CryptoKit).
    nonce = "1765100000.phone-nonce"
    mine = X25519PrivateKey.generate()
    mine_pub = mine.public_key().public_bytes(serialization.Encoding.Raw, serialization.PublicFormat.Raw)
    hellos = asyncio.Queue()
    await peer.subscribe(ch[HELLO], lambda v: hellos.put_nowait(None))
    await peer.write_value(ch[HELLO], f"{nonce}:{mine_pub.hex()}".encode(), with_response=True)
    await asyncio.wait_for(hellos.get(), 20)
    hello = json.loads(await peer.read_value(ch[HELLO]))
    gw_pub = bytes.fromhex(hello["gatewayKey"])
    binding = hashlib.sha256(mine_pub + gw_pub).digest()
    shared = mine.exchange(X25519PublicKey.from_public_bytes(gw_pub))
    key = HKDF(hashes.SHA256(), 32, binding, b"pulzar-seal\n" + nonce.encode()).derive(shared)

    def seal(aad, plain):
        n = os.urandom(12)
        return n + ChaCha20Poly1305(key).encrypt(n, plain, aad)

    emit("hello", value=hello, binding_ok=hello["certSha256"] == binding.hex())

    await peer.write_value(ch[WIFI_SCAN], b"\x01", with_response=True)
    await asyncio.wait_for(scans.get(), 20)
    emit("wifi_scan", value=json.loads(await peer.read_value(ch[WIFI_SCAN])))

    wifi = json.dumps({"ssid": "Site", "key": "hunter22"}).encode()
    await peer.write_value(ch[WIFI_SET], seal(b"pulzar-wifi", wifi), with_response=True)

    async def send_bundle(data):
        parts = [data[i : i + 200] for i in range(0, len(data), 200)]
        for i, part in enumerate(parts):
            head = (1 if i == 0 else 0) | (2 if i == len(parts) - 1 else 0)
            await peer.write_value(ch[BUNDLE], bytes([head]) + part, with_response=True)

    bundle = b"signed-bundle-" * 40  # 560 bytes, more than one write
    await send_bundle(bundle)  # in the clear: refused
    await send_bundle(seal(b"pulzar-bundle", bundle))
    emit("bundle_sent", size=len(bundle))

    while True:
        v = await asyncio.wait_for(states.get(), 30)
        try:
            s = json.loads(v)
        except ValueError:  # cut at the MTU
            s = json.loads(await peer.read_value(ch[STATE]))
        emit("state", value=s)
        if s.get("state") == "adopted":
            break

    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
    await reader.readline()
    await transport.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as e:  # noqa: BLE001 - reported to the test, which fails on it
        emit("error", detail=repr(e))
        raise
