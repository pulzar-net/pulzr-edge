"""A scripted MCUboot device for pulzr-edge's `ble.smp.*` tests.

Like beacon.py: two virtual controllers on one simulated link, one reached
by the module under test over H4 on TCP. This one is a connectable device
with mcumgr's SMP service, answering img_mgmt (image state read and write,
upload) and os_mgmt reset as Zephyr does: an upload that starts again at
offset 0 with the same `sha` as one in progress is answered with the
offset it got to (a resume). With DROP_AT, the link is dropped once the
upload passes that many bytes, before the request is answered.

    python smp_peer.py PORT [DROP_AT]

Events go to stdout as JSON lines. A line on stdin ends it.
"""

import asyncio
import hashlib
import json
import struct
import sys

import cbor2
from bumble import gatt
from bumble.controller import Controller
from bumble.device import Device
from bumble.hci import Address
from bumble.host import Host
from bumble.link import LocalLink
from bumble.transport import open_transport
from bumble.transport.common import AsyncPipeSink

SMP_SERVICE = "8D53DC1D-1DB7-4CD3-868B-8A527460AA84"
SMP_CHAR = "DA2E7828-FBCE-4E01-AE9E-261174997C48"
OLD_HASH = hashlib.sha256(b"the running image").digest()
ADV = bytes.fromhex("020106") + bytes([9, 0x09]) + b"smp-peer"


def emit(event, **kw):
    print(json.dumps({"event": event, **kw}), flush=True)


def tlv_hash(f):
    hdr, prot, size = struct.unpack_from("<HHI", f, 8)
    at = hdr + size + prot
    magic, total = struct.unpack_from("<HH", f, at)
    assert magic == 0x6907
    end, at = at + total, at + 4
    while at + 4 <= end:
        kind, n = struct.unpack_from("<HH", f, at)
        if kind == 0x10:
            return f[at + 4 : at + 4 + n]
        at += 4 + n
    raise ValueError("no SHA-256 TLV")


async def main():
    port = int(sys.argv[1])
    drop_at = int(sys.argv[2]) if len(sys.argv) > 2 else None
    link = LocalLink()
    transport = await open_transport(f"tcp-server:127.0.0.1:{port}")
    Controller("DUT", host_source=transport.source, host_sink=transport.sink, link=link)
    controller = Controller("DEVICE", link=link)
    device = Device(address=Address("F1:22:33:44:55:77"), host=Host(controller, AsyncPipeSink(controller)))

    slots = {0: {"slot": 0, "version": "1.6.0", "hash": OLD_HASH, "active": True,
                 "confirmed": True, "bootable": True, "pending": False, "permanent": False}}
    up = {"sha": None, "len": 0, "buf": bytearray()}
    rx = bytearray()
    state = {"dropped": drop_at is None}

    def images():
        return {"images": [dict(s) for _, s in sorted(slots.items())]}

    def answer(connection, header, body):
        op, flags, _, group, seq, cmd = header
        payload = cbor2.dumps(body)
        frame = struct.pack(">BBHHBB", op + 1, flags, len(payload), group, seq, cmd) + payload
        n = connection.att_mtu - 3
        for i in range(0, len(frame), n):
            asyncio.get_running_loop().create_task(device.notify_subscriber(connection, char, frame[i : i + n]))

    def handle(connection, header, body):
        op, _, _, group, _, cmd = header
        if (group, cmd) == (1, 0) and op == 0:
            return answer(connection, header, images())
        if (group, cmd) == (1, 0) and op == 2:
            s = slots.get(1)
            if s is None or body.get("hash") != s["hash"] or body.get("confirm"):
                return answer(connection, header, {"rc": 3})
            s["pending"] = True
            emit("test", hash=s["hash"].hex())
            return answer(connection, header, images())
        if (group, cmd) == (1, 1):
            off, data = body["off"], body["data"]
            if off == 0:
                if body.get("sha") == up["sha"] and body.get("len") == up["len"] and len(up["buf"]):
                    emit("resume", off=len(up["buf"]))
                    return answer(connection, header, {"rc": 0, "off": len(up["buf"])})
                up.update(sha=body["sha"], len=body["len"], buf=bytearray())
                slots.pop(1, None)
            if off != len(up["buf"]):
                return answer(connection, header, {"rc": 0, "off": len(up["buf"])})
            up["buf"] += data
            if not state["dropped"] and len(up["buf"]) >= drop_at:
                state["dropped"] = True
                emit("drop", off=len(up["buf"]))
                asyncio.get_running_loop().create_task(connection.disconnect())
                return None
            if len(up["buf"]) == up["len"]:
                image = bytes(up["buf"])
                assert hashlib.sha256(image).digest() == up["sha"]
                major, minor, rev = struct.unpack_from("<BBH", image, 20)
                slots[1] = {"slot": 1, "version": f"{major}.{minor}.{rev}", "hash": tlv_hash(image),
                            "active": False, "confirmed": False, "bootable": True,
                            "pending": False, "permanent": False}
                emit("uploaded", size=len(image))
            return answer(connection, header, {"rc": 0, "off": len(up["buf"])})
        if (group, cmd) == (0, 5):
            emit("reset")
            answer(connection, header, {})
            asyncio.get_running_loop().call_later(0.2, lambda: asyncio.ensure_future(connection.disconnect()))
            return None
        return answer(connection, header, {"rc": 8})

    def written(connection, value):
        rx.extend(value)
        while len(rx) >= 8:
            header = struct.unpack_from(">BBHHBB", rx, 0)
            n = 8 + header[2]
            if len(rx) < n:
                return
            frame = bytes(rx[:n])
            del rx[:n]
            handle(connection, header, cbor2.loads(frame[8:]) if n > 8 else {})

    char = gatt.Characteristic(
        SMP_CHAR,
        gatt.Characteristic.Properties.WRITE_WITHOUT_RESPONSE | gatt.Characteristic.Properties.NOTIFY,
        gatt.Characteristic.WRITEABLE,
        gatt.CharacteristicValue(write=written),
    )
    device.add_service(gatt.Service(SMP_SERVICE, [char]))
    await device.power_on()
    device.on("connection", lambda c: (rx.clear(), emit("connected")))
    emit("ready")
    await device.start_advertising(
        advertising_data=ADV,
        advertising_interval_min=20,
        advertising_interval_max=20,
        auto_restart=True,
    )
    emit("advertising", address=str(device.random_address))
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
    await reader.readline()
    await transport.close()


if __name__ == "__main__":
    asyncio.run(main())
