"""One mutually authenticated, ordered control stream per Lab connection."""

import json
import secrets
import socket
import ssl
import struct

_FRAME = struct.Struct("!II")
_WRITE = struct.Struct("!I")
_MAX = 4 << 20
MAX_RANGES = 65536


def _tls(config, server):
    purpose = ssl.Purpose.CLIENT_AUTH if server else ssl.Purpose.SERVER_AUTH
    context = ssl.create_default_context(purpose, cafile=config["ca"])
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_cert_chain(config["certificate"], config["private_key"])
    return context


def secure(raw, config, *, server):
    from hashlib import sha256

    raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    raw.settimeout(config.get("control_timeout_s", 180))
    sock = _tls(config, server).wrap_socket(raw, server_side=server,
                                          server_hostname=None if server else config["server_name"])
    try:
        if not secrets.compare_digest(sha256(sock.getpeercert(binary_form=True)).hexdigest(),
                                      config["peer_certificate_sha256"]):
            raise PermissionError("unexpected peer certificate")
        return sock
    except BaseException:
        sock.close()
        raise


def _receive(sock, length):
    buf = bytearray(length)
    view = memoryview(buf)
    while view:
        count = sock.recv_into(view)
        if not count:
            raise ConnectionError("Lab control stream closed")
        view = view[count:]
    return buf


def send(sock, sequence, data):
    if not 0 < len(data) <= _MAX:
        raise ValueError("invalid control frame size")
    sock.sendall(_FRAME.pack(sequence, len(data)) + data)


def receive(sock, sequence):
    actual, length = _FRAME.unpack(_receive(sock, _FRAME.size))
    if actual != sequence or not 0 < length <= _MAX:
        raise ValueError("invalid control sequence or frame length")
    return _receive(sock, length)


def encode(data):
    return json.dumps(data, separators=(",", ":"), allow_nan=False).encode()


def write_request(tickets, ranges):
    import numpy as np

    return (b"W" + _WRITE.pack(len(tickets)) + np.asarray(tickets, dtype=">u8").tobytes()
            + np.asarray(ranges, dtype=">u4").tobytes())


def unpack_write(payload):
    n, = _WRITE.unpack_from(payload, 1)
    start = 5 + n * 8
    count, tail = divmod(len(payload) - start, 16)
    if not 0 < n <= 4096 or not 0 < count <= MAX_RANGES or tail:
        raise ValueError("invalid WRITE plan")
    tickets = [v for v, in struct.iter_unpack("!Q", memoryview(payload)[5:start])]
    return tickets, list(struct.iter_unpack("!IIII", memoryview(payload)[start:]))


class Rejected(RuntimeError):
    pass


class Channel:
    def __init__(self, sock):
        self.sock, self.sequence = sock, 0

    def exchange(self, payload):
        self.sequence += 1
        send(self.sock, self.sequence, payload)
        data = json.loads(receive(self.sock, self.sequence))
        if "error" in data:
            detail = f", errno={data['errno']}" if type(data.get("errno")) is int else ""
            raise Rejected(f"owner rejected Lab operation ({data['error']}{detail})")
        return data

    def close(self):
        self.sock.close()
