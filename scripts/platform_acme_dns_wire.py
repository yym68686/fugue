"""Bounded authoritative DNS measurements, including reuse of a live TCP flow."""

import ipaddress
import secrets
import socket
import struct

TYPES = {"A": 1, "NS": 2, "CNAME": 5, "SOA": 6, "TXT": 16, "AAAA": 28}


def question(name, kind, ident):
    qname = b"".join(bytes([len(label)]) + label.encode("ascii") for label in name.split(".")) + b"\x00"
    return struct.pack("!6H", ident, 0, 1, 0, 0, 0) + qname + struct.pack("!HH", TYPES[kind], 1)


def name_at(packet, offset):
    labels, resume, length = [], None, 0
    for _ in range(128):
        size = packet[offset]
        if size == 0:
            return ".".join(labels), resume if resume is not None else offset + 1
        if size & 0xc0 == 0xc0:
            target = ((size & 63) << 8) + packet[offset + 1]
            if not 12 <= target < offset:
                break
            if resume is None:
                resume = offset + 2
            offset = target
        elif size <= 63 and offset + 1 + size <= len(packet):
            length += size + 1
            if length > 254:
                break
            label = packet[offset + 1:offset + 1 + size].decode("ascii").lower()
            if "." in label:
                break
            labels.append(label)
            offset += size + 1
        else:
            break
    raise ValueError("invalid DNS response name")


def rdata(packet, start, end, kind):
    raw = packet[start:end]
    if kind in (1, 28) and len(raw) == (4 if kind == 1 else 16):
        return str(ipaddress.ip_address(raw))
    if kind in (2, 5):
        name, offset = name_at(packet, start)
        if offset == end:
            return name
    if kind == 6:
        primary, offset = name_at(packet, start)
        mailbox, offset = name_at(packet, offset)
        if offset + 20 == end:
            return (primary, mailbox, *struct.unpack_from("!5I", packet, offset))
    if kind == 16:
        chunks = []
        while start < end:
            size = packet[start]
            start += 1
            if start + size > end:
                break
            chunks.append(packet[start:start + size].hex())
            start += size
        else:
            return tuple(chunks)
    raise ValueError("invalid or unexpected DNS response data")


def parse(packet, name, kind, ident):
    try:
        qid, flags, qd, an, ns, ar = struct.unpack_from("!6H", packet)
        if (qid != ident or flags & 0xfff0 != 0x8400 or qd != 1 or ar or an + ns > 64 or
                flags & 15 not in (0, 2, 3)):
            raise ValueError("DNS response is not an exact nonrecursive authoritative response")
        echoed, offset = name_at(packet, 12)
        qtype, qclass = struct.unpack_from("!HH", packet, offset)
        if (echoed, qtype, qclass) != (name, TYPES[kind], 1):
            raise ValueError("DNS response question differs")
        offset += 4
        sections = []
        for count in (an, ns):
            records = []
            for _ in range(count):
                owner, offset = name_at(packet, offset)
                typ, klass, _ttl, size = struct.unpack_from("!HHIH", packet, offset)
                start, end = offset + 10, offset + 10 + size
                if klass != 1 or end > len(packet):
                    raise ValueError("DNS response record class or length differs")
                records.append((owner, typ, rdata(packet, start, end, typ)))
                offset = end
            if len(records) != len(set(records)):
                raise ValueError("DNS response contains duplicate records")
            sections.append(tuple(sorted(records)))
        if offset != len(packet):
            raise ValueError("DNS response length differs")
        return (flags & 15, *sections)
    except (IndexError, struct.error, UnicodeError) as error:
        raise ValueError("malformed DNS response") from error


def receive(stream, count):
    data = bytearray()
    while len(data) < count:
        received = stream.recv(count - len(data))
        if not received:
            raise OSError("existing DNS TCP flow closed")
        data.extend(received)
    return bytes(data)


def exchange(stream, tcp, name, kind):
    ident = secrets.randbits(16)
    data = question(name, kind, ident)
    if tcp:
        stream.sendall(struct.pack("!H", len(data)) + data)
        length = struct.unpack("!H", receive(stream, 2))[0]
        if not 12 <= length <= 8192:
            raise ValueError("DNS response frame exceeds bound")
        raw = receive(stream, length)
    else:
        stream.send(data)
        raw = stream.recv(8193)
        if len(raw) > 8192:
            raise ValueError("DNS response packet exceeds bound")
    return parse(raw, name, kind, ident)


def open_socket(address, port, tcp):
    ip = ipaddress.ip_address(address)
    if tcp:
        return socket.create_connection((address, port), timeout=3)
    stream = socket.socket(socket.AF_INET if ip.version == 4 else socket.AF_INET6, socket.SOCK_DGRAM)
    try:
        stream.settimeout(3)
        stream.connect((address, port))
        return stream
    except (OSError, ValueError):
        stream.close()
        raise


def query(address, port, tcp, name, kind):
    with open_socket(address, port, tcp) as stream:
        return exchange(stream, tcp, name, kind)
