"""The service's HTTP door as the tests need it (crates/gateway/src/http.rs is the real one):
streams in memory, a position that is an index, and the faults a network has."""

import base64
import json
import re
import socket
import ssl
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit


def _token(i: int) -> str:
    return base64.urlsafe_b64encode(str(i).encode()).decode().rstrip("=")


def _index(token: str) -> int:
    return int(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))) if token else 0


# An epoch as the real door's: nanoseconds since 1970, past the integers a float holds.
EPOCH = 1795419701882271098


def _event(body: bytes, seq: int) -> dict:
    e = {"writer": "http-fake", "epoch": EPOCH, "seq": seq, "time_us": 0}
    try:
        return e | {"text": body.decode()}
    except UnicodeDecodeError:
        return e | {"base64": base64.b64encode(body).decode()}


class Fake:
    """A door on a free port. `streams` is what it stores. `faults` are taken one an append:
    "429" and "507" refuse it unstored, "503-stored" and "reset-stored" store it and lose the
    answer, "late" (an owner's) cuts the connection and stores it after the next owner's read. `drop_mid`: the next tail message is cut in half and the connection with it.
    `drop()`: every open tail's connection goes. `mute`: a tail opened now hears nothing.
    `garble`: a tail's messages are not JSON. `crlf`: a tail's lines end in CRLF, a field's
    colon has no space after it, and a page's data is two lines (an SSE proxy's way). `connections`:
    how many were opened to the door. `close_after`: an answer closes its connection without
    saying so (a keep-alive connection the door timed out). `tls`: (cert, key) to serve HTTPS. `cut_reads`: so many reads are answered 200 with
    a body that does not parse. Owned streams: `owners` (name -> the newest claim's epoch,
    whether this door holds its owner, the delete's floor), `restart()` (the door holds no
    owner), `owned` (each owned append's headers, as sent). Agents: `dedup_ids` (each raw
    event's `Precog-Dedup-Id`), `groups` ((stream, group) -> its committed position)."""

    def __init__(self, page_size: int = 3, tls: tuple[str, str] | None = None):
        self.streams: dict[str, list[bytes]] = {}
        self.key, self.faults, self.drop_mid, self.mute = "good", [], False, False
        # an encoded event's key -> its bytes, as hex
        self.keys: dict[str, str] = {}
        self.page_size, self.asked, self.garble, self.cut_reads = page_size, "", False, 0
        self.changed = threading.Condition()
        self.drops = 0
        self.crlf, self.close_after, self.connections = False, False, 0
        self.owners: dict[str, dict] = {}
        self.owned: list[dict] = []
        # agents' mailboxes: each raw event's Precog-Dedup-Id, as sent; groups' positions
        self.dedup_ids: list[str] = []
        self.groups: dict[tuple[str, str], str] = {}
        self.clock = EPOCH - 1000
        door = self

        class Handler(BaseHTTPRequestHandler):
            # (keep-alive, as the real door: a tail closes its connection when it ends)
            protocol_version = "HTTP/1.1"
            # (an answer's head and body are two writes: Nagle held the second for the
            # client's delayed ack, 40 ms a request on a kept connection)
            disable_nagle_algorithm = True

            def log_message(self, *_):
                pass

            def setup(self):
                super().setup()
                door.connections += 1

            def say(self, status: int, v: dict | bytes):
                body = v if isinstance(v, bytes) else json.dumps(v).encode()
                # (looked at before the answer goes: once it has, the client may set it)
                self.close_connection |= door.close_after
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                door.serve(self)

            do_POST = do_DELETE = do_GET

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        if tls:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.load_cert_chain(*tls)
            self.server.socket = ctx.wrap_socket(self.server.socket, server_side=True)
        self.url = f"{'https' if tls else 'http'}://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, args=(0.01,), daemon=True).start()

    def close(self):
        self.drop()
        self.server.shutdown()
        self.server.server_close()

    def restart(self):
        for o in self.owners.values():
            o["held"] = False

    def drop(self):
        with self.changed:
            self.drops += 1
            self.changed.notify_all()

    def page(self, name: str, at: int) -> dict:
        got = self.streams.get(name, [])[at : at + self.page_size]
        events = [_event(b, at + i) for i, b in enumerate(got)]
        return {"events": events, "cursor": _token(at + len(got))}

    def serve(self, h: BaseHTTPRequestHandler):
        drops = self.drops  # (before the key is looked at: a tail of a key since revoked ends)
        u = urlsplit(h.path)
        q = {k: v[0] for k, v in parse_qs(u.query, keep_blank_values=True).items()}
        body = h.rfile.read(int(h.headers.get("Content-Length", 0)))
        if h.headers.get("Authorization") != f"Bearer {self.key}":
            return h.say(401, {"code": "unauthorized", "error": "a tenant's token"})
        if u.path == "/v1/usage":
            self.asked = u.query
            return h.say(200, {"requests": 1, "appended_events": 3, "appended_bytes": 0,
                               "read_bytes": 0, "stored": None, "stored_at_ms": 0})
        if u.path == "/v1/streams":
            prefix, after, limit = q.get("prefix", "acme/"), q.get("after", ""), int(q.get("limit", 100))
            names = sorted(n for n in self.streams if n.startswith(prefix) and n > after)
            return h.say(200, {"streams": names[:limit], "more": len(names) > limit})
        m = re.fullmatch(r"/v1/streams/(.+?)(/events|/tail|/claim|/cursor)?", u.path)
        if not m:
            return h.say(404, {"code": "not_found", "error": "no such request"})
        name, what = unquote(m[1]), m[2]
        if not name.startswith("acme/"):
            return h.say(403, {"code": "forbidden", "error": f"forbidden: {name}"})
        # (a fake's time is an event's index; the door's rules: not with a cursor, and a
        # reconnect's Last-Event-ID over it)
        if "from_time" in q and q.get("cursor"):
            return h.say(400, {"code": "bad_request", "error": "a cursor or a from_time, not both"})
        at = _index(q.get("cursor") or h.headers.get("Last-Event-ID", ""))
        if "from_time" in q and not h.headers.get("Last-Event-ID"):
            # (an event's time is its index: a seek past the last is the stream's end)
            at = min(int(q["from_time"]), len(self.streams.get(name, [])))
        if what == "/cursor":
            if not q.get("group"):
                return h.say(400, {"code": "bad_request", "error": "a position is a group's: ?group="})
            if h.command == "POST":
                self.groups[(name, q["group"])] = body.decode()
                return h.say(200, {"committed": True})
            return h.say(200, {"cursor": self.groups.get((name, q["group"]), "")})
        if h.command == "POST" and what == "/events" and "Precog-Dedup-Id" in h.headers:
            self.dedup_ids.append(h.headers["Precog-Dedup-Id"])
        if h.command == "DELETE" and not what:
            fault = self.faults.pop(0) if self.faults else None
            if fault == "429":
                return h.say(429, {"code": "rate_limited", "error": "over the rate: try again"})
            self.streams.pop(name, None)
            self.deletes = getattr(self, "deletes", 0) + 1
            if name in self.owners:
                self.owners[name]["floor"] = EPOCH + 1
            if fault == "503-stored":
                return h.say(503, {"code": "unavailable", "error": "no answer in time"})
            return h.say(200, {"deleted_below": EPOCH + 1})
        if h.command == "POST" and what == "/claim":
            fault = self.faults.pop(0) if self.faults else None
            if fault == "429":
                return h.say(429, {"code": "rate_limited", "error": "over the append rate: try again"})
            o = self.owners.setdefault(name, {"floor": 0})
            self.clock = max(self.clock, o["floor"]) + 1
            o.update(epoch=self.clock, held=True)
            return h.say(200, {"epoch": self.clock, "next_seq": len(self.streams.get(name, []))})
        if h.command == "POST" and what == "/events" and "Precog-Owner-Epoch" in h.headers:
            self.owned.append(dict(h.headers))
            fault = self.faults.pop(0) if self.faults else None
            if fault == "429":
                return h.say(429, {"code": "rate_limited", "error": "over the append rate: try again"})
            if fault == "400":
                return h.say(400, {"code": "bad_request", "error": "not an encoded event"})
            epoch, o = int(h.headers["Precog-Owner-Epoch"]), self.owners.get(name, {"floor": 0, "epoch": 0})
            events = self.streams.setdefault(name, [])
            if o["floor"] > epoch:
                return h.say(404, {"code": "deleted", "error": "the stream is deleted", "deleted_below": o["floor"]})
            if o["epoch"] > epoch:
                return h.say(409, {"code": "fenced", "error": "fenced", "epoch": o["epoch"]})
            if o["epoch"] != epoch or not o.get("held"):
                return h.say(409, {"code": "reclaim", "error": "this gateway holds no owner of the stream at that epoch"})
            expect = h.headers.get("Precog-Expect-Seq")
            if fault == "late":
                # (on its way still when the connection is cut: it lands after the next owner's
                # read is answered, at the end it expected, if that is still the end)
                self.late = (events, body, expect)
                return h.connection.shutdown(socket.SHUT_RDWR)
            if expect is not None and int(expect) != len(events):
                return h.say(409, {"code": "seq_mismatch", "error": "another next sequence number", "next_seq": len(events)})
            events.append(body)
            if fault == "503-stored":
                return h.say(503, {"code": "unavailable", "error": "no answer in time"})
            if fault == "reset-stored":
                return h.connection.shutdown(socket.SHUT_RDWR)
            return h.say(200, {"epoch": epoch, "seq": len(events) - 1, "next_seq": len(events)})
        if h.command == "POST" and what == "/events":
            fault = self.faults.pop(0) if self.faults else None
            if fault == "429":
                return h.say(429, {"code": "rate_limited", "error": "over the append rate: try again"})
            if fault == "507":
                return h.say(507, {"code": "quota", "error": "the tenant stores 9 of 5 bytes: delete streams"})
            if fault == "413":
                return h.say(413, {"code": "too_large", "error": "an event over 64 MiB"})
            at = None
            if h.headers.get("Content-Type") == "application/x-precog-extents":
                # an encoded event under its key, one sequence
                key = h.headers["Idempotency-Key"]
                writer, epoch, seq = key.split(":")
                at = {"writer": writer, "epoch": int(epoch), "seq": int(seq), "next_seq": int(seq) + 1}
                had = self.keys.get(key)
                if had is not None and had != body.hex():
                    return h.say(409, {"code": "conflict", "error": "the key names other bytes"})
                if had is not None:
                    body = None
                self.keys[key] = body.hex() if body is not None else had
            with self.changed:
                events = self.streams.setdefault(name, [])
                if body is not None:
                    events.append(body)
                self.changed.notify_all()
            if fault == "reset-stored":
                return h.connection.shutdown(socket.SHUT_RDWR)
            if fault == "503-stored":
                return h.say(503, {"code": "unavailable", "error": "no answer in time"})
            return h.say(200, at or {"writer": "http-fake", "epoch": EPOCH, "seq": len(events) - 1})
        if h.command == "GET" and what == "/events" and "Precog-Owner-Epoch" in h.headers:
            # an owner's read: its claim's log from `from`, refused as its append is
            epoch, o = int(h.headers["Precog-Owner-Epoch"]), self.owners.get(name, {"floor": 0, "epoch": 0})
            events = self.streams.get(name, [])
            if o["floor"] > epoch:
                return h.say(404, {"code": "deleted", "error": "the stream is deleted", "deleted_below": o["floor"]})
            if o["epoch"] > epoch:
                return h.say(409, {"code": "fenced", "error": "fenced", "epoch": o["epoch"]})
            if o["epoch"] != epoch or not o.get("held"):
                return h.say(409, {"code": "reclaim", "error": "this gateway holds no owner of the stream at that epoch"})
            # (the late append this read lands: one set before the read began, taken now; looked
            # for after the answer, it took one an append sent after the answer set, and landed
            # it before the next read: CI's "['0', '1'] != ['1', '1']")
            late, self.late = getattr(self, "late", None), None
            at = int(q.get("from", 0))
            got = []
            for i, b in enumerate(events[at : at + self.page_size]):
                e = _event(b, at + i)
                got.append({"seq": e["seq"], **({"text": e["text"]} if "text" in e else {"base64": e["base64"]})})
            h.say(200, {"events": got, "next_seq": len(events)})
            if late:
                (log, b, expect) = late
                if expect is None or int(expect) == len(log):
                    log.append(b)
            return
        if h.command == "GET" and what == "/events":
            if self.cut_reads:
                self.cut_reads -= 1
                return h.say(200, b'{"events":')
            return h.say(200, self.page(name, at))
        if h.command == "GET" and what == "/tail":
            h.close_connection = True
            h.send_response(200)
            h.send_header("Content-Type", "text/event-stream")
            h.end_headers()
            crlf = self.crlf
            h.wfile.write(b": nothing new\r\n\r\n" if crlf else b": nothing new\n\n")
            mute = self.mute  # (a connection that died without saying so)
            try:
                while True:
                    with self.changed:
                        while drops == self.drops and (mute or at >= len(self.streams.get(name, []))):
                            self.changed.wait()
                        if drops != self.drops:
                            return  # (the handler's return closes the connection)
                        p = self.page(name, at)
                        cut, self.drop_mid = self.drop_mid, False
                    at += len(p["events"])
                    data = '{"events":' if self.garble else json.dumps(p)
                    message = f"id: {p['cursor']}\ndata: {data}\n\n".encode()
                    if crlf:
                        head, _, rest = data.partition(":")
                        message = f"id:{p['cursor']}\r\ndata:{head}:\r\ndata:{rest}\r\n\r\n".encode()
                    if cut:
                        return h.wfile.write(message[: len(message) // 2])
                    h.wfile.write(message)
            except OSError:
                return
        h.say(404, {"code": "not_found", "error": "no such request"})
