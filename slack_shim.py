#!/usr/bin/env python3
"""Slack Web API shim for one explicitly configured top-level DM."""

import argparse
import hashlib
import http.client
import json
import os
import queue
import re
import sqlite3
import stat
import sys
import threading
import time
from contextlib import closing, contextmanager
from dataclasses import dataclass
from urllib.parse import urlencode

import fcntl

MAX_FRAME = 256 * 1024
MAX_CONFIG = 1024 * 1024
HISTORY_LIMIT = 15
MAX_PAGES = 10
DEFAULT_POLL_SECONDS = 10
REQUEST_BUDGET = 8.0  # ShimPool waits 10s for ordinary requests.
CAPABILITIES = {
    "typing": False,
    "replay": True,
    "send_lookup": True,
    "send_idempotency": False,
    "self_events": True,
    "requires_confirmation": True,
}
AUTH_ERRORS = {"invalid_auth", "not_authed", "token_revoked", "account_inactive", "missing_scope"}
BINDING_ERRORS = {"channel_not_found", "not_in_channel", "is_archived"}
WRITE_REJECTIONS = AUTH_ERRORS | BINDING_ERRORS | {"no_text", "msg_too_long", "restricted_action"}


class ProtocolError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def wire(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def string(params, key):
    value = params.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ProtocolError("INVALID_ARGUMENT", "缺少非空字段 " + key)
    return value


def error(code):
    return ProtocolError(code, code)


def slack_ts(value):
    if isinstance(value, str) and re.fullmatch(r"[1-9][0-9]{0,15}\.[0-9]{6}", value):
        seconds, fraction = value.split(".")
        return int(seconds) * 1_000_000 + int(fraction)
    raise error("GAP")


@dataclass(frozen=True)
class Binding:
    team: str
    account: str
    peer: str
    dm: str
    account_label: str = ""
    peer_label: str = ""

    @property
    def ref(self):
        identity = wire([self.team, self.account, self.peer, self.dm])
        return "slack-dm:" + hashlib.sha256(identity.encode()).hexdigest()

    def display(self):
        return {
            "binding_ref": self.ref,
            "account_label": self.account_label or self.account,
            "peer_label": self.peer_label or self.peer,
        }


class SlackAPI:
    def __init__(self, token):
        self.token = token
        self.backoff = {}

    def call(self, method, params, deadline):
        write = method == "chat.postMessage"
        now = time.monotonic()
        if now < self.backoff.get(method, 0):
            raise error("RATE_LIMITED")
        if now >= deadline:
            raise error("SLACK_UNAVAILABLE")
        headers = {"Authorization": "Bearer " + self.token}
        path = "/api/" + method
        body = None
        if write:
            headers["Content-Type"] = "application/json; charset=utf-8"
            body = wire(params).encode("utf-8")
        elif params:
            path += "?" + urlencode(params)
        # One HTTPS request to the official host. No redirects, connection reuse or retries.
        with closing(
            http.client.HTTPSConnection("slack.com", timeout=min(2.5, deadline - now))
        ) as conn:
            try:
                conn.request("POST" if write else "GET", path, body=body, headers=headers)
                response = conn.getresponse()
                if response.status == 429:
                    retry = response.getheader("Retry-After", "60")
                    delay = int(retry) if re.fullmatch(r"[0-9]{1,9}", retry) else 60
                    self.backoff[method] = time.monotonic() + max(1, delay)
                    # A write without a validated Slack JSON response has an unknown outcome.
                    raise error("WRITE_UNKNOWN" if write else "RATE_LIMITED")
                if response.status != 200:
                    raise error("SLACK_UNAVAILABLE")
                raw = response.read(2 * 1024 * 1024 + 1)
                if len(raw) > 2 * 1024 * 1024:
                    raise error("SLACK_UNAVAILABLE")
                result = json.loads(raw)
            except (OSError, http.client.HTTPException, ValueError, RecursionError):
                raise error("SLACK_UNAVAILABLE") from None
        if not isinstance(result, dict) or type(result.get("ok")) is not bool:
            raise error("SLACK_UNAVAILABLE")
        return result


def read_result(result):
    if result["ok"]:
        return result
    code = result.get("error")
    if isinstance(code, str):
        if code in AUTH_ERRORS:
            raise error("AUTH_REQUIRED")
        if code in BINDING_ERRORS:
            raise error("UNKNOWN_BINDING")
        if code == "ratelimited":
            raise error("RATE_LIMITED")
    raise error("SLACK_UNAVAILABLE")


class Handshake:
    def __init__(self, allow_auto_replies):
        self.allow_auto_replies = allow_auto_replies
        self.negotiated = False
        self.sent_cursor = None

    def request(self, method, params):
        if method != "hello":
            raise error("UNSUPPORTED")
        versions = params.get("versions")
        if not isinstance(versions, list) or not any(type(v) is int and v == 1 for v in versions):
            raise error("INCOMPATIBLE_VERSION")
        self.authorize_hello()
        self.negotiated = True
        capabilities = dict(CAPABILITIES)
        if self.allow_auto_replies:
            capabilities["auto_reply_cursor"] = True
        return {"version": 1, "capabilities": capabilities}, None

    def authorize_hello(self):
        pass

    def outgoing(self):
        return ()


class SlackShim(Handshake):
    def __init__(self, db, binding, api, *, allow_auto_replies=False, mode=None):
        super().__init__(allow_auto_replies)
        self.db = db
        self.db.row_factory = sqlite3.Row
        self.binding = binding
        self.api = api
        self.mode = mode
        self.verified = False
        self.acked = 0
        self.db.executescript("""
            PRAGMA synchronous = FULL;
            CREATE TABLE IF NOT EXISTS source (
                singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                binding_ref TEXT NOT NULL, slack_ts TEXT);
            CREATE TABLE IF NOT EXISTS events (
                cursor INTEGER PRIMARY KEY, event_id TEXT UNIQUE NOT NULL,
                name TEXT NOT NULL, data TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS deliveries (
                send_key TEXT PRIMARY KEY, binding_ref TEXT NOT NULL, text TEXT NOT NULL,
                state TEXT NOT NULL, remote_id TEXT UNIQUE, reason_code TEXT);
        """)
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO source VALUES (1, ?, NULL)", (binding.ref,))
            if self.db.execute("SELECT binding_ref FROM source").fetchone()[0] != binding.ref:
                raise error("UNKNOWN_BINDING")

    def verify_binding(self, deadline):
        self.verified = False
        account = read_result(self.api.call("auth.test", {}, deadline))
        if (account.get("team_id"), account.get("user_id")) != (
            self.binding.team,
            self.binding.account,
        ):
            raise error("UNKNOWN_BINDING")
        if account.get("bot_id") or account.get("is_enterprise_install") is True:
            raise error("UNKNOWN_BINDING")
        dm = read_result(
            self.api.call("conversations.info", {"channel": self.binding.dm}, deadline)
        )
        channel = dm.get("channel")
        if (
            not isinstance(channel, dict)
            or channel.get("is_im") is not True
            or channel.get("id") != self.binding.dm
            or channel.get("user") != self.binding.peer
            or channel.get("is_archived")
            or channel.get("is_user_deleted")
        ):
            raise error("UNKNOWN_BINDING")
        self.verified = True

    def history(self, deadline, **bounds):
        result = read_result(
            self.api.call(
                "conversations.history",
                {
                    "channel": self.binding.dm,
                    **bounds,
                },
                deadline,
            )
        )
        messages, more = result.get("messages"), result.get("has_more")
        metadata = result.get("response_metadata", {})
        if (
            not isinstance(messages, list)
            or type(more) is not bool
            or not isinstance(metadata, dict)
            or not isinstance(metadata.get("next_cursor", ""), str)
            or not all(isinstance(message, dict) for message in messages)
        ):
            raise error("GAP")
        return messages, more or bool(metadata.get("next_cursor"))

    def catch_up(self, deadline):
        if not self.verified:
            self.verify_binding(deadline)
        anchor = self.db.execute("SELECT slack_ts FROM source").fetchone()[0]
        if anchor is None:
            messages, more = self.history(deadline, limit=1)
            if len(messages) > 1 or (not messages and more):
                raise error("GAP")
            newest = messages[0].get("ts") if messages else ""
            if messages:
                slack_ts(newest)
            with self.db:
                self.db.execute("UPDATE source SET slack_ts=?", (newest,))
            return

        # Slack returns newest first. The next page excludes the previous oldest ts.
        # Require the old anchor to appear before committing any new event or watermark.
        pending = []
        latest = None
        lower = slack_ts(anchor) if anchor else 0
        for _ in range(MAX_PAGES):
            bounds = {} if latest is None else {"latest": latest, "inclusive": "false"}
            messages, more = self.history(deadline, limit=HISTORY_LIMIT, **bounds)
            if not messages and more:
                raise error("GAP")
            for message in messages:
                ts = message.get("ts")
                order = slack_ts(ts)
                if latest is not None and order >= slack_ts(latest):
                    raise error("GAP")
                if ts == anchor:
                    self.record_history(pending)
                    return
                if order <= lower:
                    raise error("GAP")
                pending.append(message)
                latest = ts
            if not more:
                if anchor:
                    raise error("GAP")
                self.record_history(pending)
                return
        raise error("GAP")

    def record_history(self, pending):
        if not pending:
            return
        with self.db:
            for message in reversed(pending):
                ts = message["ts"]
                user, text = message.get("user"), message.get("text")
                if (
                    message.get("type") != "message"
                    or message.get("subtype") is not None
                    or not isinstance(text, str)
                    or user not in (self.binding.account, self.binding.peer)
                ):
                    raise error("GAP")
                data = {"author": "peer", "text": text, "source_order": ts}
                if user == self.binding.account:
                    receipt = self.db.execute(
                        "SELECT send_key FROM deliveries WHERE remote_id=? AND state='accepted'",
                        (ts,),
                    ).fetchone()
                    data["author"] = "self_unknown"
                    if receipt:
                        data.update(author="self_echo", send_key=receipt[0], remote_id=ts)
                self.append("slack:" + ts, "message", data)
            self.db.execute("UPDATE source SET slack_ts=?", (pending[0]["ts"],))

    def append(self, event_id, name, data):
        # Check the eventual wire frame before committing the cursor, including metadata.
        frame = self.event(name, data, cursor=self.head() + 1, event_id=event_id)
        try:
            if len(wire(frame).encode("utf-8")) + 1 > MAX_FRAME:
                raise error("GAP")
        except UnicodeError:
            raise error("GAP") from None
        self.db.execute(
            "INSERT INTO events(event_id,name,data) VALUES (?,?,?)", (event_id, name, wire(data))
        )

    def head(self):
        return self.db.execute("SELECT COALESCE(MAX(cursor), 0) FROM events").fetchone()[0]

    def event(self, name, data, **ids):
        return {"type": "event", "name": name, "binding_ref": self.binding.ref, "data": data, **ids}

    def outgoing(self):
        if self.sent_cursor is None:
            return
        rows = self.db.execute(
            "SELECT * FROM events WHERE cursor>? ORDER BY cursor", (self.sent_cursor,)
        )
        for row in rows:
            yield self.event(
                row["name"], json.loads(row["data"]), cursor=row["cursor"], event_id=row["event_id"]
            )
            self.sent_cursor = row["cursor"]

    def delivery(self, key):
        return self.db.execute("SELECT * FROM deliveries WHERE send_key=?", (key,)).fetchone()

    @staticmethod
    def receipt(row):
        if row is None:
            return {"state": "unknown"}
        return {
            key: row[key] for key in ("state", "remote_id", "reason_code") if row[key] is not None
        }

    def send(self, params, deadline):
        key, text = string(params, "send_key"), string(params, "text")
        if len(key) > 256 or len(text) > 40_000:
            raise error("INVALID_ARGUMENT")
        key.encode("utf-8")
        text.encode("utf-8")
        auto = "auto_reply_cursor" in params
        if auto and not self.allow_auto_replies:
            raise error("AUTO_NOT_ENABLED")
        if auto and "approved_cursor" in params:
            raise error("INVALID_ARGUMENT")
        previous = self.delivery(key)
        if previous is not None:
            if (previous["binding_ref"], previous["text"]) != (self.binding.ref, text):
                raise error("KEY_CONFLICT")
            return self.receipt(previous)
        cursor = params.get("auto_reply_cursor" if auto else "approved_cursor")
        if type(cursor) is not int or cursor < 0:
            raise error("INVALID_ARGUMENT")
        failure = None
        try:
            self.verify_binding(deadline)
            self.catch_up(deadline)
            if self.sent_cursor is None or cursor != self.head() or cursor != self.acked:
                failure = "STALE_CURSOR" if auto else "STALE_APPROVAL"
            elif time.monotonic() >= deadline:
                failure = "SLACK_UNAVAILABLE"
        except ProtocolError as exc:
            failure = exc.code
        # The reservation commits before calling Slack. A crash leaves it unknown.
        with self.db:
            self.db.execute(
                "INSERT INTO deliveries VALUES (?, ?, ?, ?, NULL, ?)",
                (
                    key,
                    self.binding.ref,
                    text,
                    "failed_before_accept" if failure else "unknown",
                    failure,
                ),
            )
        if failure:
            return self.receipt(self.delivery(key))
        try:
            result = self.api.call(
                "chat.postMessage",
                {
                    "channel": self.binding.dm,
                    "text": text,
                    "mrkdwn": False,
                    "parse": "none",
                    "unfurl_links": False,
                    "unfurl_media": False,
                },
                deadline,
            )
            if result["ok"]:
                remote_id = result.get("ts")
                slack_ts(remote_id)
                if result.get("channel") == self.binding.dm:
                    with self.db:
                        self.db.execute(
                            "UPDATE deliveries SET state='accepted', remote_id=? WHERE send_key=?",
                            (remote_id, key),
                        )
                        self.append(
                            "receipt:" + remote_id,
                            "send.receipt",
                            {
                                "send_key": key,
                                "state": "accepted",
                                "remote_id": remote_id,
                            },
                        )
            elif isinstance(result.get("error"), str) and result["error"] in WRITE_REJECTIONS:
                with self.db:
                    self.db.execute(
                        "UPDATE deliveries SET state='failed_before_accept', reason_code=? WHERE send_key=?",
                        ("SLACK_REJECTED", key),
                    )
        except (ProtocolError, sqlite3.IntegrityError):
            pass  # The durable reservation remains unknown. Never attempt another write.
        return self.receipt(self.delivery(key))

    def authorize_hello(self):
        if self.mode and self.allow_auto_replies:
            # The host reads capabilities before it asks for the binding.
            self.negotiated = False
            self.verify_binding(time.monotonic() + REQUEST_BUDGET)

    def request(self, method, params):
        if method == "hello":
            return super().request(method, params)
        if self.mode == "check" and method not in ("bindings.list", "sync.head"):
            raise error("UNSUPPORTED")
        deadline = time.monotonic() + REQUEST_BUDGET
        if not self.negotiated:
            raise error("NOT_READY")
        if method == "bindings.list":
            self.verify_binding(deadline)
            return {"bindings": [self.binding.display()]}, None
        if method not in ("sync.head", "sync.open", "sync.ack", "send.lookup", "send.submit"):
            raise error("UNSUPPORTED")
        if params.get("binding_ref") != self.binding.ref:
            raise error("UNKNOWN_BINDING")
        if method == "send.lookup":
            return self.receipt(self.delivery(string(params, "send_key"))), None
        if method == "send.submit":
            return self.send(params, deadline), None
        if method == "sync.ack":
            cursor = params.get("cursor")
            if (
                self.sent_cursor is None
                or type(cursor) is not int
                or not 0 <= cursor <= self.sent_cursor
            ):
                raise error("INVALID_CURSOR")
            self.acked = max(self.acked, cursor)
            return {"acked": self.acked}, None
        if method == "sync.head":
            self.catch_up(deadline)
            return {"cursor": self.head()}, None
        after = params.get("after")
        if type(after) is not int or not 0 <= after <= self.head():
            raise error("GAP")
        self.catch_up(deadline)
        head = self.head()
        self.sent_cursor = self.acked = after
        return {"head": head}, self.event("sync.ready", {"through": head})


def write_frame(frame):
    sys.stdout.buffer.write(wire(frame).encode("utf-8") + b"\n")
    sys.stdout.buffer.flush()


def read_frames(inbox):
    # A blocking read on the raw descriptor holds no buffered stream lock at process exit.
    pending = bytearray()
    while chunk := os.read(sys.stdin.fileno(), 8192):
        *lines, tail = chunk.split(b"\n")
        for part in lines:
            pending.extend(part + b"\n")
            inbox.put(bytes(pending))
            if len(pending) > MAX_FRAME:
                return
            pending.clear()
        pending.extend(tail)
        if len(pending) >= MAX_FRAME:
            inbox.put(b" " * (MAX_FRAME + 1))
            return
    inbox.put(b"")


def respond(shim, line):
    rid = None
    ready = None
    try:
        if len(line) > MAX_FRAME:
            raise error("FRAME_TOO_LARGE")
        request = json.loads(line)
        if not isinstance(request, dict) or request.get("type") != "request":
            raise error("INVALID_FRAME")
        request_id = string(request, "id")
        request_id.encode("utf-8")
        rid = request_id
        method = string(request, "method")
        params = request.get("params", {})
        if not isinstance(params, dict):
            raise error("INVALID_ARGUMENT")
        result, ready = shim.request(method, params)
        response = {"type": "response", "id": rid, "ok": True, "result": result}
    except (ProtocolError, ValueError, RecursionError) as exc:
        code = exc.code if isinstance(exc, ProtocolError) else "INVALID_FRAME"
        response = {
            "type": "response",
            "id": rid,
            "ok": False,
            "error": {"code": code, "message": code},
        }
    write_frame(response)
    for event in shim.outgoing():
        write_frame(event)
    if ready:
        write_frame(ready)


def serve(shim, poll_seconds):
    inbox = queue.Queue(maxsize=16)
    threading.Thread(target=read_frames, args=(inbox,), daemon=True).start()
    poll_at = time.monotonic() + poll_seconds
    while True:
        try:
            line = inbox.get(
                timeout=max(0, poll_at - time.monotonic()) if shim.sent_cursor is not None else None
            )
        except queue.Empty:
            try:
                shim.catch_up(time.monotonic() + REQUEST_BUDGET)
            except ProtocolError as exc:
                if exc.code in ("GAP", "AUTH_REQUIRED", "UNKNOWN_BINDING"):
                    raise  # Reconnect via sync.open; there is no v1 asynchronous error event.
            poll_at = time.monotonic() + poll_seconds
            for event in shim.outgoing():
                write_frame(event)
        else:
            if not line:
                return
            first_open = shim.sent_cursor is None
            respond(shim, line)
            if len(line) > MAX_FRAME:
                return
            if first_open:
                poll_at = time.monotonic() + poll_seconds


@contextmanager
def private_file(path, flags):
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        details = os.fstat(fd)
        if (
            not stat.S_ISREG(details.st_mode)
            or details.st_uid != os.getuid()
            or details.st_mode & 0o077
        ):
            raise error("UNSAFE_FILE_PERMISSIONS")
        yield fd
    finally:
        os.close(fd)


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    managed = parser.add_argument_group("Ginno managed connector")
    modes = managed.add_mutually_exclusive_group()
    modes.add_argument("--ginno-probe", dest="mode", action="store_const", const="probe")
    modes.add_argument("--ginno-check", dest="mode", action="store_const", const="check")
    modes.add_argument("--ginno-run", dest="mode", action="store_const", const="run")
    managed.add_argument("--config")
    managed.add_argument("--secrets")
    managed.add_argument("--data-dir")

    standalone = parser.add_argument_group("Standalone Slack shim")
    standalone.add_argument("--team")
    standalone.add_argument("--account")
    standalone.add_argument("--peer")
    standalone.add_argument("--dm")
    standalone.add_argument("--account-label")
    standalone.add_argument("--peer-label")
    standalone.add_argument("--token-file")
    standalone.add_argument("--db")
    standalone.add_argument(
        "--allow-auto-replies", action="store_true",
        help="Allow this DM to use mandate-authorized replies after the approved opening",
    )
    standalone.add_argument(
        "--poll-seconds", type=int, choices=range(1, 301), metavar="1–300"
    )
    args = parser.parse_args(argv)
    paths = (args.config, args.secrets, args.data_dir)
    required = (args.team, args.account, args.peer, args.dm, args.token_file, args.db)
    manual = (*required, args.account_label, args.peer_label, args.poll_seconds)
    if args.mode:
        if any(value is not None for value in manual) or args.allow_auto_replies:
            parser.error("Ginno modes and standalone options cannot be combined")
        if args.mode == "probe" and any(path is not None for path in paths):
            parser.error("--ginno-probe takes no configuration paths")
        if args.mode != "probe" and not all(path and os.path.isabs(path) for path in paths):
            parser.error("--ginno-check and --ginno-run require absolute --config, --secrets and --data-dir")
    elif any(path is not None for path in paths) or not all(required):
        parser.error("standalone mode requires --team, --account, --peer, --dm, --token-file and --db")
    return args


def checked_binding(team, account, peer, dm, account_label="", peer_label=""):
    if (
        not re.fullmatch(r"T[A-Z0-9]+", team)
        or not re.fullmatch(r"D[A-Z0-9]+", dm)
        or not all(re.fullmatch(r"[UW][A-Z0-9]+", user) for user in (account, peer))
        or account == peer
    ):
        raise error("INVALID_SLACK_BINDING")
    for label in (account_label, peer_label):
        if label and (not label.strip() or len(label) > 200):
            raise error("INVALID_SLACK_LABEL")
        label.encode("utf-8")
    return Binding(team, account, peer, dm, account_label, peer_label)


def checked_token(token):
    if not isinstance(token, str) or not re.fullmatch(r"xoxp-[A-Za-z0-9-]{1,4090}", token):
        raise error("INVALID_USER_TOKEN_FILE")
    return token


def read_private_json(path):
    with private_file(path, os.O_RDONLY) as fd, os.fdopen(fd, "rb", closefd=False) as stream:
        raw = stream.read(MAX_CONFIG + 1)
    if len(raw) > MAX_CONFIG:
        raise error("INVALID_GINNO_CONFIG")
    try:
        value = json.loads(raw)
    except (ValueError, RecursionError):
        raise error("INVALID_GINNO_CONFIG") from None
    if not isinstance(value, dict):
        raise error("INVALID_GINNO_CONFIG")
    return value


def managed_config(args):
    config = read_private_json(args.config)
    values = config.get("values")
    mode = config.get("mode")
    required = {"team", "account", "peer", "dm"}
    optional = {"account_label", "peer_label"}
    if (
        set(config) != {"mode", "values"}
        or mode not in ("review", "auto")
        or not isinstance(values, dict)
        or not required <= values.keys() <= (required | optional)
        or not all(isinstance(value, str) and len(value) <= 4096 for value in values.values())
    ):
        raise error("INVALID_GINNO_CONFIG")
    binding = checked_binding(**values)
    secrets = read_private_json(args.secrets)
    if set(secrets) != {"token"}:
        raise error("INVALID_GINNO_CONFIG")
    return binding, checked_token(secrets["token"]), mode == "auto"


def run_persistent(path, binding, token, allow_auto_replies, poll_seconds, *, mode=None):
    # BSD flock on the database itself conflicts with SQLite's locks on macOS.
    with private_file(path + ".lock", os.O_RDWR | os.O_CREAT) as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with private_file(path, os.O_RDWR | os.O_CREAT), closing(sqlite3.connect(path)) as db:
            shim = SlackShim(
                db, binding, SlackAPI(token), allow_auto_replies=allow_auto_replies, mode=mode,
            )
            serve(shim, poll_seconds)


def main(argv=None):
    args = parse_args(argv)
    try:
        if args.mode == "probe":
            serve(Handshake(allow_auto_replies=True), DEFAULT_POLL_SECONDS)
        elif args.mode:
            binding, token, allow_auto_replies = managed_config(args)
            if args.mode == "check":
                with closing(sqlite3.connect(":memory:")) as db:
                    shim = SlackShim(
                        db, binding, SlackAPI(token), allow_auto_replies=allow_auto_replies, mode="check",
                    )
                    serve(shim, DEFAULT_POLL_SECONDS)
            else:
                path = os.path.join(args.data_dir, "slack-dm.sqlite3")
                run_persistent(path, binding, token, allow_auto_replies, DEFAULT_POLL_SECONDS, mode="run")
        else:
            binding = checked_binding(
                args.team, args.account, args.peer, args.dm, args.account_label or "", args.peer_label or "",
            )
            with private_file(args.token_file, os.O_RDONLY) as fd:
                token = checked_token(os.read(fd, 4097).decode("ascii").strip())
            run_persistent(
                args.db, binding, token, args.allow_auto_replies, args.poll_seconds or DEFAULT_POLL_SECONDS,
            )
    except (OSError, sqlite3.Error, UnicodeError, ProtocolError) as exc:
        code = exc.code if isinstance(exc, ProtocolError) else "LOCAL_IO_ERROR"
        print(code, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
