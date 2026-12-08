"""Offline tests for the configured Slack DM shim. No Slack credentials are needed."""

import asyncio
import json
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from slack_shim import Binding, ProtocolError, SlackAPI, SlackShim, error, main, serve

BINDING = Binding("TTEST", "UOWNER", "UPEER", "DTEST")


def ts(n):
    return f"1800000000.{n:06}"


def message(n, text, user=BINDING.peer):
    return {"type": "message", "ts": ts(n), "user": user, "text": text}


class FakeSlack:
    def __init__(self):
        self.messages = [message(1, "委托前的消息")]
        self.writes = []
        self.history_args = []
        self.user = BINDING.account
        self.peer = BINDING.peer
        self.team = BINDING.team
        self.is_im = True
        self.page_size = 15
        self.write_result = None
        self.next_write_ts = 99
        self.history_error = None

    def call(self, method, params, _deadline):
        if method == "auth.test":
            return {"ok": True, "team_id": self.team, "user_id": self.user}
        assert params["channel"] == BINDING.dm
        if method == "conversations.info":
            return {
                "ok": True,
                "channel": {"id": BINDING.dm, "is_im": self.is_im, "user": self.peer},
            }
        if method == "conversations.history":
            self.history_args.append(params)
            if self.history_error:
                raise error(self.history_error)
            visible = sorted(self.messages, key=lambda msg: msg["ts"], reverse=True)
            if "latest" in params:
                assert params["inclusive"] == "false"
                visible = [msg for msg in visible if msg["ts"] < params["latest"]]
            limit = min(params["limit"], self.page_size)
            return {"ok": True, "messages": visible[:limit], "has_more": len(visible) > limit}
        assert method == "chat.postMessage"
        self.writes.append(params)
        if isinstance(self.write_result, BaseException):
            # Slack may have accepted the message before the transport failed.
            self.messages.append(message(99, params["text"], BINDING.account))
            raise self.write_result
        if self.write_result:
            return self.write_result
        remote_ts = self.next_write_ts
        self.next_write_ts += 1
        self.messages.append(message(remote_ts, params["text"], BINDING.account))
        return {"ok": True, "channel": BINDING.dm, "ts": ts(remote_ts)}


class ShimTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.api = FakeSlack()
        self.path = Path(temp.name) / "shim.sqlite3"
        self.reconnect()

    def reconnect(self):
        if hasattr(self, "db"):
            self.db.close()
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.shim = SlackShim(self.db, BINDING, self.api)
        caps = self.shim.request("hello", {"versions": [1]})[0]["capabilities"]
        self.assertTrue(caps["requires_confirmation"])
        self.assertFalse(caps["send_idempotency"])

    def call(self, method, **params):
        return self.shim.request(method, {"binding_ref": BINDING.ref, **params})[0]

    def open(self, after=0):
        result, ready = self.shim.request("sync.open", {"binding_ref": BINDING.ref, "after": after})
        events = list(self.shim.outgoing())
        self.assertEqual(ready["name"], "sync.ready")
        self.assertEqual(ready["data"]["through"], result["head"])
        self.assertEqual(
            [event["cursor"] for event in events], list(range(after + 1, result["head"] + 1))
        )
        return events

    def send(self, cursor=0, key="s1", text="  打招呼\n第二行  ", **params):
        return self.call("send.submit", approved_cursor=cursor, send_key=key, text=text, **params)

    def test_incoming_pagination_reconnect_and_contiguous_ack(self):
        self.assertEqual(self.call("bindings.list")["bindings"], [BINDING.display()])
        self.assertEqual(self.call("sync.head"), {"cursor": 0})
        self.api.page_size = 2
        self.api.messages.extend(
            [message(2, "  来信\n第二行  "), message(3, "相同"), message(4, "相同")]
        )
        first = self.open()
        self.assertEqual([i["data"]["text"] for i in first], ["  来信\n第二行  ", "相同", "相同"])
        self.assertEqual([i["data"]["author"] for i in first], ["peer"] * 3)
        self.assertEqual(self.api.history_args[-1]["latest"], ts(3))
        self.assertEqual(self.call("sync.ack", cursor=1), {"acked": 1})
        self.reconnect()
        self.api.messages.append(message(5, "离线来信"))
        resumed = self.open(after=1)
        self.assertEqual(resumed[:2], first[1:])
        self.assertEqual(resumed[-1]["event_id"], "slack:" + ts(5))
        self.assertEqual(self.call("sync.ack", cursor=4), {"acked": 4})
        self.assertEqual(self.call("sync.ack", cursor=1), {"acked": 4})
        self.assertEqual(self.call("sync.head"), {"cursor": 4})
        self.assertEqual(list(self.shim.outgoing()), [])

    def test_cursor_ahead_of_durable_history_cannot_be_recreated_from_slack(self):
        self.assertEqual(self.call("sync.head"), {"cursor": 0})
        self.api.messages.append(message(2, "此条尚未分配本地游标"))
        with self.assertRaisesRegex(ProtocolError, "^GAP$"):
            self.open(after=1)
        self.assertEqual(len(self.api.history_args), 1)
        self.assertEqual(self.open()[0]["data"]["text"], "此条尚未分配本地游标")

    def test_old_approval_rejected_after_fresh_read(self):
        self.open()
        self.api.messages.append(message(2, "上条请忽略"))
        stale = {"state": "failed_before_accept", "reason_code": "STALE_APPROVAL"}
        self.assertEqual(self.send(), stale)
        self.assertEqual(list(self.shim.outgoing())[0]["data"]["text"], "上条请忽略")
        self.assertEqual(self.send(cursor=1, key="unacked"), stale)
        self.call("sync.ack", cursor=1)
        self.assertEqual(self.send(cursor=1), stale)
        self.assertEqual(self.api.writes, [])

    def test_auto_reply_requires_opt_in_explicit_cursor_current_head_and_ack(self):
        self.assertFalse(self.call("hello", versions=[1])["capabilities"].get("auto_reply_cursor"))
        self.open()
        with self.assertRaisesRegex(ProtocolError, "^AUTO_NOT_ENABLED$"):
            self.call("send.submit", auto_reply_cursor=0, send_key="blocked", text="自动回复")
        self.shim = SlackShim(self.db, BINDING, self.api, allow_auto_replies=True)
        caps = self.call("hello", versions=[1])["capabilities"]
        self.assertTrue(caps["requires_confirmation"] and caps["auto_reply_cursor"])
        self.open()
        for params in ({}, {"auto_reply_cursor": True}, {"approved_cursor": 0, "auto_reply_cursor": 0}):
            with self.assertRaisesRegex(ProtocolError, "^INVALID_ARGUMENT$"):
                self.call("send.submit", send_key="invalid", text="自动回复", **params)
        with self.assertRaisesRegex(ProtocolError, "^UNKNOWN_BINDING$"):
            self.call("send.submit", binding_ref="wrong", auto_reply_cursor=0, send_key="wrong", text="自动回复")

        self.api.messages.append(message(2, "请改用最新信息"))
        stale = {"state": "failed_before_accept", "reason_code": "STALE_CURSOR"}
        for key, cursor in (("old", 0), ("unacked", 1)):
            self.assertEqual(self.call("send.submit", send_key=key, text="旧稿", auto_reply_cursor=cursor), stale)
            list(self.shim.outgoing())
        self.assertEqual(self.api.writes, [])
        self.call("sync.ack", cursor=1)
        params = {"send_key": "new", "text": "已按最新信息回复", "auto_reply_cursor": 1}
        accepted = self.call("send.submit", **params)
        self.assertEqual(accepted["state"], "accepted")
        self.assertEqual(self.call("send.submit", **params), accepted)
        self.assertEqual([write["text"] for write in self.api.writes], [params["text"]])

    def test_wrong_binding_team_account_or_peer_rejected(self):
        self.open()
        with self.assertRaisesRegex(ProtocolError, "^UNKNOWN_BINDING$"):
            self.send(binding_ref="wrong")
        for name, wrong, expected in (
            ("team", "TOTHER", BINDING.team),
            ("user", "UOTHER", BINDING.account),
            ("peer", "UOTHER", BINDING.peer),
            ("is_im", False, True),
        ):
            with self.subTest(name=name):
                setattr(self.api, name, wrong)
                self.assertEqual(
                    self.send(key=name),
                    {"state": "failed_before_accept", "reason_code": "UNKNOWN_BINDING"},
                )
                setattr(self.api, name, expected)
        self.assertEqual(self.api.writes, [])
        other = Binding(BINDING.team, BINDING.account, "UOTHER", BINDING.dm)
        with self.assertRaisesRegex(ProtocolError, "^UNKNOWN_BINDING$"):
            SlackShim(self.db, other, self.api)

    def test_exact_confirmed_send_write_once_durable_receipt_and_echo(self):
        self.open()
        for approval in (None, True, -1, "0"):
            with self.assertRaisesRegex(ProtocolError, "^INVALID_ARGUMENT$"):
                self.send(cursor=approval)
        self.assertEqual(self.api.writes, [])
        accepted = {"state": "accepted", "remote_id": ts(99)}
        self.assertEqual(self.send(), accepted)
        self.assertEqual(self.send(), accepted)
        with self.assertRaisesRegex(ProtocolError, "^KEY_CONFLICT$"):
            self.send(text="打招呼\n第二行")
        self.assertEqual(
            self.api.writes,
            [
                {
                    "channel": BINDING.dm,
                    "text": "  打招呼\n第二行  ",
                    "mrkdwn": False,
                    "parse": "none",
                    "unfurl_links": False,
                    "unfurl_media": False,
                }
            ],
        )
        self.reconnect()
        self.assertEqual(self.call("send.lookup", send_key="s1"), accepted)
        self.api.messages.append(message(100, self.api.writes[0]["text"], BINDING.account))
        receipt, echo, manual = self.open()
        self.assertEqual(receipt["name"], "send.receipt")
        self.assertEqual(receipt["data"], {**accepted, "send_key": "s1"})
        self.assertEqual(echo["data"]["author"], "self_echo")
        self.assertEqual(echo["data"]["send_key"], "s1")
        self.assertEqual(manual["data"]["author"], "self_unknown")
        self.assertEqual(self.send(), accepted)
        self.assertEqual(len(self.api.writes), 1)

    def test_unknown_timeout_and_crash_not_retried_on_restart(self):
        class SimulatedCrash(BaseException):
            pass

        self.open()
        self.api.write_result = error("SLACK_UNAVAILABLE")
        self.assertEqual(self.send(), {"state": "unknown"})
        self.reconnect()
        echo = self.open()[0]
        self.assertEqual(echo["data"]["author"], "self_unknown")
        self.assertEqual(self.call("send.lookup", send_key="s1"), {"state": "unknown"})
        self.assertEqual(self.send(), {"state": "unknown"})
        self.assertEqual(len(self.api.writes), 1)
        self.call("sync.ack", cursor=1)
        self.api.write_result = SimulatedCrash()
        with self.assertRaises(SimulatedCrash):
            self.send(cursor=1, key="crash")
        self.reconnect()
        self.assertEqual(self.call("send.lookup", send_key="crash"), {"state": "unknown"})
        self.assertEqual(self.send(cursor=1, key="crash"), {"state": "unknown"})
        self.assertEqual(len(self.api.writes), 2)

    def test_failed_read_and_missing_history_anchor_fail_closed(self):
        self.open()
        self.api.history_error = "RATE_LIMITED"
        self.assertEqual(
            self.send(), {"state": "failed_before_accept", "reason_code": "RATE_LIMITED"}
        )
        self.api.history_error = None
        self.api.messages = [message(2, "无法补齐缺口")]
        with self.assertRaisesRegex(ProtocolError, "^GAP$"):
            self.open()
        self.assertEqual(
            self.send(key="gap"), {"state": "failed_before_accept", "reason_code": "GAP"}
        )
        self.assertEqual(self.shim.head(), 0)
        self.assertEqual(self.api.writes, [])

    def test_ambiguous_write_response_and_definite_rejection(self):
        self.open()
        self.api.write_result = {"ok": True, "channel": "DOTHER", "ts": ts(99)}
        self.assertEqual(self.send(), {"state": "unknown"})
        self.api.write_result = {"ok": False, "error": "msg_too_long"}
        self.assertEqual(
            self.send(key="reject"),
            {"state": "failed_before_accept", "reason_code": "SLACK_REJECTED"},
        )
        self.assertEqual(list(self.shim.outgoing()), [])
        self.assertEqual(len(self.api.writes), 2)


class TransportTests(unittest.TestCase):
    def test_https_write_uses_official_endpoint_and_does_not_follow_redirect(self):
        with patch("slack_shim.http.client.HTTPSConnection") as https:
            conn = https.return_value
            conn.getresponse.return_value.status = 302
            with self.assertRaisesRegex(ProtocolError, "^SLACK_UNAVAILABLE$"):
                SlackAPI("xoxp-fake").call(
                    "chat.postMessage",
                    {"channel": BINDING.dm, "text": "你好"},
                    time.monotonic() + 10,
                )
            https.assert_called_once_with("slack.com", timeout=2.5)
            conn.request.assert_called_once_with(
                "POST",
                "/api/chat.postMessage",
                body='{"channel":"DTEST","text":"你好"}'.encode(),
                headers={
                    "Authorization": "Bearer xoxp-fake",
                    "Content-Type": "application/json; charset=utf-8",
                },
            )

    def test_stdio_response_precedes_replay_then_ready(self):
        with tempfile.TemporaryDirectory() as temp:
            requests = [
                ("hello", {"versions": [1]}),
                ("sync.head", {}),
                ("sync.open", {"after": 0}),
            ]
            payload = "".join(
                json.dumps(
                    {
                        "type": "request",
                        "id": str(i),
                        "method": method,
                        "params": {"binding_ref": BINDING.ref, **params},
                    }
                )
                + "\n"
                for i, (method, params) in enumerate(requests)
            )
            proc = subprocess.run(
                [sys.executable, __file__, "--fake-stdio", str(Path(temp) / "db")],
                input=payload,
                text=True,
                capture_output=True,
                timeout=5,
                check=True,
            )
            self.assertEqual(proc.stderr, "")
            frames = [json.loads(line) for line in proc.stdout.splitlines()]
            self.assertEqual(
                [frame.get("id", frame.get("name")) for frame in frames],
                ["0", "1", "2", "message", "sync.ready"],
            )
            self.assertEqual(frames[1]["result"], {"cursor": 0})
            self.assertEqual(frames[2]["result"], {"head": 1})
            self.assertEqual(frames[3]["data"]["text"], "打开前的新来信")

    def test_stdio_polls_while_no_host_request_is_pending(self):
        async def exchange(path):
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                __file__,
                "--fake-stdio",
                str(path),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                for rid, method, params in (
                    ("hello", "hello", {"versions": [1]}),
                    ("open", "sync.open", {"after": 0}),
                ):
                    req = {
                        "type": "request",
                        "id": rid,
                        "method": method,
                        "params": {"binding_ref": BINDING.ref, **params},
                    }
                    proc.stdin.write(json.dumps(req).encode() + b"\n")
                    await proc.stdin.drain()
                    self.assertEqual(json.loads(await proc.stdout.readline())["id"], rid)
                self.assertEqual(json.loads(await proc.stdout.readline())["name"], "sync.ready")
                live = json.loads(await proc.stdout.readline())
                self.assertEqual(
                    (live["name"], live["cursor"], live["data"]["author"]), ("message", 1, "peer")
                )
                proc.stdin.close()
                self.assertEqual(await proc.wait(), 0)
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()

        with tempfile.TemporaryDirectory() as temp:
            asyncio.run(asyncio.wait_for(exchange(Path(temp) / "db"), timeout=5))

    def test_cli_can_initialize_private_sqlite_and_negotiate(self):
        with tempfile.TemporaryDirectory() as temp:
            token = Path(temp) / "token"
            token.touch(mode=0o600)
            token.write_text("xoxp-fake\n")
            db = Path(temp) / "ledger.sqlite3"
            command = [
                sys.executable, str(Path(__file__).with_name("slack_shim.py")),
                "--team", BINDING.team, "--account", BINDING.account,
                "--peer", BINDING.peer, "--dm", BINDING.dm, "--token-file", str(token), "--db", str(db),
            ]
            for opts in ([], ["--allow-auto-replies"]):
                with self.subTest(opts=opts):
                    proc = subprocess.run(
                        [*command, *opts],
                        input='{"type":"request","id":"hello","method":"hello","params":{"versions":[1]}}\n',
                        text=True, capture_output=True, timeout=5, check=True,
                    )
                    response = json.loads(proc.stdout)
                    self.assertTrue(response["ok"])
                    caps = response["result"]["capabilities"]
                    self.assertTrue(caps["requires_confirmation"])
                    self.assertEqual(caps.get("auto_reply_cursor", False), bool(opts))

    def test_cli_rejects_readable_token_file_before_touching_db(self):
        with tempfile.TemporaryDirectory() as temp:
            token = Path(temp) / "token"
            token.write_text("xoxp-fake", encoding="ascii")
            token.chmod(0o644)
            db = Path(temp) / "db"
            shim = Path(__file__).with_name("slack_shim.py")
            proc = subprocess.run(
                [
                    sys.executable,
                    str(shim),
                    "--team",
                    BINDING.team,
                    "--account",
                    BINDING.account,
                    "--peer",
                    BINDING.peer,
                    "--dm",
                    BINDING.dm,
                    "--token-file",
                    str(token),
                    "--db",
                    str(db),
                ],
                input="",
                text=True,
                capture_output=True,
                timeout=5,
            )
            self.assertEqual(
                (proc.returncode, proc.stdout, proc.stderr), (1, "", "UNSAFE_FILE_PERMISSIONS\n")
            )
            self.assertFalse(db.exists())


class ManagedTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.data = self.root / "data"
        self.data.mkdir(mode=0o700)
        self.source = Path(__file__).resolve().parent
        self.manifest = json.loads((self.source / "ginno-connector.json").read_text())
        self.entry = self.source / self.manifest["entry"]
        self.hello = ("hello", {"versions": [1]})
        self.fields = {
            "team": BINDING.team, "account": BINDING.account, "peer": BINDING.peer, "dm": BINDING.dm,
            "account_label": "测试号 A", "peer_label": "测试号 B",
        }
        self.display = Binding(**self.fields).display()
        self.bound = {"binding_ref": BINDING.ref}

    def private_json(self, name, value):
        path = self.root / name
        path.touch(mode=0o600)
        path.write_text(json.dumps(value), encoding="utf-8")
        return path

    def configure(self, mode="review", **control):
        config = self.private_json("config.json", {"mode": mode, "values": self.fields})
        secrets = self.private_json("secrets.json", {"token": "xoxp-fake"})
        self.private_json("slack-control.json", {"incoming": [], **control})
        return ["--config", str(config), "--secrets", str(secrets), "--data-dir", str(self.data)]

    def exchange(self, command, *requests, code=0):
        lines = (
            json.dumps({"type": "request", "id": str(i), "method": name, "params": params})
            for i, (name, params) in enumerate(requests)
        )
        proc = subprocess.run(
            [sys.executable, "-B", *command], cwd=self.data, text=True,
            input="".join(line + "\n" for line in lines), capture_output=True, timeout=5,
        )
        self.assertEqual(proc.returncode, code, proc.stderr)
        self.assertNotIn("xoxp-fake", proc.stdout + proc.stderr)
        return [json.loads(line) for line in proc.stdout.splitlines()], proc.stderr

    def managed(self, action, paths, *requests):
        frames, stderr = self.exchange(
            [str(self.source / "test_slack_shim.py"), "--fake-managed", str(self.root),
             f"--ginno-{action}", *paths], *requests,
        )
        self.assertEqual(stderr, "")
        replies = [frame for frame in frames if frame["type"] == "response"]
        self.assertEqual([frame["id"] for frame in replies], [str(i) for i in range(len(requests))])
        return replies, [frame for frame in frames if frame["type"] == "event"]

    def calls(self):
        return (self.root / "slack-calls.txt").read_text().splitlines()

    def test_manifest_and_isolated_credential_free_probe(self):
        self.assertEqual(self.manifest["manifest_version"], 1)
        fields = {field["id"]: field for field in self.manifest["fields"]}
        self.assertEqual(len(fields), len(self.manifest["fields"]))
        self.assertEqual(set(fields), self.fields.keys() | {"token"})
        self.assertEqual({name for name, field in fields.items() if field.get("secret")}, {"token"})
        self.assertEqual(
            {name for name, field in fields.items() if not field.get("required", True)},
            {"account_label", "peer_label"},
        )
        pinned = self.root / "entry.py"
        pinned.write_bytes(self.entry.read_bytes())
        replies, stderr = self.exchange(
            ["-I", "-S", str(pinned), "--ginno-probe"], self.hello,
            ("hello", {"versions": [True, 2]}), ("bindings.list", {}),
            ("sync.head", self.bound), ("send.submit", self.bound),
        )
        self.assertEqual(stderr, "")
        self.assertEqual(list(self.data.iterdir()), [])
        self.assertEqual(len(replies), 5)
        result = replies[0]["result"]
        self.assertEqual(result["version"], self.manifest["protocol_version"])
        self.assertTrue(result["capabilities"]["requires_confirmation"])
        self.assertEqual(result["capabilities"]["auto_reply_cursor"], self.manifest["auto_reply"])
        self.assertEqual([reply["error"]["code"] for reply in replies[1:]],
                         ["INCOMPATIBLE_VERSION", "UNSUPPORTED", "UNSUPPORTED", "UNSUPPORTED"])

    def test_check_reads_only_selected_dm_and_history(self):
        paths = self.configure()
        forbidden = ["sync.open", "sync.ack", "send.lookup", "send.submit", "send.authorize"]
        replies, events = self.managed(
            "check", paths, self.hello, ("bindings.list", {}), ("sync.head", self.bound),
            *((method, self.bound) for method in forbidden),
            ("sync.head", {"binding_ref": "different-binding"}),
        )
        self.assertEqual(events, [])
        self.assertNotIn("auto_reply_cursor", replies[0]["result"]["capabilities"])
        self.assertEqual(replies[1]["result"], {"bindings": [self.display]})
        self.assertEqual(replies[2]["result"], {"cursor": 0})
        self.assertEqual([reply["error"]["code"] for reply in replies[3:]],
                         ["UNSUPPORTED"] * len(forbidden) + ["UNKNOWN_BINDING"])
        self.assertEqual(self.calls(), ["auth.test", "conversations.info", "conversations.history"])
        self.assertEqual(list(self.data.iterdir()), [])

    def test_check_reports_unreadable_history_and_invalid_auto_binding(self):
        replies, events = self.managed(
            "check", self.configure(history_error="AUTH_REQUIRED"), self.hello,
            ("bindings.list", {}), ("sync.head", self.bound),
        )
        self.assertEqual(events, [])
        self.assertTrue(replies[1]["ok"])
        self.assertEqual(replies[2]["error"]["code"], "AUTH_REQUIRED")
        self.assertEqual(self.calls(), ["auth.test", "conversations.info", "conversations.history"])
        (self.root / "slack-calls.txt").unlink()
        replies, events = self.managed(
            "check", self.configure("auto", user="UOTHER"), self.hello, ("bindings.list", {}),
        )
        self.assertEqual(events, [])
        self.assertEqual([reply["error"]["code"] for reply in replies], ["UNKNOWN_BINDING", "NOT_READY"])
        self.assertEqual(self.calls(), ["auth.test"])

    def test_run_reuses_binding_and_persists_receipt(self):
        paths = self.configure("auto")
        check, events = self.managed("check", paths, self.hello, ("bindings.list", {}),
                                     ("sync.head", self.bound))
        self.assertEqual(events, [])
        self.assertTrue(check[0]["result"]["capabilities"]["auto_reply_cursor"])
        self.assertEqual(self.calls(), ["auth.test", "conversations.info"] * 2 + ["conversations.history"])
        opening = {**self.bound, "send_key": "opening", "text": "已确认首条"}
        auto = {**self.bound, "send_key": "auto", "text": "后续自动回复"}
        replies, _ = self.managed(
            "run", paths, self.hello, ("bindings.list", {}), ("sync.open", {**self.bound, "after": 0}),
            ("send.submit", {**opening, "approved_cursor": 0}), ("sync.head", self.bound),
            ("sync.ack", {**self.bound, "cursor": 2}), ("send.submit", {**auto, "auto_reply_cursor": 2}),
        )
        self.assertEqual(replies[0]["result"], check[0]["result"])
        self.assertEqual(replies[1]["result"], check[1]["result"])
        self.assertEqual(replies[3]["result"]["state"], "accepted")
        self.assertEqual(replies[5]["result"], {"acked": 2})
        self.assertEqual(replies[6]["result"]["state"], "accepted")
        self.assertTrue((self.data / "slack-dm.sqlite3").is_file())
        writes = self.calls().count("chat.postMessage")
        self.assertEqual(writes, 2)
        paths = self.configure("auto", unknown=True)
        ambiguous, _ = self.managed(
            "run", paths, self.hello, ("sync.open", {**self.bound, "after": 3}),
            ("sync.ack", {**self.bound, "cursor": 4}),
            ("send.submit", {**auto, "send_key": "uncertain", "auto_reply_cursor": 4}),
        )
        self.assertEqual(ambiguous[3]["result"], {"state": "unknown"})
        restarted, events = self.managed(
            "run", paths, self.hello, ("send.lookup", {**self.bound, "send_key": "auto"}),
            ("send.lookup", {**self.bound, "send_key": "uncertain"}),
        )
        self.assertEqual(events, [])
        self.assertEqual(restarted[1]["result"], replies[6]["result"])
        self.assertEqual(restarted[2]["result"], ambiguous[3]["result"])
        self.assertEqual(self.calls().count("chat.postMessage"), writes + 1)

    def test_configured_cli_rejects_nonprivate_secrets_before_creating_ledger(self):
        paths = self.configure()
        (self.root / "secrets.json").chmod(0o644)
        output, stderr = self.exchange(["-I", "-S", str(self.entry), "--ginno-run", *paths],
                                       self.hello, code=1)
        self.assertEqual(output, [])
        self.assertEqual(stderr, "UNSAFE_FILE_PERMISSIONS\n")
        self.assertEqual(list(self.data.iterdir()), [])


class StdioSlack(FakeSlack):
    def call(self, method, params, deadline):
        if method == "conversations.history" and len(self.history_args) == 1:
            self.messages.append(message(2, "打开前的新来信"))
        return super().call(method, params, deadline)


class HostTestSlack(FakeSlack):
    """File-controlled Slack fixture for the real host subprocess tests."""

    def __init__(self, directory):
        super().__init__()
        self.directory = directory

    def call(self, method, params, deadline):
        if method not in ("conversations.history", "chat.postMessage"):
            return super().call(method, params, deadline)
        control = json.loads((self.directory / "slack-control.json").read_text())
        journal = self.directory / "slack-writes.jsonl"
        posted = [json.loads(line) for line in journal.read_text().splitlines()] if journal.exists() else []
        self.next_write_ts = 100 + len(posted) * 100
        self.messages = [message(1, "委托前的消息")]
        self.messages.extend(message(n, text) for n, text in control["incoming"])
        self.messages.extend(message(n, text, BINDING.account) for n, text, accepted in posted if accepted)
        if method == "chat.postMessage":
            unknown = control.get("unknown", False)
            with journal.open("a") as stream:
                stream.write(json.dumps([self.next_write_ts, params["text"], not unknown]) + "\n")
            # A response without a verified DM ID cannot establish acceptance.
            self.write_result = {"ok": True, "ts": ts(self.next_write_ts)} if unknown else None
        return super().call(method, params, deadline)


class ManagedTestSlack(HostTestSlack):
    def __init__(self, directory, token):
        super().__init__(directory)
        assert token == "xoxp-fake"
        control = json.loads((directory / "slack-control.json").read_text())
        self.user = control.get("user", self.user)
        self.history_error = control.get("history_error")

    def call(self, method, params, deadline):
        with (self.directory / "slack-calls.txt").open("a") as stream:
            stream.write(method + "\n")
        return super().call(method, params, deadline)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--fake-stdio":
        with closing(sqlite3.connect(sys.argv[2])) as database:
            serve(SlackShim(database, BINDING, StdioSlack()), poll_seconds=0.1)
    elif len(sys.argv) == 4 and sys.argv[1] == "--fake-host":
        directory = Path(sys.argv[2])
        with closing(sqlite3.connect(directory / "slack.sqlite3")) as database:
            shim = SlackShim(database, BINDING, HostTestSlack(directory), allow_auto_replies=sys.argv[3] == "auto")
            serve(shim, poll_seconds=300)
    elif len(sys.argv) >= 4 and sys.argv[1] == "--fake-managed":
        directory = Path(sys.argv[2])
        with patch("slack_shim.SlackAPI", lambda token: ManagedTestSlack(directory, token)):
            sys.exit(main(sys.argv[3:]))
    else:
        unittest.main()
