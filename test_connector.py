import concurrent.futures
import io
import json
import os
import secrets
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch
from urllib import error, request

import provider
from agent_setup import configuration
from connector import Store, ThreadingHTTPServer, handler, main, settings
from transport import RemoteError

class FixtureProvider:
    """In-memory provider used by connector tests."""

    def __init__(self):
        self.data = {}

    def put(self, t):
        self.data[t["source"]] = t.copy()
        return t["source"]

    def recover(self, t):
        return t["source"] if t["source"] in self.data else None

    def search(self, workspace, audience, query):
        return [(k, k, t["text"]) for k, t in self.data.items()]

    def forget(self, workspace, bot, rows):
        for row in rows:
            self.data.pop(row["source"], None)


SOURCE = [
    {
        "participant": {"id": 100, "name": "Sam"},
        "words": [
            {
                "text": "I will send the cobalt notebook on Tuesday.",
                "start_timestamp": {"relative": 14.25},
            }
        ],
    }
]


class ConnectorTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db = Store(Path(self.tmp.name) / "state.db")
        self.remote = FixtureProvider()
        self.m = {
            "workspace": "one",
            "opt_in": True,
            "speakers": {"100": "sam-a"},
            "share_with_workspace": True,
            "private_audience": "sam-a",
            "token_env": "TEST_MIA_TOKEN",
        }
        from connector import turns

        self.m["room_releases"] = [x["source"] for x in turns(SOURCE, "first", self.m)]
        self.token = secrets.token_urlsafe()
        env = patch.dict(os.environ, {"TEST_MIA_TOKEN": self.token})
        env.start()
        self.addCleanup(env.stop)
        self.file = Path(self.tmp.name) / "meetings.json"
        self.file.write_text(json.dumps({"meetings": {"later": self.m}}))

    def search(self, m=None):
        return self.db.recall("later", m or self.m, "Which notebook?", self.remote)

    def test_sync_distinguishes_skipped_and_processing_transcripts(self):
        command = [
            "connector.py",
            "--config",
            str(self.file),
            "--db",
            str(Path(self.tmp.name) / "sync.db"),
            "sync",
            "later",
        ]
        cases = [
            (
                {
                    "message": "Transcript is still being processed. Current status: Skipped"
                },
                0,
            ),
            ({"transcript_status": "Skipped"}, 0),
            ({"message": "Current status: Processing"}, 75),
        ]
        for payload, expected in cases:
            output = io.StringIO()
            with (
                self.subTest(payload=payload),
                patch("sys.argv", command),
                patch("connector.os.umask"),
                patch.dict(os.environ, {"MEETSTREAM_API_KEY": "test-only"}),
                patch("connector.http", return_value=(202, payload)),
                patch("connector.provider.Provider", return_value=self.remote),
                redirect_stdout(output),
                redirect_stderr(io.StringIO()),
            ):
                self.assertEqual(main(), expected)
                if expected == 0:
                    self.assertEqual(
                        json.loads(output.getvalue()),
                        {"bot_id": "later", "status": "skipped", "written": 0},
                    )
                self.assertFalse(self.remote.data)

    def test_replay_concurrency_and_source_citation(self):
        with concurrent.futures.ThreadPoolExecutor(4) as pool:
            runs = list(
                pool.map(
                    lambda _: self.db.ingest("first", self.m, SOURCE, self.remote),
                    range(4),
                )
            )
        self.assertEqual(sum(r["written"] for r in runs), 1)
        self.assertEqual(sum(r["replayed"] for r in runs), 3)
        self.assertEqual(
            self.search()["memories"][0],
            {
                "bot_id": "first",
                "speaker": "Sam",
                "offset_seconds": 14.25,
                "text": "I will send the cobalt notebook on Tuesday.",
            },
        )
        self.assertEqual(self.search({**self.m, "workspace": "two"})["memories"], [])
        if provider.read_scope(self.m) != "team":
            self.assertEqual(
                self.search({**self.m, "room_releases": []})["memories"], []
            )
            self.assertEqual(
                self.search({**self.m, "private_audience": "sam-b"})["memories"], []
            )

    def test_unknown_speakers_and_legacy_labels(self):
        old = [
            {"speaker": "Sam", "start_time": 0.1, "transcript": "I prefer diagrams."}
        ]
        result = self.db.ingest("old", self.m, old, self.remote)
        self.assertEqual(
            result["written"], int(provider.write_scope(self.m, None) is not None)
        )
        with self.assertRaises(PermissionError):
            self.db.ingest("first", {**self.m, "opt_in": False}, SOURCE, self.remote)

    def test_lost_acknowledgement_reconciles_without_reposting(self):
        put = self.remote.put

        def lose_response(t):
            put(t)
            raise TimeoutError()

        with patch.object(self.remote, "put", side_effect=lose_response):
            with self.assertRaises(TimeoutError):
                self.db.ingest("first", self.m, SOURCE, self.remote)
        with patch.object(
            self.remote, "put", side_effect=AssertionError("unexpected resubmission")
        ):
            self.db.ingest("first", self.m, SOURCE, self.remote)
        self.assertEqual(self.search()["state"], "found")

    def test_definitive_auth_error_can_be_retried(self):
        with patch.object(self.remote, "put", side_effect=RemoteError(401)):
            with self.assertRaises(RemoteError):
                self.db.ingest("first", self.m, SOURCE, self.remote)
        self.assertEqual(
            self.db.ingest("first", self.m, SOURCE, self.remote)["written"], 1
        )

    def test_forget_tombstones_even_when_provider_cannot_start(self):
        self.db.ingest("first", self.m, SOURCE, self.remote)
        command = ["connector.py", "--db", self.db.path, "forget", "one", "first"]
        with (
            patch("sys.argv", command),
            patch("connector.os.umask"),
            patch("connector.provider.Provider", side_effect=KeyError("provider key")),
        ):
            with self.assertRaises(KeyError):
                main()
        self.assertTrue(self.remote.data)
        self.assertEqual(self.search()["state"], "empty")
        self.assertEqual(self.db.forget("one", "first", self.remote)["sources"], 1)
        self.assertFalse(self.remote.data)

    def test_forget_hides_records_while_an_importer_holds_the_writer_lock(self):
        self.db.ingest("first", self.m, SOURCE, self.remote)
        self.assertEqual(self.search()["state"], "found")
        waiting = threading.Event()
        acquire_writer = self.db.writer

        def signal_wait():
            waiting.set()
            return acquire_writer()

        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            with acquire_writer(), patch.object(self.db, "writer", side_effect=signal_wait):
                deletion = pool.submit(self.db.forget, "one", "first", self.remote)
                self.assertTrue(waiting.wait(2))
                self.assertEqual(self.search()["state"], "empty")
            self.assertEqual(deletion.result(timeout=2)["sources"], 1)

    def test_deletion_hides_immediately_and_blocks_replay(self):
        self.db.ingest("first", self.m, SOURCE, self.remote)
        with patch.object(self.remote, "forget", side_effect=TimeoutError()):
            with self.assertRaises(TimeoutError):
                self.db.forget("one", "first", self.remote)
        self.assertEqual(self.search()["memories"], [])
        self.db.forget("one", "first", self.remote)
        self.assertEqual(len(self.remote.data), 0)
        with self.assertRaises(PermissionError):
            self.db.ingest("first", self.m, SOURCE, self.remote)

    def test_callback_scope_budget_deadline_and_auth(self):
        self.db.ingest("first", self.m, SOURCE, self.remote)
        server = ThreadingHTTPServer(
            ("127.0.0.1", 0), handler(self.file, self.db, self.remote, 0.04)
        )
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)

        def call(token=self.token, bot="later", body_bot="later", args=None):
            req = request.Request(
                f"http://127.0.0.1:{server.server_port}/recall",
                method="POST",
                headers={"Authorization": "Bearer " + token, "X-Bot-ID": bot},
                data=json.dumps(
                    {
                        "name": "recall_meeting_memory",
                        "bot": {"bot_id": body_bot},
                        "args": {"query": "Which notebook?"} if args is None else args,
                    }
                ).encode(),
            )
            try:
                with request.urlopen(req) as res:
                    return res.status, json.load(res)
            except error.HTTPError as e:
                return e.code, {}

        self.assertEqual(call()[1]["state"], "found")
        self.assertEqual(call(token="wrong")[0], 403)
        self.assertEqual(call(body_bot="another")[0], 403)
        self.assertEqual(call(args={"query": "book", "workspace": "other"})[0], 400)
        with patch.object(
            self.remote, "search", side_effect=lambda *_: time.sleep(0.3) or []
        ):
            start = time.monotonic()
            self.assertEqual(call()[1], {"state": "unavailable", "memories": []})
            self.assertLess(time.monotonic() - start, 0.25)
        with patch.object(self.remote, "search", side_effect=RemoteError(429)):
            self.assertEqual(call()[1]["state"], "unavailable")

    def test_no_implicit_workspace_sharing(self):
        m = {**self.m, "share_with_workspace": False}
        self.assertEqual(self.db.ingest("first", m, SOURCE, self.remote)["written"], 0)
        self.db.ingest("first", self.m, SOURCE, self.remote)
        self.assertEqual(self.search(m)["memories"], [])

    def test_revoked_destination_receives_no_inflight_result(self):
        self.db.ingest("first", self.m, SOURCE, self.remote)
        original_search = self.remote.search

        def revoke_before_reply(*args):
            hits = original_search(*args)
            self.db.forget("one", "later", self.remote)
            return hits

        with patch.object(self.remote, "search", side_effect=revoke_before_reply):
            self.assertEqual(self.search()["memories"], [])

    def test_reused_function_credentials_fail_closed(self):
        self.file.write_text(
            json.dumps(
                {"meetings": {"later": self.m, "other": {**self.m, "workspace": "two"}}}
            )
        )
        with self.assertRaises(PermissionError):
            settings(self.file, "later")

    def test_agent_configuration_registers_a_query_only(self):
        cfg = configuration("Memory", "https://sandbox.example/recall", self.token)
        tool = cfg["agent"]["custom_functions"][0]
        self.assertEqual(tool["name"], "recall_meeting_memory")
        self.assertEqual(set(tool["parameters"]["properties"]), {"query"})
        self.assertEqual(tool["headers"], {"Authorization": "Bearer " + self.token})
        self.assertTrue(cfg["agent"]["chat_input"])
