import os
import unittest
from unittest.mock import patch
from provider import Provider
from transport import RemoteError


class SupermemoryContract(unittest.TestCase):
    def test_queued_document_becomes_searchable_and_deletable(self):
        turn = dict(
            workspace="one",
            source="source1",
            bot="bot",
            seconds=1,
            speaker="Sam",
            text="Tuesday",
        )
        doc = {
            "id": "doc",
            "metadata": {"source": "source1"},
            "system": {"status": "done"},
        }
        hit = {"chunk": "Tuesday", "included": {"document": doc}}
        with patch.dict(os.environ, {"SUPERMEMORY_API_KEY": "fixture"}):
            p = Provider()
        with patch.object(
            p,
            "call",
            side_effect=[
                {"id": "doc", "status": "queued"},
                doc,
                {"results": [hit]},
                {"count": 1, "errors": []},
            ],
        ) as calls:
            self.assertEqual(p.put(turn), "doc")
            self.assertEqual(
                p.search("one", "team", "when"), [("source1", "doc", "Tuesday")]
            )
            p.forget("one", "bot", [{"source": "source1", "remote": "doc"}])
            self.assertEqual(calls.call_args_list[0].args[3]["taskType"], "superrag")
            self.assertEqual(
                calls.call_args_list[1].args, ("one", "GET", "/document/source1")
            )
            self.assertEqual(
                calls.call_args_list[-1].args,
                ("one", "DELETE", "/document", {"ids": ["doc"]}),
            )
        with patch.object(
            p, "call", return_value={**doc, "system": {"status": "failed"}}
        ):
            with self.assertRaises(ValueError):
                p.recover(turn)
        with patch.object(p, "call", side_effect=RemoteError(404)):
            self.assertIsNone(p.recover(turn))

    def test_accepted_write_survives_a_failed_confirmation_read(self):
        import tempfile
        from pathlib import Path
        from connector import Store
        from transport import RemoteError
        from unittest.mock import Mock

        meeting = {
            "workspace": "example",
            "opt_in": True,
            "share_with_workspace": True,
            "speakers": {"7": "speaker"},
        }
        rows = [
            {
                "participant": {"id": 7, "name": "Sample"},
                "words": [{"text": "Sample", "start_timestamp": {"relative": 0}}],
            }
        ]
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.dict(os.environ, {"SUPERMEMORY_API_KEY": "fixture"}),
        ):
            store, adapter = Store(Path(tmp) / "state.db"), Provider()
            adapter.call = Mock(
                side_effect=[{"id": "document", "status": "queued"}, RemoteError(404)]
            )
            with self.assertRaisesRegex(ValueError, "accepted the write"):
                store.ingest("source", meeting, rows, adapter)
            adapter.call.reset_mock()
            adapter.call.side_effect = [{"id": "record", "system": {"status": "done"}}]
            self.assertEqual(
                store.ingest("source", meeting, rows, adapter)["written"], 1
            )
            self.assertEqual(adapter.call.call_count, 1)
            self.assertEqual(adapter.call.call_args.args[1], "GET")

    def test_zero_deleted_requires_reconciliation_for_an_unconfirmed_source(self):
        with patch.dict(os.environ, {"SUPERMEMORY_API_KEY": "fixture"}):
            adapter = Provider()
        row = {"source": "source-id", "remote": None}
        with patch.object(
            adapter, "call", side_effect=[{"count": 0, "errors": []}, RemoteError(404)]
        ):
            with self.assertRaisesRegex(ValueError, "no confirmed deletion"):
                adapter.forget("example", "source-bot", [row])
        with patch.object(
            adapter, "call", side_effect=[{"count": 0, "errors": []}, RemoteError(404)]
        ):
            adapter.forget("example", "source-bot", [{**row, "remote": "confirmed-id"}])
