"""Supermemory v5 document-only retrieval from a dedicated workspace namespace."""

import os
import time
from transport import http, RemoteError, ident


def write_scope(meeting, person):
    return "team" if meeting.get("share_with_workspace") is True else None


def read_scope(meeting):
    return "team" if meeting.get("share_with_workspace") is True else None


class Provider:
    def __init__(self):
        self.auth = "Bearer " + os.environ["SUPERMEMORY_API_KEY"]

    def call(self, workspace, method, path, data=None, timeout=8):
        return http(
            "https://api.supermemory.ai",
            self.auth,
            method,
            "/ns/" + ident("workspace", workspace) + path,
            data,
            timeout,
        )[1]

    def put(self, turn):
        metadata = {k: turn[k] for k in ("source", "speaker", "bot", "seconds")}
        result = self.call(
            turn["workspace"],
            "POST",
            "/document",
            {
                "id": turn["source"],
                "content": "Meeting transcript excerpt\n" + turn["text"],
                "taskType": "superrag",
                "metadata": metadata,
            },
        )
        if result.get("status") == "failed":
            raise ValueError("Supermemory rejected document processing")
        # Search with included.documents uses the provider document ID.
        if result.get("status") == "done":
            return result["id"]
        try:
            return self.wait_ready(turn)
        except RemoteError as exc:
            # The add request succeeded. A failed confirmation must leave the ledger pending.
            raise ValueError(
                f"Provider accepted the write; confirmation returned HTTP {exc.code}. Retry sync to reconcile."
            ) from None

    def wait_ready(self, turn):
        for attempt in range(12):
            result = self.call(turn["workspace"], "GET", "/document/" + turn["source"])
            state = result.get("system", {}).get("status")
            if state == "done":
                return result["id"]
            if state == "failed":
                raise ValueError(
                    "Supermemory indexing failed for "
                    + turn["source"]
                    + "; repair the document before retrying sync"
                )
            if attempt < 11:
                time.sleep(1)
        raise ValueError(
            "Supermemory is still indexing "
            + turn["source"]
            + "; retry sync to reconcile"
        )

    def recover(self, turn):
        try:
            return self.wait_ready(turn)
        except RemoteError as e:
            if e.code != 404:
                raise
            return None

    def search(self, workspace, audience, query):
        result = self.call(
            workspace,
            "POST",
            "/search",
            {
                "query": query,
                "limit": 6,
                "searchMode": "chunks",
                "include": {"documents": True},
            },
            3.0,
        )
        hits = []
        for r in result["results"]:
            doc = (r.get("included") or {}).get("document") or {}
            metadata = doc.get("metadata") or r.get("metadata") or {}
            hits.append((metadata.get("source"), doc.get("id"), r.get("chunk")))
        return hits

    def forget(self, workspace, bot, rows):
        for row in rows:
            rid = row["remote"] or row["source"]
            if not rid:
                raise ValueError(
                    "Pending write is still unconfirmed; retry after reconciliation"
                )
            out = self.call(workspace, "DELETE", "/document", {"ids": [rid]})
            if out.get("count") != 1 or out.get("errors"):
                try:
                    self.call(workspace, "GET", "/document/" + row["source"])
                except RemoteError as e:
                    if e.code != 404:
                        raise
                    if row["remote"]:
                        continue  # A previous attempt already removed this confirmed record.
                    raise ValueError(
                        "Pending write has no confirmed deletion; reconcile before releasing its ledger entry"
                    ) from None
                raise ValueError(
                    "Supermemory did not confirm document removal; retry forget"
                )
