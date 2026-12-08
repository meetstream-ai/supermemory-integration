"""Import an opted-in MeetStream transcript and serve a bounded MIA recall tool."""

import argparse
import concurrent.futures
import fcntl
import hmac
import json
import math
import os
import re
import sqlite3
import sys
import threading
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote

import provider
from transport import RemoteError, http, ident


def settings(filename, bot):
    meetings = json.loads(Path(filename).read_text())["meetings"]
    m = meetings[bot]
    if not isinstance(m.get("workspace"), str) or not m["workspace"]:
        raise ValueError("workspace must be a nonempty string")
    if m.get("opt_in") is not True:
        raise PermissionError("Meeting has not opted in")
    # A copied header must never authorize another meeting, including a meeting in the same workspace.
    token = os.environ.get(m.get("token_env", ""), "")
    if token and any(
        other != bot and os.environ.get(x.get("token_env", "")) == token
        for other, x in meetings.items()
    ):
        raise PermissionError("Use a separate function token for each bot")
    return m


def turns(rows, bot, meeting):
    """Both current formatted transcript variants. Meeting-local IDs require a roster."""
    if not isinstance(rows, list):
        raise ValueError("Expected a completed formatted transcript array")
    roster = meeting.get("speakers", {})
    for row in rows:
        participant = row.get("participant") or {}
        local_id = participant.get("id")
        label = participant.get("name") or row.get("speaker") or "Unknown"
        if participant or "transcript" not in row:
            words = row.get("words") or []
            if not words:
                continue
            text = " ".join(w["text"] for w in words)
            start = (words[0].get("start_timestamp") or {}).get("relative")
        else:
            text = row.get("transcript", "")
            start = row.get("start_time")
        if not isinstance(text, str) or not text.strip():
            continue
        if (
            isinstance(start, bool)
            or not isinstance(start, (float, int))
            or not math.isfinite(start)
            or start < 0
        ):
            raise ValueError(
                "Each retained turn needs a finite, nonnegative source timestamp"
            )
        # Never link similarly named people across meetings. Legacy display labels are descriptive only.
        person = roster.get(str(local_id)) if local_id is not None else None
        if person is not None and (not isinstance(person, str) or not person.strip()):
            raise ValueError(
                "A roster mapping must be a stable nonempty participant ID"
            )
        audience = provider.write_scope(meeting, person)
        if not audience:
            continue
        for i in range(0, len(text), 1800):
            chunk = text[i : i + 1800].strip()
            if not chunk:
                continue
            source = ident(
                meeting["workspace"],
                bot,
                local_id,
                label if local_id is None else "",
                start,
                i,
                chunk,
            )
            yield dict(
                source=source,
                workspace=meeting["workspace"],
                bot=bot,
                audience=audience,
                person=person,
                speaker=str(label)[:96],
                seconds=start,
                text=chunk,
            )


SCHEMA = """
CREATE TABLE IF NOT EXISTS sources (
 source TEXT PRIMARY KEY, workspace TEXT NOT NULL, bot TEXT NOT NULL, audience TEXT NOT NULL,
 speaker TEXT NOT NULL, seconds REAL NOT NULL, remote TEXT
);
CREATE INDEX IF NOT EXISTS by_meeting ON sources(workspace,bot);
CREATE TABLE IF NOT EXISTS revoked (workspace TEXT, bot TEXT, PRIMARY KEY(workspace,bot));
"""


class Store:
    def __init__(self, path):
        self.path = str(path)
        with closing(self.connect()) as db:
            db.executescript(SCHEMA)

    def connect(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=3)
        db.row_factory = sqlite3.Row
        return db

    @contextmanager
    def writer(self):
        # Local volume shared by all import workers. Readers remain independent during provider I/O.
        with open(self.path + ".lock", "a") as lock, closing(self.connect()) as db:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield db

    def ingest(self, bot, meeting, rows, remote):
        results = {"written": 0, "replayed": 0}
        if meeting.get("opt_in") is not True:
            raise PermissionError("Meeting has not opted in")
        with self.writer() as db:
            if db.execute(
                "SELECT 1 FROM revoked WHERE workspace=? AND bot=?",
                (meeting["workspace"], bot),
            ).fetchone():
                raise PermissionError("Meeting was revoked")
            for t in turns(rows, bot, meeting):
                # Revocation can arrive while a previous provider write is in flight.
                if db.execute(
                    "SELECT 1 FROM revoked WHERE workspace=? AND bot=?",
                    (meeting["workspace"], bot),
                ).fetchone():
                    raise PermissionError("Meeting was revoked")
                old = db.execute(
                    "SELECT * FROM sources WHERE source=?", (t["source"],)
                ).fetchone()
                if old and old["audience"] != t["audience"]:
                    raise ValueError(
                        "Roster or visibility changed; revoke the original import before changing consent"
                    )
                if old and old["remote"]:
                    results["replayed"] += 1
                    continue
                if old:
                    rid = remote.recover(t)
                    if not rid:
                        raise ValueError(
                            "Unconfirmed provider write for "
                            + t["source"]
                            + ". See recovery in README."
                        )
                else:
                    db.execute(
                        "INSERT INTO sources VALUES (?,?,?,?,?,?,NULL)",
                        tuple(
                            t[k]
                            for k in (
                                "source",
                                "workspace",
                                "bot",
                                "audience",
                                "speaker",
                                "seconds",
                            )
                        ),
                    )
                    rid = None
                if not rid:
                    try:
                        rid = remote.put(t)
                    except RemoteError as exc:
                        # These explicit rejections cannot commit the submitted write.
                        if exc.code in (400, 401, 403, 404, 413, 422, 429):
                            db.execute(
                                "DELETE FROM sources WHERE source=? AND remote IS NULL",
                                (t["source"],),
                            )
                        raise
                if not isinstance(rid, str) or not rid:
                    raise ValueError("Provider did not confirm the record")
                db.execute(
                    "UPDATE sources SET remote=? WHERE source=?", (rid, t["source"])
                )
                results["written"] += 1
        return results

    def forget(self, workspace, bot, remote=None):
        # Deny recall before waiting for an importer or another deletion.
        with closing(self.connect()) as db:
            db.execute("INSERT OR IGNORE INTO revoked VALUES (?,?)", (workspace, bot))
        with self.writer() as db:
            rows = db.execute(
                "SELECT * FROM sources WHERE workspace=? AND bot=?", (workspace, bot)
            ).fetchall()
            if rows:
                # Deny recall durably even if provider setup or deletion fails.
                if remote is None:
                    remote = provider.Provider()
                remote.forget(workspace, bot, rows)
            db.execute(
                "DELETE FROM sources WHERE workspace=? AND bot=?", (workspace, bot)
            )
        return {"state": "revoked", "sources": len(rows)}

    def recall(self, bot, meeting, query, remote):
        if not isinstance(query, str) or not query.strip() or len(query) > 500:
            raise ValueError("query must contain 1–500 characters")
        audience = provider.read_scope(meeting)
        releases = meeting.get("room_releases", [])
        if (
            not audience
            or meeting.get("opt_in") is not True
            or (
                audience.startswith("person:")
                and (not isinstance(releases, list) or not releases)
            )
        ):
            return {"state": "empty", "memories": []}
        workspace = meeting["workspace"]
        result = []
        seen = set()
        with closing(self.connect()) as db:
            if db.execute(
                "SELECT 1 FROM revoked WHERE workspace=? AND bot=?", (workspace, bot)
            ).fetchone():
                return {"state": "empty", "memories": []}
            try:
                hits = remote.search(workspace, audience, query)
            except (RemoteError, OSError, KeyError, TypeError, ValueError):
                return {"state": "unavailable", "memories": []}
            for source, rid, snippet in hits:
                if (
                    source in seen
                    or not isinstance(snippet, str)
                    or not snippet.strip()
                ):
                    continue
                # MIA speaks to the whole room. A private excerpt needs an explicit release for this bot.
                if audience.startswith("person:") and source not in releases:
                    continue
                row = db.execute(
                    """SELECT * FROM sources s WHERE source=? AND remote=? AND workspace=? AND audience=?
                    AND NOT EXISTS (SELECT 1 FROM revoked r WHERE r.workspace=s.workspace AND r.bot IN (s.bot,?))""",
                    (source, rid, workspace, audience, bot),
                ).fetchone()
                if row:
                    seen.add(source)
                    result.append(
                        {
                            "text": snippet[:360],
                            "speaker": row["speaker"],
                            "bot_id": row["bot"],
                            "offset_seconds": row["seconds"],
                        }
                    )
                    if len(result) == 3:
                        break
        return {"state": "found" if result else "empty", "memories": result}


def authorized(meeting, header):
    token = os.environ.get(meeting.get("token_env", ""), "")
    return len(token) >= 32 and hmac.compare_digest(
        ("Bearer " + token).encode(), header.encode()
    )


def handler(config, store, remote, deadline=3.5):
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=8)
    slots = threading.BoundedSemaphore(8)
    fallback = {"state": "unavailable", "memories": []}

    class Recall(BaseHTTPRequestHandler):
        def setup(self):
            super().setup()
            self.connection.settimeout(4)

        def log_message(self, *args):
            pass

        def reply(self, status, payload):
            data = json.dumps(payload, ensure_ascii=False).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_POST(self):
            if self.path != "/recall":
                return self.reply(404, {})
            bot = self.headers.get("X-Bot-ID", "")
            try:
                m = settings(config, bot)
            except (KeyError, ValueError, PermissionError):
                return self.reply(403, {})
            if not authorized(m, self.headers.get("Authorization", "")):
                return self.reply(403, {})
            try:
                size = int(self.headers.get("Content-Length", 0))
                if not 0 < size <= 8192:
                    return self.reply(413, {})
                data = json.loads(self.rfile.read(size))
                if (
                    data["name"] != "recall_meeting_memory"
                    or data["bot"]["bot_id"] != bot
                ):
                    return self.reply(403, {})
                args = data["args"]
                if not isinstance(args, dict) or set(args) != {"query"}:
                    return self.reply(400, {})
                if not slots.acquire(blocking=False):
                    return self.reply(200, fallback)
                work = pool.submit(store.recall, bot, m, args["query"], remote)
                work.add_done_callback(lambda _: slots.release())
                out = work.result(timeout=deadline)
            except (ValueError, KeyError, TypeError):
                return self.reply(400, {})
            except (
                RemoteError,
                OSError,
                TimeoutError,
                concurrent.futures.TimeoutError,
                sqlite3.Error,
            ):
                out = fallback
            return self.reply(200, out)

    return Recall


def main():
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", default="meetings.json")
    p.add_argument("--db", default="memory.sqlite3")
    commands = p.add_subparsers(dest="cmd", required=True)
    sync = commands.add_parser("sync", help="Import a finalized MeetStream transcript")
    sync.add_argument("bot")
    sync.add_argument("--file", help="Use an exported formatted MeetStream transcript")
    serve = commands.add_parser(
        "serve", help="Serve the authenticated MIA custom function on loopback"
    )
    serve.add_argument("--port", type=int, default=8787)
    forget = commands.add_parser(
        "forget", help="Tombstone a meeting and propagate deletion"
    )
    forget.add_argument("workspace")
    forget.add_argument("bot")
    retry = commands.add_parser(
        "release-unconfirmed",
        help="Release a pending write after checking the vendor activity log",
    )
    retry.add_argument("source")
    retry.add_argument("--confirmed-never-written", required=True, action="store_true")
    sources = commands.add_parser(
        "sources",
        help="List source IDs and timestamps for the owner to review before granting a room access",
    )
    sources.add_argument("workspace")
    sources.add_argument("bot")
    args = p.parse_args()
    store = Store(args.db)
    if args.cmd == "sources":
        with closing(store.connect()) as db:
            rows = db.execute(
                "SELECT source,speaker,seconds FROM sources WHERE workspace=? AND bot=? AND remote IS NOT NULL",
                (args.workspace, args.bot),
            )
            print(json.dumps([dict(row) for row in rows], indent=2))
        return 0
    if args.cmd == "forget":
        print(json.dumps(store.forget(args.workspace, args.bot)))
        return 0
    remote = provider.Provider()
    if args.cmd == "release-unconfirmed":
        with store.writer() as db:
            row = db.execute(
                "SELECT * FROM sources WHERE source=? AND remote IS NULL",
                (args.source,),
            ).fetchone()
            if not row:
                raise ValueError("No unconfirmed source with that ID")
            recovered = remote.recover(row)
            if recovered:
                db.execute(
                    "UPDATE sources SET remote=? WHERE source=?",
                    (recovered, args.source),
                )
            else:
                db.execute("DELETE FROM sources WHERE source=?", (args.source,))
        return 0
    if args.cmd == "serve":
        with ThreadingHTTPServer(
            ("127.0.0.1", args.port), handler(args.config, store, remote)
        ) as server:
            server.serve_forever()
        return
    m = settings(args.config, args.bot)
    if args.file:
        rows = json.loads(Path(args.file).read_text())
    else:
        status, rows = http(
            "https://api.meetstream.ai",
            "Token " + os.environ["MEETSTREAM_API_KEY"],
            "GET",
            "/api/v1/bots/" + quote(args.bot, safe="") + "/get_transcript",
        )
        if status == 202:
            if isinstance(rows, dict) and (
                str(rows.get("transcript_status", "")).casefold() == "skipped"
                or re.search(
                    r"current status:\s*skipped\b",
                    str(rows.get("message", "")),
                    re.IGNORECASE,
                )
            ):
                print(
                    json.dumps({"bot_id": args.bot, "status": "skipped", "written": 0})
                )
                return 0
            print("Transcript is processing. Retry after completion.", file=sys.stderr)
            return 75
    result = store.ingest(args.bot, m, rows, remote)
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (KeyError, OSError, ValueError, RemoteError, sqlite3.Error) as exc:
        sys.exit(str(exc))
