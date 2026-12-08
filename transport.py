"""Small JSON client for fixed provider origins. Never forward credentials on redirects."""

import hashlib
import json
from urllib import error, request


class RemoteError(Exception):
    def __init__(self, code, detail=""):
        self.code = code
        super().__init__(
            "Provider returned HTTP %s%s"
            % (code, " (" + detail + ")" if detail else "")
        )


class NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def http(origin, authorization, method, path, data=None, timeout=8):
    body = None if data is None else json.dumps(data, allow_nan=False).encode()
    req = request.Request(
        origin + path,
        data=body,
        method=method,
        headers={
            "Authorization": authorization,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "mia-meeting-memory/1.0",
        },
    )
    try:
        with request.build_opener(NoRedirect()).open(req, timeout=timeout) as resp:
            payload = resp.read(8_000_001)
            if len(payload) > 8_000_000:
                raise ValueError("Provider response exceeds 8 MB")
            return resp.status, json.loads(payload) if payload else {}
    except error.HTTPError as exc:
        raise RemoteError(exc.code) from None


def ident(*parts):
    material = json.dumps(parts, separators=(",", ":"), ensure_ascii=False).encode()
    return "mia-" + hashlib.sha256(material).hexdigest()[:40]
