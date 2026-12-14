"""Chu kỳ diff và patch với hai bản đối chiếu (dual shadow)."""

from dataclasses import dataclass
from hashlib import sha256
from uuid import uuid4

from diff_match_patch import diff_match_patch


dmp = diff_match_patch()


def checksum(text: str) -> str:
    return sha256(text.encode("utf-8")).hexdigest()


def delta_between(before: str, after: str) -> str:
    return dmp.diff_toDelta(dmp.diff_main(before, after))


def changes_text(delta: str) -> bool:
    return any(part.startswith(("+", "-")) for part in delta.split("\t"))


def patch_live(base: str, delta: str, live: str) -> tuple[str, int]:
    if not changes_text(delta):
        return live, 0
    diffs = dmp.diff_fromDelta(base, delta)
    if live == base:
        return dmp.diff_text2(diffs), 0
    text, applied = dmp.patch_apply(dmp.patch_make(base, diffs), live)
    return text, applied.count(False)


@dataclass
class Pending:
    request: dict
    text: str


class DiffSyncClient:
    def __init__(self, text: str):
        self.text = self.shadow = text
        self.version = 0
        self.pending: Pending | None = None

    def edit(self, before: str, after: str) -> int:
        """Ghép thao tác ở trình duyệt nếu nó vừa chạy song song với một lượt sync."""
        self.text, missed = patch_live(before, delta_between(before, after), self.text)
        return missed

    def request(self) -> dict:
        if self.pending is None:
            self.pending = Pending(
                {"version": self.version, "base": checksum(self.shadow),
                 "delta": delta_between(self.shadow, self.text)},
                self.text,
            )
        return self.pending.request

    def receive(self, reply: dict) -> int:
        if self.pending is None or reply["version"] != self.version + 1:
            raise ValueError("Phản hồi không khớp phiên bản đang chờ.")
        sent = self.pending.text
        delta = reply["delta"]
        shadow = dmp.diff_text2(dmp.diff_fromDelta(sent, delta))
        if checksum(shadow) != reply["base"]:
            raise ValueError("Dữ liệu trả về không khớp shadow máy chủ.")
        self.text, missed = patch_live(sent, delta, self.text)
        self.shadow = shadow
        self.version = reply["version"]
        self.pending = None
        return missed

    def has_unsynced_edits(self) -> bool:
        return self.text != self.shadow or (
            self.pending is not None and self.pending.text != self.shadow
        )


@dataclass
class ServerShadow:
    text: str
    version: int = 0
    last_request: dict | None = None
    last_reply: dict | None = None


class DiffSyncRoom:
    def __init__(self):
        self.text = ""
        self.shadows: dict[str, ServerShadow] = {}

    def join(self) -> dict:
        peer = uuid4().hex
        self.shadows[peer] = ServerShadow(self.text)
        return {"peer": peer, "text": self.text}

    def sync(self, peer: str, request: dict) -> dict:
        shadow = self.shadows[peer]
        # Cùng một yêu cầu đang chờ có thể được gửi lại nếu mất phản hồi.
        if shadow.last_reply is not None and request == shadow.last_request:
            return shadow.last_reply
        if request["version"] != shadow.version or request["base"] != checksum(shadow.text):
            raise ValueError("Phiên bản hoặc checksum của shadow không khớp.")

        delta = request["delta"]
        proposed = dmp.diff_text2(dmp.diff_fromDelta(shadow.text, delta))
        merged, missed = patch_live(shadow.text, delta, self.text)
        reply = {
            "version": shadow.version + 1,
            "base": checksum(merged),
            "delta": delta_between(proposed, merged),
            "missed": missed,
        }
        self.text = shadow.text = merged
        shadow.version = reply["version"]
        shadow.last_request, shadow.last_reply = request.copy(), reply
        return reply
