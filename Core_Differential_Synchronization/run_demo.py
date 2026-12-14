"""Chạy giao diện và máy chủ Differential Synchronization trên localhost."""

import argparse
import asyncio
from collections import deque
from contextlib import AsyncExitStack, suppress
from errno import EADDRINUSE
from importlib.resources import files
import json
from pathlib import Path
import sys

from aiohttp import ClientError, ClientSession, ClientTimeout, WSMsgType, web

HERE = Path(__file__).resolve().parent

if not __package__:
    # VS Code Run Python File chạy file trực tiếp thay vì dùng python -m.
    sys.path.insert(0, str(HERE.parent))

from Core_Differential_Synchronization.engine import DiffSyncClient, DiffSyncRoom, changes_text
from Network.relay_server import generate_room_code


DEFAULT_PORT = 8091
DEFAULT_SYNC_PORT = 8790


class PortInUse(RuntimeError):
    pass


def create_sync_app() -> web.Application:
    rooms: dict[str, DiffSyncRoom] = {}

    async def create_room(request):
        code = generate_room_code()
        while code in rooms:
            code = generate_room_code()
        rooms[code] = DiffSyncRoom()
        return web.json_response({"room_id": code})

    def get_room(request):
        room = rooms.get(request.match_info["room"])
        if room is None:
            raise web.HTTPNotFound(text="Không tìm thấy phòng.")
        return room

    async def join_room(request):
        return web.json_response(get_room(request).join())

    async def exchange(request):
        room = get_room(request)
        peer = request.match_info["peer"]
        if peer not in room.shadows:
            raise web.HTTPNotFound(text="Không tìm thấy phiên đồng bộ.")
        packet = await request.json()
        try:
            reply = room.sync(peer, packet)
        except (KeyError, ValueError, TypeError) as error:
            raise web.HTTPBadRequest(text=str(error)) from error
        return web.json_response(reply)

    app = web.Application()
    app.router.add_post("/rooms", create_room)
    app.router.add_post("/rooms/{room}/join", join_room)
    app.router.add_post("/rooms/{room}/sync/{peer}", exchange)
    return app


class EditorSession:
    def __init__(self, ws: web.WebSocketResponse, http: ClientSession, sync_url: str, site_id: str):
        self.ws = ws
        self.http = http
        self.sync_url = sync_url
        self.name = site_id
        self.room = ""
        self.peer = ""
        self.client: DiffSyncClient | None = None
        self.offline = self.online = False
        self.delay_ms = 0
        self.edit_id = 0
        self.logs = deque(maxlen=30)

    def log(self, direction, summary, payload=None):
        self.logs.append({"direction": direction, "summary": summary, "payload": payload})

    async def send_state(self, kind="editor_state"):
        client = self.client
        await self.ws.send_json({
            "type": kind, "site_id": self.name, "room_id": self.room,
            "text": client.text if client else "", "shadow": client.shadow if client else "",
            "version": client.version if client else 0, "edit_id": self.edit_id,
            "online": self.online and not self.offline, "is_offline_mode": self.offline,
            "delay_ms": self.delay_ms,
            "pending_count": int(client.has_unsynced_edits()) if client else 0,
            "logs": list(self.logs),
        })

    async def post(self, path, packet=None):
        async with self.http.post(f"{self.sync_url}{path}", json=packet) as response:
            response.raise_for_status()
            return await response.json()

    async def handle(self, msg):
        kind = msg.get("type")
        if kind in ("create_room", "join_room"):
            try:
                if kind == "create_room":
                    code = (await self.post("/rooms"))["room_id"]
                else:
                    code = str(msg.get("room_id", "")).strip().lower()
                    if not code or any(char not in "abcdefghijklmnopqrstuvwxyz0123456789-" for char in code):
                        await self.ws.send_json({"type": "room_error", "message": "Mã phòng không hợp lệ."})
                        return
                joined = await self.post(f"/rooms/{code}/join")
            except (ClientError, TimeoutError):
                await self.ws.send_json({"type": "room_error", "message": "Không tìm thấy phòng hoặc máy chủ chưa sẵn sàng."})
                return
            self.name = str(msg.get("site_id", "")).strip() or self.name
            self.room, self.peer = code, joined["peer"]
            self.client = DiffSyncClient(joined["text"])
            self.offline, self.online, self.edit_id = False, True, 0
            self.logs.clear()
            self.log("SYS", "Đã nhận văn bản và shadow ban đầu.")
            await self.send_state("full_state")
        elif kind == "leave_room":
            self.room = self.peer = ""
            self.client = None
            await self.send_state("full_state")
        elif self.client is not None:
            if kind == "edit" and msg["edit_id"] > self.edit_id:
                missed = self.client.edit(msg["before"], msg["text"])
                self.edit_id = msg["edit_id"]
                if missed:
                    self.log("SYS", f"Bỏ qua {missed} phần sửa cục bộ do ngữ cảnh thay đổi.")
            elif kind == "toggle_offline":
                self.offline = bool(msg["offline"])
                self.online = False
                self.log("SYS", "Đang sửa ngoại tuyến." if self.offline else "Đang tiếp tục đồng bộ.")
            elif kind == "set_delay":
                self.delay_ms = max(0, min(2000, int(msg["delay_ms"])))
            await self.send_state()

    async def sync_loop(self):
        while not self.ws.closed:
            await asyncio.sleep(0.35)
            client = self.client
            if client is None or self.offline:
                continue
            delay = self.delay_ms / 2000
            path = f"/rooms/{self.room}/sync/{self.peer}"
            packet = client.request()
            await asyncio.sleep(delay)
            if self.client is not client or self.offline:
                continue
            try:
                reply = await self.post(path, packet)
                await asyncio.sleep(delay)
                if self.client is not client or self.offline:
                    continue
                missed = client.receive(reply)
            except (ClientError, TimeoutError, ValueError) as error:
                if self.client is client and self.online:
                    self.online = False
                    self.log("SYS", f"Tạm mất kết nối, giữ gói để gửi lại ({type(error).__name__}).")
                    await self.send_state()
                continue
            sent_changes = changes_text(packet["delta"])
            received_changes = changes_text(reply["delta"])
            if sent_changes:
                self.log("OUT", f"Gửi diff từ shadow v{packet['version']}", packet)
            if received_changes or reply["missed"]:
                self.log("IN", f"Nhận diff cho shadow v{reply['version']}", reply)
            if reply["missed"] or missed:
                self.log("SYS", f"Bỏ qua patch do lệch ngữ cảnh. Máy chủ: {reply['missed']}, máy khách: {missed}.")
            changed = sent_changes or received_changes or missed or not self.online
            self.online = True
            if changed:
                await self.send_state()


def create_editor_app(sync_url: str, site_id: str = "Alice") -> web.Application:
    runtime = Path(str(files("brython").joinpath("data")))

    async def index(request):
        return web.FileResponse(HERE / "index.html")

    async def browser_script(request):
        filename = request.match_info["filename"]
        directory = HERE if filename == "ui.py" else runtime
        return web.FileResponse(directory / filename)

    async def websocket(request):
        ws = web.WebSocketResponse(heartbeat=25)
        await ws.prepare(request)
        async with ClientSession(timeout=ClientTimeout(total=5)) as http:
            editor = EditorSession(ws, http, sync_url, site_id)
            worker = asyncio.create_task(editor.sync_loop())
            try:
                await editor.send_state("full_state")
                async for msg in ws:
                    if msg.type == WSMsgType.TEXT:
                        try:
                            await editor.handle(json.loads(msg.data))
                        except (ValueError, TypeError, KeyError, AttributeError):
                            await ws.send_json({"type": "room_error", "message": "Dữ liệu giao diện không hợp lệ."})
            finally:
                worker.cancel()
                with suppress(asyncio.CancelledError, ConnectionResetError):
                    await worker
        return ws

    app = web.Application()
    app.router.add_get("/", index)
    app.router.add_get(r"/{filename:ui\.py|brython(?:_stdlib)?\.js}", browser_script)
    app.router.add_get("/ui_ws", websocket)
    return app


def print_editor_links(alice_port: int, bob_port: int) -> None:
    separator = "=" * 65
    print(f"\n{separator}")
    print("  HỆ THỐNG DEMO DIFFSYNC ĐÃ SẴN SÀNG! MỞ CÁC ĐƯỜNG DẪN SAU TRÊN TRÌNH DUYỆT:")
    for name, port in (("Alice", alice_port), ("Bob", bob_port)):
        print(f"    -> Máy {name:<8}: http://127.0.0.1:{port}")
    print(separator)


async def existing_editor(port: int, site_id: str) -> bool:
    try:
        async with asyncio.timeout(2), ClientSession() as http:
            async with http.ws_connect(f"http://127.0.0.1:{port}/ui_ws") as socket:
                state = await socket.receive_json()
                return (
                    isinstance(state, dict)
                    and state.get("type") == "full_state"
                    and state.get("site_id") == site_id
                    and isinstance(state.get("shadow"), str)
                    and isinstance(state.get("version"), int)
                )
    except (ClientError, TimeoutError, ValueError):
        return False


async def existing_sync_server(sync_url: str) -> bool:
    try:
        async with ClientSession(timeout=ClientTimeout(total=2)) as http:
            # Mã kiểm tra nằm ngoài định dạng mã phòng, nên yêu cầu không tạo phiên trong phòng nào.
            async with http.post(f"{sync_url}/rooms/_probe_/join") as response:
                return response.status == 404 and await response.text() == "Không tìm thấy phòng."
    except (ClientError, TimeoutError):
        return False


async def start_listener(stack: AsyncExitStack, app: web.Application, port: int) -> None:
    runner = web.AppRunner(app, shutdown_timeout=2)
    await runner.setup()
    stack.push_async_callback(runner.cleanup)
    try:
        await web.TCPSite(runner, "127.0.0.1", port).start()
    except OSError as error:
        if error.errno not in (EADDRINUSE, 10048):
            raise
        raise PortInUse(f"Cổng {port} đang được sử dụng.") from error


async def serve(port: int, sync_port: int, bob_port: int) -> None:
    async with AsyncExitStack() as stack:
        await start_listener(stack, create_sync_app(), sync_port)
        sync_url = f"http://127.0.0.1:{sync_port}"
        await start_listener(stack, create_editor_app(sync_url, "Alice"), port)
        await start_listener(stack, create_editor_app(sync_url, "Bob"), bob_port)
        print_editor_links(port, bob_port)
        print("  Nhấn Ctrl + C tại cửa sổ này để dừng demo DiffSync.\n")
        await asyncio.Event().wait()


async def run_demo(port: int, sync_port: int, bob_port: int) -> None:
    try:
        await serve(port, sync_port, bob_port)
    except PortInUse:
        alice_ready, bob_ready = await asyncio.gather(
            existing_editor(port, "Alice"), existing_editor(bob_port, "Bob")
        )
        sync_url = f"http://127.0.0.1:{sync_port}"
        if not alice_ready or not await existing_sync_server(sync_url):
            raise
        if bob_ready:
            print("Demo Differential Synchronization đã chạy. Mở các địa chỉ sau để dùng tiếp.")
            print_editor_links(port, bob_port)
        else:
            async with AsyncExitStack() as stack:
                await start_listener(stack, create_editor_app(sync_url, "Bob"), bob_port)
                print("Đã mở máy Bob và kết nối với phiên DiffSync hiện có.")
                print_editor_links(port, bob_port)
                print("  Nhấn Ctrl + C tại cửa sổ này để dừng máy Bob.\n")
                await asyncio.Event().wait()


def main():
    parser = argparse.ArgumentParser(description="Demo Differential Synchronization")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help="Cổng Alice")
    parser.add_argument("--bob-port", type=int, help="Cổng Bob, mặc định là cổng Alice + 1")
    parser.add_argument("--sync-port", type=int, default=DEFAULT_SYNC_PORT, help="Cổng máy chủ đồng bộ")
    args = parser.parse_args()
    bob_port = args.bob_port if args.bob_port is not None else args.port + 1
    ports = {args.port, bob_port, args.sync_port}
    if len(ports) != 3 or not all(1 <= port <= 65535 for port in ports):
        parser.error("Chọn ba cổng khác nhau trong khoảng 1 đến 65535.")
    try:
        asyncio.run(run_demo(args.port, args.sync_port, bob_port))
    except PortInUse as error:
        parser.exit(1, f"{error} Giải phóng cổng này để chạy DiffSync ở địa chỉ đã chọn.\n")
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
