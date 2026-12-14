"""Giao diện DiffSync chạy trong trình duyệt bằng Brython."""

import json

from browser import document, websocket, window


def utf16_length(text):
    return len(text) + sum(ord(char) > 0xFFFF for char in text)


def character_offset(text, units):
    for index, char in enumerate(text):
        if units <= 0:
            return index
        units -= 2 if ord(char) > 0xFFFF else 1
    return len(text)


def changed_range(before, after):
    start = 0
    while start < min(len(before), len(after)) and before[start] == after[start]:
        start += 1
    old_end, new_end = len(before), len(after)
    while old_end > start and new_end > start and before[old_end - 1] == after[new_end - 1]:
        old_end -= 1
        new_end -= 1
    return start, old_end, new_end


def append_log(container, log):
    row = document.createElement("div")
    row.className = "log-item"
    head = document.createElement("div")
    head.className = "log-head"
    direction = document.createElement("span")
    direction.className = f"dir-{log['direction']}"
    direction.textContent = f"[{log['direction']}] {log['summary']}"
    head.appendChild(direction)
    row.appendChild(head)
    if log["payload"] is not None:
        body = document.createElement("div")
        body.className = "log-json"
        body.textContent = json.dumps(log["payload"], ensure_ascii=False)
        row.appendChild(body)
    container.prepend(row)


class EditorUI:
    def __init__(self):
        self.editor = document["editor"]
        self.room = ""
        self.last_text = ""
        self.edit_id = 0
        self.offline = False
        self.ready = False
        self.logs = None
        self.socket = None

        params = window.URLSearchParams.new(window.location.search)
        document["displayNameInput"].value = params.get("user") or ""
        document["roomCodeInput"].value = params.get("room") or ""

        storage = window.localStorage
        self.apply_theme(storage.getItem("diffsync_theme") or "dark")
        self.apply_lab_mode(storage.getItem("diffsync_lab_mode") == "1")

        actions = {
            "createRoomBtn": self.create_room,
            "joinRoomBtn": self.join_room,
            "copyRoomBtn": self.copy_room,
            "menuLeaveBtn": self.leave_room,
            "toggleOfflineBtn": self.toggle_offline,
            "lobbyThemeBtn": self.toggle_theme,
            "menuThemeBtn": self.toggle_theme,
            "menuLabBtn": self.toggle_lab,
            "labEdgeBtn": lambda event: self.apply_lab_mode(True),
            "closeLabBtn": lambda event: self.apply_lab_mode(False),
            "settingsBtn": self.toggle_settings,
        }
        for name, action in actions.items():
            document[name].bind("click", action)
        for button in document.select(".tab-btn"):
            button.bind("click", self.select_tab)
        document.bind("click", self.close_settings)
        document["roomCodeInput"].bind("keydown", self.room_keydown)
        document["delaySelect"].bind("change", self.change_delay)
        self.editor.bind("input", self.on_input)
        self.editor.bind("keydown", self.editor_keydown)
        self.editor.bind("click", self.update_cursor)
        self.editor.bind("keyup", self.update_cursor)

        location = window.location
        if location.protocol in ("http:", "https:") and websocket.supported:
            document["connectionState"].textContent = "Đang kết nối máy chủ Differential Synchronization…"
            document["connectionHelp"].hidden = True
            protocol = "wss" if location.protocol == "https:" else "ws"
            self.socket = websocket.WebSocket(f"{protocol}://{location.host}/ui_ws")
            self.socket.bind("message", self.on_message)
            self.socket.bind("close", self.on_close)
        else:
            self.connection_ready(False, "Đồng bộ cần kết nối với máy chủ DiffSync.")

    def apply_theme(self, theme):
        document.documentElement.setAttribute("data-theme", theme)
        window.localStorage.setItem("diffsync_theme", theme)
        light = theme == "light"
        document["themeSwitch"].classList.toggle("on", light)
        document["menuThemeIcon"].textContent = "☀️" if light else "🌙"
        document["lobbyThemeBtn"].textContent = "☀️ Sáng" if light else "🌙 Tối"

    def toggle_theme(self, event):
        theme = document.documentElement.getAttribute("data-theme")
        self.apply_theme("dark" if theme == "light" else "light")

    def apply_lab_mode(self, enabled):
        document.body.classList.toggle("lab-mode", enabled)
        document["labSwitch"].classList.toggle("on", enabled)
        window.localStorage.setItem("diffsync_lab_mode", "1" if enabled else "0")

    def toggle_lab(self, event):
        self.apply_lab_mode(not document.body.classList.contains("lab-mode"))

    def toggle_settings(self, event):
        event.stopPropagation()
        document["settingsMenu"].classList.toggle("open")

    def close_settings(self, event):
        menu = document["settingsMenu"]
        if not menu.contains(event.target):
            menu.classList.remove("open")

    def select_tab(self, event):
        selected = event.currentTarget
        for node in document.select(".tab-btn, .tab-content"):
            node.classList.remove("active")
        selected.classList.add("active")
        document[selected.getAttribute("data-tab")].classList.add("active")

    def connection_ready(self, ready, message=""):
        self.ready = ready
        document["createRoomBtn"].disabled = not ready
        document["joinRoomBtn"].disabled = not ready
        document["connectionState"].hidden = ready
        document["connectionState"].textContent = message
        document["connectionHelp"].hidden = ready

    def on_close(self, event=None):
        self.connection_ready(False, "Mất kết nối với máy chủ DiffSync.")
        document["statusPill"].className = "status-pill offline"
        document["statusText"].textContent = "Mất kết nối giao diện · Tải lại trang"
        document["toggleOfflineBtn"].disabled = True

    def send(self, kind, **fields):
        if self.ready:
            self.socket.send(json.dumps({"type": kind, **fields}, ensure_ascii=False))
        return self.ready

    def on_message(self, event):
        msg = json.loads(event.data)
        kind = msg.get("type")
        if kind == "full_state":
            if not isinstance(msg.get("shadow"), str):
                self.connection_ready(False, "Địa chỉ hiện tại chưa kết nối với máy chủ DiffSync.")
                return
            self.connection_ready(True)
            self.show_room(msg)
        elif kind == "editor_state" and msg["room_id"] == self.room:
            if msg["edit_id"] == self.edit_id:
                self.apply_synced_text(msg["text"])
            self.show_sync_state(msg)
        elif kind == "room_error":
            self.show_error(msg["message"])

    def show_room(self, msg):
        self.room = msg["room_id"]
        document["lobbyView"].style.display = "none" if self.room else "flex"
        document["workspaceView"].style.display = "flex" if self.room else "none"
        document["settingsMenu"].classList.remove("open")
        site_id = msg["site_id"]
        if not self.room:
            if site_id and not document["displayNameInput"].value:
                document["displayNameInput"].value = site_id
            document.title = "DiffSync Editor - Chọn phòng"
            return

        document["lobbyError"].style.display = "none"
        document["roomCodeText"].textContent = self.room
        document["siteBadge"].textContent = f"Client: {site_id}"
        document.title = f"DiffSync [{self.room}] - {site_id}"
        self.editor.value = self.last_text = msg["text"]
        self.edit_id = msg["edit_id"]
        self.update_cursor()
        self.show_sync_state(msg)

    def show_error(self, message):
        banner = document["lobbyError"]
        banner.textContent = message
        banner.style.display = "block"

    def create_room(self, event):
        self.send("create_room", site_id=document["displayNameInput"].value.strip())

    def join_room(self, event):
        room = document["roomCodeInput"].value.strip()
        document["lobbyError"].style.display = "none"
        if not room:
            self.show_error("Vui lòng nhập mã phòng!")
            return
        self.send("join_room", room_id=room, site_id=document["displayNameInput"].value.strip())

    def room_keydown(self, event):
        if event.key == "Enter" and self.ready:
            self.join_room(event)

    def leave_room(self, event):
        self.send("leave_room")

    def copy_room(self, event):
        if not self.room:
            return
        button = document["copyRoomBtn"]

        def copied(result=None):
            button.textContent = "Đã chép!"
            window.setTimeout(lambda: setattr(button, "textContent", "Sao chép"), 1500)

        def fallback(error=None):
            button.textContent = self.room

        try:
            window.navigator.clipboard.writeText(self.room).then(copied, fallback)
        except (AttributeError, TypeError):
            fallback()

    def toggle_offline(self, event):
        self.send("toggle_offline", offline=not self.offline)

    def change_delay(self, event):
        self.send("set_delay", delay_ms=int(event.target.value))

    def show_sync_state(self, msg):
        document["delaySelect"].value = str(msg["delay_ms"])
        self.offline = msg["is_offline_mode"]
        offline_button = document["toggleOfflineBtn"]
        offline_button.textContent = "Kết nối lại & Đồng bộ (Reconnect)" if self.offline else "Ngắt mạng (Offline)"
        offline_button.className = "ctrl-btn btn-success" if self.offline else "ctrl-btn btn-danger"
        online = msg["online"]
        document["statusPill"].className = "status-pill online" if online else "status-pill offline"
        document["statusText"].textContent = (
            "ONLINE (Đồng bộ)" if online else "OFFLINE (Cô lập cục bộ)" if self.offline else "Mất kết nối máy chủ"
        )
        badge = document["pendingBadge"]
        badge.style.display = "inline" if msg["pending_count"] else "none"
        badge.textContent = "⏳ Có thay đổi chưa đồng bộ"
        shadow = msg["shadow"]
        document["shadowText"].textContent = shadow
        document["shadowVersion"].textContent = str(msg["version"])
        document["shadowLength"].textContent = str(len(shadow))

        if self.logs != msg["logs"]:
            self.logs = msg["logs"]
            container = document["logsContainer"]
            container.replaceChildren()
            for log in self.logs:
                append_log(container, log)

    def update_cursor(self, event=None):
        text = self.editor.value
        pos = character_offset(text, self.editor.selectionStart)
        document["cursorInfo"].textContent = f"Độ dài: {len(text)} ký tự | Con trỏ: {pos}"

    def on_input(self, event=None):
        text = self.editor.value
        if text != self.last_text:
            if self.send("edit", before=self.last_text, text=text, edit_id=self.edit_id + 1):
                self.last_text = text
                self.edit_id += 1
        self.update_cursor()

    def editor_keydown(self, event):
        if event.key == "Tab":
            event.preventDefault()
            self.editor.setRangeText("    ", self.editor.selectionStart, self.editor.selectionEnd, "end")
            self.on_input()

    def apply_synced_text(self, text):
        before = self.editor.value
        if before == text:
            return
        start, old_end, new_end = changed_range(before, text)

        def translate(units):
            position = character_offset(before, units)
            if position >= old_end:
                position += new_end - old_end
            elif position >= start:
                position = new_end
            return utf16_length(text[:position])

        start_units = translate(self.editor.selectionStart)
        end_units = translate(self.editor.selectionEnd)
        self.editor.value = self.last_text = text
        self.editor.setSelectionRange(start_units, end_units)
        self.update_cursor()


EditorUI()
