from __future__ import annotations

import json
from collections.abc import Callable
from logging import Logger

from anyio import Event, fail_after
from jupyter_server.services.contents.manager import ContentsManager
from jupyter_ydoc import YNotebook
from pycrdt import (
    YMessageType,
    YSyncMessageType,
    create_sync_message,
    create_update_message,
    handle_sync_message,
)

from .handlers import EMPTY_SYNC_REPLY, INITIALIZATION_TIMEOUT, Room, RoomConnection


class NotebookPeer:
    """A Yjs notebook connected directly to the room relay."""

    def __init__(
        self, rooms: dict[tuple[str, ...], Room], room_key: tuple[str, ...],
        contents_manager: ContentsManager, settings: dict, log: Logger,
    ):
        if len(room_key) != 3 or room_key[:2] != ("json", "notebook"):
            raise ValueError("The execution peer requires a notebook room")
        self.notebook = YNotebook()
        self._ready = Event()
        self._initialization: dict | None = None
        self._log = log
        self.connection = RoomConnection(
            rooms, room_key, contents_manager, settings, log,
            self._receive, self._on_close,
        )

    async def open(self):
        """Join the room and wait for an initial notebook state."""
        try:
            with fail_after(INITIALIZATION_TIMEOUT):
                await self.connection.open()
                if self._initialization is not None:
                    await self.connection.on_message("initialized")
                elif not self.connection.closed:
                    await self.connection.on_message(create_sync_message(self.notebook.ydoc))
                await self._ready.wait()
                if self.connection.closed:
                    raise ConnectionError("The notebook room closed before synchronization")
        except BaseException:
            self.close()
            raise

    def close(self):
        self.connection.close(1000, "Notebook peer disconnected")

    def _on_close(self, code: int, reason: str):
        self._ready.set()

    async def _receive(self, message: str | bytes):
        if isinstance(message, str):
            control = json.loads(message)
            if control["type"] == "initialize":
                self._initialization = control
            elif control["type"] == "rename" and control.get("publish"):
                await self.update(lambda notebook: setattr(notebook, "path", control["path"]))
            return

        if self._initialization is not None and message == EMPTY_SYNC_REPLY:
            control = self._initialization
            self._initialization = None
            await self.notebook.aset(control["content"])
            self.notebook.path = control["path"]
            self._ready.set()
            return

        if len(message) < 2 or message[0] != YMessageType.SYNC:
            return
        try:
            reply = handle_sync_message(message[1:], self.notebook.ydoc)
        except (IndexError, ValueError, RuntimeError):
            self._log.warning("Ignoring malformed notebook synchronization message")
            return
        if reply is not None:
            await self.connection.on_message(reply)
        elif message[1] == YSyncMessageType.SYNC_STEP2:
            self._ready.set()

    async def update(self, mutate: Callable[[YNotebook], None]):
        """Apply and publish one local notebook transaction."""
        if not self._ready.is_set() or self.connection.closed:
            raise ConnectionError("The notebook peer is not connected")
        doc = self.notebook.ydoc
        updates = []
        subscription = doc.observe(lambda event: updates.append(event.update))
        try:
            with doc.transaction():
                mutate(self.notebook)
        finally:
            doc.unobserve(subscription)
        for update in updates:
            await self.connection.on_message(create_update_message(update))
