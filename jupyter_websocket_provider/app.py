from pathlib import Path
from uuid import uuid4

from anyio import Event, create_task_group, current_time, sleep_forever, to_thread
from jupyter_core.utils import ensure_async
from jupyter_server.extension.application import ExtensionApp
from jupyter_server.services.contents.filemanager import FileContentsManager
from traitlets import Float
from watchfiles import Change, awatch

from .execution_api import ExecutionHandler, ExecutionService
from .handlers import (
    CollaborationWebSocketHandler,
    DocumentSaveHandler,
    DocumentSessionHandler,
    delete_rooms,
    disk_lock,
    read_disk_hash,
    read_file_identity,
    rename_rooms,
    retire_changed_rooms,
)

MOVE_EVENT_GRACE = 1.0


class WebSocketProviderExtension(ExtensionApp):
    name = "jupyter_websocket_provider"
    app_name = "Jupyter WebSocket Provider"
    execution_sequence_timeout = Float(
        10.0, min=0.0, config=True, help="Seconds to wait for a missing execution sequence."
    )

    def initialize_handlers(self):
        self.rooms = {}
        self.execution_service = ExecutionService(self)
        options = {"rooms": self.rooms}
        self.tasks_stopped = Event()
        settings = self.serverapp.web_app.settings
        settings["websocket_provider_tasks_ready"] = Event()
        settings["websocket_provider_session"] = uuid4().hex
        self.handlers.extend([
            (r"/api/collaboration/session/(.+)", DocumentSessionHandler, options),
            (r"/api/collaboration/room/(.+)", CollaborationWebSocketHandler, options),
            (r"/api/collaboration/save/(.+)", DocumentSaveHandler, options),
            (r"/api/kernels/([^/]+)/execute", ExecutionHandler, {"service": self.execution_service}),
        ])

    def notebook_execution(self, room_key: tuple[str, ...], kernel_id: str | None = None):
        """Create an execution attachment for a reserved or active notebook room."""
        from .execution import attach_execution
        from .notebook_peer import NotebookPeer

        room = self.rooms.get(room_key)
        if room is None or room.path is None:
            raise KeyError("Notebook room no longer exists")
        server = self.serverapp
        peer = NotebookPeer(
            self.rooms, room_key, server.contents_manager, server.web_app.settings, self.log,
        )
        return attach_execution(server, peer, room.path, kernel_id)

    async def _start_jupyter_server_extension(self, serverapp):
        settings = serverapp.web_app.settings
        manager = serverapp.contents_manager
        logger = manager.event_logger
        logger.add_listener(
            schema_id=manager.event_schema_id, listener=self._on_contents_event, modified=False
        )
        try:
            async with create_task_group() as group:
                settings["websocket_provider_task_group"] = group
                settings["websocket_provider_tasks_ready"].set()
                if isinstance(manager, FileContentsManager):
                    group.start_soon(self._watch_local_changes, manager)
                await sleep_forever()
        finally:
            logger.remove_listener(schema_id=manager.event_schema_id, listener=self._on_contents_event)
            settings.pop("websocket_provider_task_group", None)
            self.tasks_stopped.set()

    async def _on_contents_event(self, logger, schema_id, data):
        if data["action"] == "delete":
            delete_rooms(self.rooms, data["path"])
        elif data["action"] == "rename" and data["source_path"] != data["path"]:
            await rename_rooms(
                self.rooms, data["source_path"], data["path"],
            )

    async def _watch_local_changes(self, manager: FileContentsManager):
        try:
            root = Path(manager.root_dir).resolve()
            recent_paths: dict[str, float] = {}
            missing_paths: dict[str, float] = {}
            async for changes in awatch(
                root, watch_filter=None, ignore_permission_denied=True,
                rust_timeout=500, yield_on_timeout=True,
            ):
                now = current_time()
                changed = set()
                added_or_removed = set()
                for change, path in changes:
                    try:
                        relative_path = Path(path).relative_to(root).as_posix()
                    except ValueError:
                        continue
                    changed.add(relative_path)
                    recent_paths[relative_path] = now + 2 * MOVE_EVENT_GRACE
                    if change in {Change.added, Change.deleted}:
                        added_or_removed.add(relative_path)
                recent_paths = {
                    path: deadline for path, deadline in recent_paths.items() if deadline >= now
                }

                paths = {
                    room.path for room in self.rooms.values()
                    if room.path is not None
                    and (room.path in missing_paths or room.path in changed or any(
                        parent.as_posix() in added_or_removed for parent in Path(room.path).parents
                    ))
                }
                missing_paths = {
                    path: deadline for path, deadline in missing_paths.items() if path in paths
                }
                for path in paths:
                    try:
                        async with disk_lock(self.serverapp.web_app.settings, path):
                            if await ensure_async(manager.file_exists(path)):
                                missing_paths.pop(path, None)
                                current_hash = await read_disk_hash(manager, path)
                                retire_changed_rooms(self.rooms, path, current_hash)
                                identity = await read_file_identity(root, path)
                                for room in self.rooms.values():
                                    if room.path == path:
                                        room.file_identity = identity
                            else:
                                # Some backends deliver the two sides of a move in separate batches.
                                deadline = missing_paths.setdefault(path, now + MOVE_EVENT_GRACE)
                                candidates = set(recent_paths)
                                if now >= deadline:
                                    candidates.update(await to_thread.run_sync(
                                        self._nearby_paths, root, path
                                    ))
                                destination = await self._find_external_move(manager, root, path, candidates)
                                if destination is None:
                                    if now >= deadline:
                                        delete_rooms(self.rooms, path)
                                        missing_paths.pop(path, None)
                                else:
                                    missing_paths.pop(path, None)
                                    current_hash = await read_disk_hash(manager, destination)
                                    await rename_rooms(self.rooms, path, destination, external=True)
                                    retire_changed_rooms(self.rooms, destination, current_hash)
                    except Exception:
                        self.log.warning("Could not check disk changes for %r", path, exc_info=True)
        except Exception:
            self.log.warning("Could not watch the local contents directory", exc_info=True)

    @staticmethod
    def _nearby_paths(root: Path, path: str) -> set[str]:
        candidates = set()
        for parent in Path(path).parents:
            try:
                candidates.update(
                    child.relative_to(root).as_posix() for child in (root / parent).iterdir()
                )
            except OSError:
                continue
        return candidates

    async def _find_external_move(
        self, manager: FileContentsManager, root: Path, path: str, candidates: set[str]
    ) -> str | None:
        identities = {
            room.file_identity for room in self.rooms.values()
            if room.path == path and room.file_identity is not None
        }
        if len(identities) != 1:
            return None
        identity = next(iter(identities))
        destinations = []
        for candidate in candidates - {path}:
            try:
                candidate_identity = await read_file_identity(root, candidate)
            except OSError:
                continue
            if candidate_identity != identity:
                continue
            if not manager.allow_hidden and await ensure_async(manager.is_hidden(candidate)):
                continue
            if await ensure_async(manager.file_exists(candidate)):
                destinations.append(candidate)
        return destinations[0] if len(destinations) == 1 else None

    async def stop_extension(self):
        group = self.serverapp.web_app.settings.get("websocket_provider_task_group")
        if group is not None:
            group.cancel_scope.cancel()
            await self.tasks_stopped.wait()
