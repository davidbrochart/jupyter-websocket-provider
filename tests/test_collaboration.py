import json
from inspect import unwrap
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote
from uuid import UUID

import pytest
from anyio import CancelScope, Event, create_task_group, fail_after, sleep
from jupyter_server.services.contents.filemanager import AsyncFileContentsManager
from tornado.httpclient import AsyncHTTPClient
from tornado.httpserver import HTTPServer
from tornado.netutil import bind_sockets
from tornado.web import Application
from tornado.websocket import websocket_connect
from watchfiles import Change, awatch

from jupyter_websocket_provider import WebSocketProviderExtension
from jupyter_websocket_provider.execution_api import ExecutionHandler
from jupyter_websocket_provider.handlers import (
    DOCUMENT_CHANGED_CODE,
    DOCUMENT_DELETED_CODE,
    EMPTY_SYNC_REPLY,
    CollaborationWebSocketHandler,
    DocumentSaveHandler,
    DocumentSessionHandler,
    RoomConnection,
)


class LocalRequest:
    """Skip Jupyter's authentication setup in the localhost test app."""

    def prepare(self):
        pass


class Session(LocalRequest, DocumentSessionHandler):
    put = unwrap(DocumentSessionHandler.put)


class Save(LocalRequest, DocumentSaveHandler):
    put = unwrap(DocumentSaveHandler.put)


class Execute(LocalRequest, ExecutionHandler):
    post = unwrap(ExecutionHandler.post)


class Socket(LocalRequest, CollaborationWebSocketHandler):
    get = unwrap(CollaborationWebSocketHandler.get)


class CollaborationServer:
    path = "folder/a b.txt"

    def __init__(self, root):
        self.root = root
        self.file = self.root / self.path
        self.file.parent.mkdir()
        self.file.write_text("hello", encoding="utf-8")
        self.sockets = []
        self.watcher_ready = Event()
        self.watcher_batch_processed = Event()
        self.hide_move_destination = False

        manager = AsyncFileContentsManager(root_dir=str(self.root))
        app = Application(contents_manager=manager, ws_ping_interval=0)
        self.serverapp = SimpleNamespace(web_app=app, contents_manager=manager)
        self.extension = WebSocketProviderExtension(serverapp=self.serverapp)
        self.extension.initialize_handlers()

        handlers = {
            DocumentSessionHandler: Session,
            DocumentSaveHandler: Save,
            CollaborationWebSocketHandler: Socket,
            ExecutionHandler: Execute,
        }
        app.add_handlers(r".*", [
            (route, handlers[handler], options)
            for route, handler, options in self.extension.handlers
        ])
        self.http_server = HTTPServer(app)
        sockets = bind_sockets(0, address="127.0.0.1")
        self.http_server.add_sockets(sockets)
        self.base_url = f"http://127.0.0.1:{sockets[0].getsockname()[1]}"
        self.http_client = AsyncHTTPClient(force_instance=True)

    async def watch(self, root, **options):
        options.update(yield_on_timeout=True, rust_timeout=50)
        async for changes in awatch(root, **options):
            self.watcher_ready.set()
            if self.hide_move_destination:
                changes = {
                    (change, path) for change, path in changes
                    if not (Path(path).name == "renamed.txt" and change != Change.deleted)
                }
            yield changes
            if changes:
                self.watcher_batch_processed.set()

    async def close(self):
        for socket in self.sockets:
            socket.close()
        self.http_client.close()
        self.http_server.stop()
        await self.extension.stop_extension()
        await self.http_server.close_all_connections()
        if hasattr(self.serverapp, "session_manager"):
            self.serverapp.session_manager.close()

    async def session(self, path=None, file_type="file"):
        response = await self.http_client.fetch(
            f"{self.base_url}/api/collaboration/session/{quote(path or self.path, safe='')}",
            method="PUT",
            body=json.dumps({
                "type": file_type, "format": "json" if file_type == "notebook" else "text",
            }),
        )
        return json.loads(response.body)["fileId"]

    async def connect(self, file_id, file_type="file"):
        file_format = "json" if file_type == "notebook" else "text"
        url = f"{self.base_url}/api/collaboration/room/{file_format}:{file_type}:{file_id}"
        socket = await websocket_connect(url.replace("http://", "ws://", 1))
        self.sockets.append(socket)
        return socket

    async def initialize_room(self):
        file_id = await self.session()
        socket = await self.connect(file_id)
        message = json.loads(await socket.read_message())
        assert message["type"] == "initialize"
        assert message["content"] == "hello"
        await self.acknowledge_initialization(socket)
        return file_id, socket

    async def acknowledge_initialization(self, socket):
        await socket.write_message("initialized")
        assert await socket.read_message() == EMPTY_SYNC_REPLY

    async def save(self, file_id, path=None, *, content="edited", recover=False, file_type="file"):
        room = quote(f"text:{file_type}:{file_id}", safe="")
        return await self.http_client.fetch(
            f"{self.base_url}/api/collaboration/save/{room}",
            method="PUT",
            body=json.dumps({"path": path or self.path, "content": content, "recover": recover}),
            raise_error=False,
        )


pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def collaboration(tmp_path, monkeypatch):
    server = CollaborationServer(tmp_path)
    monkeypatch.setattr("jupyter_websocket_provider.app.awatch", server.watch)
    async with create_task_group() as tasks:
        tasks.start_soon(server.extension._start_jupyter_server_extension, server.serverapp)
        try:
            with fail_after(30):
                yield server
        finally:
            with CancelScope(shield=True):
                await server.close()


async def test_room_id_expires_after_last_client_leaves(collaboration):
    file_id, first = await collaboration.initialize_room()
    assert UUID(file_id).hex == file_id
    assert await collaboration.session() == file_id
    second = await collaboration.connect(file_id)
    await second.write_message(b"peer sync", binary=True)
    assert await first.read_message() == b"peer sync"
    first.close()
    assert await collaboration.session() == file_id
    second.close()
    while collaboration.extension.rooms:
        await sleep(0.01)

    assert await collaboration.session() != file_id
    stale = await collaboration.connect(file_id)
    assert await stale.read_message() is None
    assert stale.close_code == 1003
    assert (await collaboration.save(file_id)).code == 409


async def test_waiting_client_takes_over_after_initializer_timeout(collaboration, monkeypatch):
    monkeypatch.setattr("jupyter_websocket_provider.handlers.INITIALIZATION_TIMEOUT", 0.5)
    file_id = await collaboration.session()
    first = await collaboration.connect(file_id)
    assert json.loads(await first.read_message())["type"] == "initialize"
    second = await collaboration.connect(file_id)
    assert await first.read_message() is None
    assert first.close_code == 4500
    assert json.loads(await second.read_message())["type"] == "initialize"
    await collaboration.acknowledge_initialization(second)
    assert await collaboration.session() == file_id


@pytest.mark.parametrize("in_process_first", [True, False])
async def test_in_process_connection_shares_room_with_websocket(collaboration, in_process_first):
    file_id = await collaboration.session()
    key = ("text", "file", file_id)
    received = []

    async def receive(message):
        received.append(message)

    server = collaboration.serverapp
    peer = RoomConnection(
        collaboration.extension.rooms, key, server.contents_manager,
        server.web_app.settings, collaboration.extension.log,
        receive, lambda code, reason: None,
    )
    try:
        if in_process_first:
            await peer.open()
            assert json.loads(received.pop())["content"] == "hello"
            await peer.on_message("initialized")
            assert received.pop() == EMPTY_SYNC_REPLY
            browser = await collaboration.connect(file_id)
        else:
            browser = await collaboration.connect(file_id)
            assert json.loads(await browser.read_message())["content"] == "hello"
            await collaboration.acknowledge_initialization(browser)
            await peer.open()
        assert not received

        # A browser frame also proves that the WebSocket has joined the relay.
        await browser.write_message(b"browser update", binary=True)
        with fail_after(2):
            while not received:
                await sleep(0.01)
        assert received == [b"browser update"]
        await peer.on_message(b"in-process update")
        assert await browser.read_message() == b"in-process update"
        browser.close()
        with fail_after(2):
            while len(collaboration.extension.rooms[key].clients) != 1:
                await sleep(0.01)
        assert await collaboration.session() == file_id
    finally:
        peer.on_close()
    assert key not in collaboration.extension.rooms


@pytest.mark.parametrize("hide_move_destination", [False, True])
async def test_terminal_rename_keeps_room_and_updates_both_clients(collaboration, hide_move_destination):
    file_id, first = await collaboration.initialize_room()
    second = await collaboration.connect(file_id)
    await second.write_message(b"peer sync", binary=True)
    assert await first.read_message() == b"peer sync"
    await collaboration.watcher_ready.wait()
    collaboration.hide_move_destination = hide_move_destination
    destination = collaboration.root / "renamed.txt"
    collaboration.file.rename(destination)
    notices = [json.loads(await peer.read_message()) for peer in (first, second)]

    for notice in notices:
        assert (notice["type"], notice["path"]) == ("rename", "renamed.txt")
    assert sum(notice.get("publish", False) for notice in notices) == 1
    assert await collaboration.session("renamed.txt") == file_id
    assert (await collaboration.save(file_id)).code == 409
    assert (await collaboration.save(file_id, "renamed.txt")).code == 200
    assert destination.read_text(encoding="utf-8") == "edited"
    assert not collaboration.file.exists()


async def test_disk_content_change_expires_id_but_collaborative_save_keeps_it(collaboration):
    file_id, socket = await collaboration.initialize_room()
    await collaboration.watcher_ready.wait()
    saved = await collaboration.save(file_id)
    assert saved.code == 200
    saved_hash = json.loads(saved.body)["hash"]
    assert saved_hash == collaboration.extension.rooms[("text", "file", file_id)].disk_hash
    assert saved_hash
    await collaboration.watcher_batch_processed.wait()
    assert await collaboration.session() == file_id
    assert collaboration.file.read_text(encoding="utf-8") == "edited"

    replacement = collaboration.file.with_suffix(".tmp")
    replacement.write_text("external edit", encoding="utf-8")
    replacement.replace(collaboration.file)
    assert await socket.read_message() is None
    assert socket.close_code == DOCUMENT_CHANGED_CODE
    assert (await collaboration.save(file_id)).code == 409
    fresh_id = await collaboration.session()
    assert fresh_id != file_id
    fresh = await collaboration.connect(fresh_id)
    assert json.loads(await fresh.read_message())["content"] == "external edit"


async def test_terminal_delete_retires_room_and_blocks_old_saves(collaboration):
    file_id, socket = await collaboration.initialize_room()
    await collaboration.watcher_ready.wait()
    collaboration.file.unlink()
    assert await socket.read_message() is None
    assert socket.close_code == DOCUMENT_DELETED_CODE
    assert (await collaboration.save(file_id)).code == 409
    assert not collaboration.file.exists()

    collaboration.file.write_text("replacement", encoding="utf-8")
    assert await collaboration.session() != file_id
    assert (await collaboration.save(file_id)).code == 409
    assert collaboration.file.read_text(encoding="utf-8") == "replacement"


async def test_recover_original_after_another_client_loads_from_disk(collaboration):
    old_id, first = await collaboration.initialize_room()
    second = await collaboration.connect(old_id)
    await second.write_message(b"peer sync", binary=True)
    assert await first.read_message() == b"peer sync"
    await collaboration.watcher_ready.wait()
    collaboration.file.write_text("external edit", encoding="utf-8")
    for socket in (first, second):
        assert await socket.read_message() is None
        assert socket.close_code == DOCUMENT_CHANGED_CODE

    disk_id = await collaboration.session()
    disk_view = await collaboration.connect(disk_id)
    assert json.loads(await disk_view.read_message())["content"] == "external edit"
    await collaboration.acknowledge_initialization(disk_view)
    assert (await collaboration.save(old_id, content="recovered edits")).code == 409
    collaboration.watcher_batch_processed = Event()
    result = await collaboration.save(old_id, content="recovered edits", recover=True)
    assert result.code == 200
    assert await disk_view.read_message() is None
    assert disk_view.close_code == DOCUMENT_CHANGED_CODE

    recovered_id = await collaboration.session()
    assert recovered_id not in {old_id, disk_id}
    recovered_view = await collaboration.connect(recovered_id)
    assert json.loads(await recovered_view.read_message())["content"] == "recovered edits"
    await collaboration.acknowledge_initialization(recovered_view)
    await collaboration.watcher_batch_processed.wait()
    assert await collaboration.session() == recovered_id
    assert collaboration.file.read_text(encoding="utf-8") == "recovered edits"


async def test_custom_document_type_is_stored_as_file(collaboration):
    file_id = await collaboration.session(file_type="custom")
    socket = await collaboration.connect(file_id, file_type="custom")
    assert json.loads(await socket.read_message())["content"] == "hello"
    await collaboration.acknowledge_initialization(socket)
    assert (await collaboration.save(file_id, file_type="custom")).code == 200
    assert collaboration.file.read_text(encoding="utf-8") == "edited"


@pytest.mark.parametrize("peer_first", [False, True])
async def test_notebook_peer_synchronizes_live_cells(collaboration, peer_first):
    pytest.importorskip("jupyter_ydoc")
    from jupyter_ydoc import YNotebook
    from pycrdt import Map, Text, create_sync_message, create_update_message, handle_sync_message

    from jupyter_websocket_provider.notebook_peer import NotebookPeer

    path = "live.ipynb"
    (collaboration.root / path).write_text(json.dumps({
        "nbformat": 4,
        "nbformat_minor": 5,
        "metadata": {},
        "cells": [{
            "id": "cell-1", "cell_type": "code", "source": "print('disk')",
            "metadata": {}, "execution_count": None, "outputs": [],
        }],
    }), encoding="utf-8")
    file_id = await collaboration.session(path, file_type="notebook")
    server = collaboration.serverapp
    extension = collaboration.extension
    peer = NotebookPeer(
        extension.rooms, ("json", "notebook", file_id),
        server.contents_manager, server.web_app.settings, extension.log,
    )
    browser = YNotebook()
    try:
        if peer_first:
            await peer.open()
            assert peer.notebook.get_cell(0)["source"] == "print('disk')"
            socket = await collaboration.connect(file_id, file_type="notebook")
            await socket.write_message(create_sync_message(browser.ydoc), binary=True)
            handle_sync_message((await socket.read_message())[1:], browser.ydoc)
            assert browser.get_cell(0)["source"] == "print('disk')"
            previous = browser.ydoc.get_state()
            browser.set_cell(0, source="print('unsaved')")
            await socket.write_message(create_update_message(browser.ydoc.get_update(previous)), binary=True)
            while peer.notebook.get_cell(0)["source"] != "print('unsaved')":
                await sleep(0.01)
        else:
            socket = await collaboration.connect(file_id, file_type="notebook")
            initial = json.loads(await socket.read_message())
            await collaboration.acknowledge_initialization(socket)
            browser.source = initial["content"]
            browser.path = initial["path"]
            browser.set_cell(0, source="print('unsaved')")
            async with create_task_group() as tasks:
                tasks.start_soon(peer.open)
                reply = handle_sync_message((await socket.read_message())[1:], browser.ydoc)
                assert reply is not None
                await socket.write_message(reply, binary=True)

        assert peer.notebook.get_cell(0)["source"] == "print('unsaved')"
        assert peer.notebook.path == path

        def apply_output(notebook):
            cell = notebook.ycells[0]
            cell["execution_count"] = 1
            cell["outputs"].append(Map({
                "output_type": "stream", "name": "stdout", "text": Text("unsaved\n"),
            }))

        await peer.update(apply_output)
        handle_sync_message((await socket.read_message())[1:], browser.ydoc)
        cell = browser.get_cell(0)
        assert cell["source"] == "print('unsaved')"
        assert cell["execution_count"] == 1
        assert cell["outputs"] == [{
            "output_type": "stream", "name": "stdout", "text": "unsaved\n",
        }]
    finally:
        peer.close()


async def test_kernel_executes_live_notebook_after_browser_disconnects(collaboration):
    pytest.importorskip("ipykernel")
    pytest.importorskip("jupyter_ydoc")
    from jupyter_server.services.kernels.kernelmanager import AsyncMappingKernelManager
    from jupyter_server.services.sessions.sessionmanager import SessionManager
    from jupyter_ydoc import YNotebook
    from pycrdt import create_sync_message, handle_sync_message

    path = "kernel.ipynb"
    (collaboration.root / path).write_text(json.dumps({
        "nbformat": 4,
        "nbformat_minor": 5,
        "metadata": {},
        "cells": [{
            "id": "cell-1", "cell_type": "code", "source": "print('saved source')",
            "metadata": {}, "execution_count": None, "outputs": [],
        }],
    }), encoding="utf-8")
    gate = collaboration.root / "browser-disconnected"
    file_id = await collaboration.session(path, file_type="notebook")
    socket = await collaboration.connect(file_id, file_type="notebook")
    initial = json.loads(await socket.read_message())
    await collaboration.acknowledge_initialization(socket)
    browser = YNotebook()
    browser.source = initial["content"]
    source = (
        "from pathlib import Path\n"
        "from time import sleep\n"
        f"while not Path({str(gate)!r}).exists():\n"
        "    sleep(0.01)\n"
        "print('unsaved source', flush=True)\n"
        "print('second chunk', flush=True)"
    )
    browser.set_cell(0, source=source)
    browser.dirty = False

    server = collaboration.serverapp
    server.kernel_manager = AsyncMappingKernelManager(
        root_dir=str(collaboration.root), connection_dir=str(collaboration.root),
    )
    server.session_manager = SessionManager(
        kernel_manager=server.kernel_manager, contents_manager=server.contents_manager,
    )
    session = await server.session_manager.create_session(
        path=path, name=path, type="notebook", kernel_name="python3",
    )
    key = ("json", "notebook", file_id)

    async def attach(*, task_status):
        async with collaboration.extension.notebook_execution(key) as execution:
            task_status.started(execution)
            await execution.closed.wait()

    try:
        # Attach while the browser is still available to answer Yjs sync.
        async with create_task_group() as tasks:
            async def answer_initial_sync():
                reply = handle_sync_message((await socket.read_message())[1:], browser.ydoc)
                assert reply is not None
                await socket.write_message(reply, binary=True)

            tasks.start_soon(answer_initial_sync)
            execution = await tasks.start(attach)
            assert execution.peer.notebook.get_cell(0)["source"] == source

            async def run_cell():
                reply = await execution.run_cell("cell-1")
                assert reply["status"] == "ok"

            async with create_task_group() as run:
                run.start_soon(run_cell)
                handle_sync_message((await socket.read_message())[1:], browser.ydoc)
                assert browser.ycells[0]["execution_state"] == "running"
                assert browser.dirty is True
                socket.close()
                while len(collaboration.extension.rooms[key].clients) != 1:
                    await sleep(0.01)
                gate.touch()

            returning = await collaboration.connect(file_id, file_type="notebook")
            reopened = YNotebook()
            await returning.write_message(create_sync_message(reopened.ydoc), binary=True)
            handle_sync_message((await returning.read_message())[1:], reopened.ydoc)
            cell = reopened.get_cell(0)
            assert cell["source"] == source
            assert cell["execution_count"] == 1
            assert cell["outputs"] == [
                {
                    "output_type": "stream",
                    "name": "stdout",
                    "text": "unsaved source\nsecond chunk\n",
                }
            ]
            returning.close()
            await server.session_manager.delete_session(session["id"])
    finally:
        with CancelScope(shield=True):
            await server.kernel_manager.shutdown_all()
    assert key not in collaboration.extension.rooms


async def test_execute_endpoint_validates_and_orders_whole_batches(collaboration):
    pytest.importorskip("ipykernel")
    pytest.importorskip("jupyter_ydoc")
    from jupyter_server.services.kernels.kernelmanager import AsyncMappingKernelManager
    from jupyter_server.services.sessions.sessionmanager import SessionManager
    from jupyter_ydoc import YNotebook
    from pycrdt import handle_sync_message

    from jupyter_websocket_provider.execution_api import source_hash

    path = "batch.ipynb"
    sources = {"first": "value = 41", "second": "print(value + 1)"}
    (collaboration.root / path).write_text(json.dumps({
        "nbformat": 4,
        "nbformat_minor": 5,
        "metadata": {},
        "cells": [
            {
                "id": cell_id, "cell_type": "code", "source": source, "metadata": {},
                "execution_count": None, "outputs": [],
            }
            for cell_id, source in sources.items()
        ],
    }), encoding="utf-8")
    file_id = await collaboration.session(path, file_type="notebook")
    document_id = f"json:notebook:{file_id}"
    browser_socket = await collaboration.connect(file_id, file_type="notebook")
    initial = json.loads(await browser_socket.read_message())
    await collaboration.acknowledge_initialization(browser_socket)
    browser = YNotebook()
    browser.source = initial["content"]
    # The validated hash must refer to the current Yjs state, including unsaved edits.
    sources["first"] = "value = 99"
    browser.set_cell(0, source=sources["first"])

    server = collaboration.serverapp
    server.kernel_manager = AsyncMappingKernelManager(
        root_dir=str(collaboration.root), connection_dir=str(collaboration.root),
    )
    server.session_manager = SessionManager(
        kernel_manager=server.kernel_manager, contents_manager=server.contents_manager,
    )
    server.web_app.settings["session_manager"] = server.session_manager
    session = await server.session_manager.create_session(
        path=path, name=path, type="notebook", kernel_name="python3",
    )
    kernel_id = session["kernel"]["id"]

    async def execute(cells, sequence, client_id="browser"):
        return await collaboration.http_client.fetch(
            f"{collaboration.base_url}/api/kernels/{kernel_id}/execute",
            method="POST",
            body=json.dumps({
                "document_id": document_id, "cells": cells, "client_id": client_id,
                "sequence": sequence,
            }),
            raise_error=False,
        )

    check_batch_clear = Event()
    batch_cleared = Event()

    async def receive_updates():
        while (message := await browser_socket.read_message()) is not None:
            reply = handle_sync_message(message[1:], browser.ydoc)
            if reply is not None:
                await browser_socket.write_message(reply, binary=True)
            if (
                check_batch_clear.is_set() and not batch_cleared.is_set()
                and browser.ycells[0].get("execution_state") == "running"
            ):
                assert browser.get_cell(0)["execution_count"] is None
                assert browser.get_cell(1)["execution_count"] is None
                assert browser.get_cell(1)["outputs"] == []
                batch_cleared.set()

    def cell_request(cell_id):
        return {"cell_id": cell_id, "source_hash": source_hash(sources[cell_id])}

    try:
        async with create_task_group() as tasks:
            tasks.start_soon(receive_updates)
            stale = await execute(
                [cell_request("first"), {"cell_id": "second", "source_hash": "0"}], 0,
            )
            assert stale.code == 409
            assert json.loads(stale.body) == {"error": "source_mismatch", "cell_id": "second"}
            assert browser.get_cell(0)["execution_count"] is None

            second_accepted = Event()

            async def submit_second():
                response = await execute([cell_request("second")], 2)
                assert response.code == 200
                second_accepted.set()

            tasks.start_soon(submit_second)
            await sleep(0.05)
            assert not second_accepted.is_set()
            accepted = await execute([cell_request("first")], 1)
            assert accepted.code == 200
            await second_accepted.wait()

            while browser.ycells[1]["execution_count"] is None:
                await sleep(0.01)
            assert browser.get_cell(0)["execution_count"] == 1
            assert browser.get_cell(1)["execution_count"] == 2
            assert browser.get_cell(1)["outputs"] == [
                {"output_type": "stream", "name": "stdout", "text": "100\n"}
            ]
            check_batch_clear.set()
            assert (await execute([cell_request("first"), cell_request("second")], 3)).code == 200
            while browser.ycells[1]["execution_count"] != 4:
                await sleep(0.01)
            assert browser.get_cell(0)["execution_count"] == 3
            assert batch_cleared.is_set()

            worker = collaboration.extension.execution_service.workers[
                (kernel_id, ("json", "notebook", file_id))
            ]
            execution = worker.execution
            old_client = execution.client
            await server.kernel_manager.restart_kernel(kernel_id, now=True)
            assert (await execute([cell_request("first"), cell_request("second")], 4)).code == 200
            with fail_after(10):
                while browser.ycells[1]["execution_count"] != 2:
                    await sleep(0.01)
            assert browser.get_cell(0)["execution_count"] == 1
            assert execution.client is not old_client
            assert browser.get_cell(1)["outputs"] == [
                {"output_type": "stream", "name": "stdout", "text": "100\n"}
            ]

            assert (await execute([cell_request("second")], 1)).code == 400
            collaboration.extension.execution_sequence_timeout = 0.05
            timed_out = await execute([cell_request("second")], 2, client_id="other-browser")
            assert timed_out.code == 409
            assert json.loads(timed_out.body) == {"error": "session_reset", "reason": "timeout"}
            tasks.cancel_scope.cancel()
    finally:
        browser_socket.close()
        with CancelScope(shield=True):
            await server.kernel_manager.shutdown_all()
