from __future__ import annotations

from contextlib import asynccontextmanager
from functools import partial

from anyio import CancelScope, Event, Lock, create_task_group, fail_after, sleep
from jupyter_client import AsyncKernelClient, AsyncKernelManager
from jupyter_core.utils import ensure_async
from nbformat.v4 import output_from_msg
from pycrdt import Map, Text
from tornado.web import HTTPError

from .notebook_peer import NotebookPeer


class NotebookExecution:
    """Run cells on a kernel and apply its replies to an attached notebook peer."""

    def __init__(self, peer: NotebookPeer, manager: AsyncKernelManager):
        self.peer = peer
        self.manager = manager
        self.client: AsyncKernelClient | None = None
        self._kernel_ready = None
        self._lock = Lock()
        self._running: CancelScope | None = None
        self._running_kernel_ready = None
        self._closed = False
        self.closed = Event()

    async def close(self):
        if self._closed:
            return
        self._closed = True
        if self._running is not None:
            self._running.cancel()
        try:
            self.peer.close()
            if self.client is not None:
                await ensure_async(self.client.stop_channels())
        finally:
            self.closed.set()

    async def connect_kernel(self):
        # A restart keeps the kernel ID, but replaces the manager's ready future.
        with fail_after(30):
            while self.manager.ready is not self._kernel_ready:
                ready = self.manager.ready
                while not ready.done():
                    await sleep(0.01)
                ready.result()
                if ready is not self.manager.ready:
                    continue
                if self.client is not None:
                    await ensure_async(self.client.stop_channels())
                client = self.manager.client()
                if not isinstance(client, AsyncKernelClient):
                    raise TypeError("Notebook execution requires an async kernel client")
                self.client = client
                await ensure_async(client.start_channels(stdin=False, hb=False, control=False))
                await client.wait_for_ready()
                self._kernel_ready = ready

    def cancel_restarted_cell(self):
        if (
            self._running is not None and self._running_kernel_ready is not None
            and self.manager.ready is not self._running_kernel_ready
        ):
            self._running.cancel()

    async def run_cell(self, cell_id: str, *, source: str | None = None) -> dict:
        """Run a code cell, optionally using its source captured at enqueue time."""
        async with self._lock:
            if self._closed or self.peer.connection.closed:
                raise ConnectionError("The notebook is no longer attached to the kernel")
            if source is None:
                cell = self._find_cell(self.peer.notebook, cell_id)
                if cell is None:
                    raise ValueError(f"No code cell with ID {cell_id!r}")
                source = str(cell["source"])
            reply = None
            with CancelScope() as scope:
                self._running = scope
                try:
                    await self.connect_kernel()
                    self._running_kernel_ready = self._kernel_ready
                    await self._update_cell(cell_id, self._start_cell)
                    msg_id = self.client.execute(source, allow_stdin=False)
                    async with create_task_group() as tasks:
                        tasks.start_soon(self._read_outputs, msg_id, cell_id)
                        reply = await self._read_reply(msg_id)
                    return reply
                finally:
                    started = self._running_kernel_ready is not None
                    self._running_kernel_ready = None
                    self._running = None
                    if started and not self.peer.connection.closed:
                        with CancelScope(shield=True):
                            await self._update_cell(cell_id, partial(self._finish_cell, reply))
            if self._closed or self.peer.connection.closed:
                raise ConnectionError("The notebook detached during execution")
            return {"status": "abort"}

    @staticmethod
    def _find_cell(notebook, cell_id: str):
        return next((
            cell for cell in notebook.ycells
            if cell.get("id") == cell_id and cell.get("cell_type") == "code"
        ), None)

    async def _update_cell(self, cell_id, mutate):
        def update(notebook):
            cell = self._find_cell(notebook, cell_id)
            if cell is not None:
                mutate(cell)
                if not notebook.dirty:
                    notebook.dirty = True

        await self.peer.update(update)

    async def clear_batch(self, cell_ids: set[str]):
        def update(notebook):
            for cell in notebook.ycells:
                if cell.get("cell_type") == "code" and cell.get("id") in cell_ids:
                    self._clear_cell(cell)
                    if not notebook.dirty:
                        notebook.dirty = True

        await self.peer.update(update)

    @staticmethod
    def _start_cell(cell):
        NotebookExecution._clear_cell(cell)
        cell["execution_state"] = "running"

    @staticmethod
    def _clear_cell(cell):
        cell["execution_count"] = None
        cell["outputs"].clear()

    @staticmethod
    def _finish_cell(reply, cell):
        cell["execution_state"] = "idle"
        if reply is not None:
            cell["execution_count"] = reply.get("execution_count")

    async def _read_reply(self, msg_id: str) -> dict:
        while True:
            message = await self.client.get_shell_msg()
            if message["parent_header"].get("msg_id") == msg_id and message["msg_type"] == "execute_reply":
                return message["content"]

    async def _read_outputs(self, msg_id: str, cell_id: str):
        clear_pending = False
        while True:
            message = await self.client.get_iopub_msg()
            if message["parent_header"].get("msg_id") != msg_id:
                continue
            kind = message["msg_type"]
            content = message["content"]
            if kind == "status" and content["execution_state"] == "idle":
                return
            if kind == "clear_output":
                clear_pending = content.get("wait", False)
                if not clear_pending:
                    await self._update_cell(cell_id, lambda cell: cell["outputs"].clear())
            elif kind in {"stream", "display_data", "execute_result", "error"}:
                output = output_from_msg(message)
                await self._update_cell(cell_id, partial(self._append_output, output, clear_pending))
                clear_pending = False

    @staticmethod
    def _append_output(output, clear_pending, cell):
        outputs = cell["outputs"]
        if clear_pending:
            outputs.clear()
        if output["output_type"] == "stream":
            if len(outputs):
                previous = outputs[-1]
                if previous.get("output_type") == "stream" and previous.get("name") == output["name"]:
                    # Send a text delta so JupyterLab applies it without merging and writing it back.
                    text = previous["text"]
                    text += output["text"]
                    return
            output["text"] = Text(output["text"])
        outputs.append(Map(output))


@asynccontextmanager
async def attach_execution(serverapp, peer: NotebookPeer, path: str, kernel_id: str | None = None):
    """Attach to the kernel in the notebook's current Jupyter Server session."""
    sessions = serverapp.session_manager
    kernels = serverapp.kernel_manager
    session_filters = {"path": path, "type": "notebook"}
    if kernel_id is not None:
        session_filters["kernel_id"] = kernel_id
    session = await ensure_async(sessions.get_session(**session_filters))
    kernel_id = session["kernel"]["id"]
    manager = kernels.get_kernel(kernel_id)
    execution = NotebookExecution(peer, manager)

    async def watch_session():
        while not peer.connection.closed and kernel_id in kernels:
            try:
                current = await ensure_async(sessions.get_session(session_id=session["id"]))
            except HTTPError as error:
                if error.status_code != 404:
                    raise
                break
            if current["kernel"]["id"] != kernel_id:
                break
            execution.cancel_restarted_cell()
            await sleep(0.25)
        await execution.close()

    try:
        await peer.open()
        await execution.connect_kernel()
        async with create_task_group() as tasks:
            tasks.start_soon(watch_session)
            try:
                yield execution
            finally:
                tasks.cancel_scope.cancel()
    finally:
        with CancelScope(shield=True):
            await execution.close()
