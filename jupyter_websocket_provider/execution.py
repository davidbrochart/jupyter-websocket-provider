from __future__ import annotations

from contextlib import asynccontextmanager
from functools import partial

from anyio import CancelScope, Event, Lock, create_task_group, fail_after, sleep
from jupyter_client import AsyncKernelClient
from jupyter_core.utils import ensure_async
from nbformat.v4 import output_from_msg
from pycrdt import Map, Text
from tornado.web import HTTPError

from .notebook_peer import NotebookPeer


class NotebookExecution:
    """Run cells on a kernel and apply its replies to an attached notebook peer."""

    def __init__(self, peer: NotebookPeer, client: AsyncKernelClient):
        self.peer = peer
        self.client = client
        self._lock = Lock()
        self._running: CancelScope | None = None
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
            await ensure_async(self.client.stop_channels())
        finally:
            self.closed.set()

    async def run_cell(self, cell_id: str) -> dict:
        """Run the current source for one code cell and return its shell reply."""
        async with self._lock:
            if self._closed or self.peer.connection.closed:
                raise ConnectionError("The notebook is no longer attached to the kernel")
            cell = self._find_cell(self.peer.notebook, cell_id)
            if cell is None:
                raise ValueError(f"No code cell with ID {cell_id!r}")
            source = str(cell["source"])
            reply = None
            with CancelScope() as scope:
                self._running = scope
                try:
                    await self._update_cell(cell_id, self._start_cell)
                    msg_id = self.client.execute(source, allow_stdin=False)
                    async with create_task_group() as tasks:
                        tasks.start_soon(self._read_outputs, msg_id, cell_id)
                        reply = await self._read_reply(msg_id)
                    return reply
                finally:
                    self._running = None
                    if not self.peer.connection.closed:
                        with CancelScope(shield=True):
                            await self._update_cell(cell_id, partial(self._finish_cell, reply))
            raise ConnectionError("The notebook detached during execution")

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

        await self.peer.update(update)

    @staticmethod
    def _start_cell(cell):
        cell["execution_state"] = "running"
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
                if kind == "stream":
                    output["text"] = Text(output["text"])
                await self._update_cell(cell_id, partial(self._append_output, output, clear_pending))
                clear_pending = False

    @staticmethod
    def _append_output(output, clear_pending, cell):
        outputs = cell["outputs"]
        if clear_pending:
            outputs.clear()
        outputs.append(Map(output))


@asynccontextmanager
async def attach_execution(serverapp, peer: NotebookPeer, path: str):
    """Attach to the kernel in the notebook's current Jupyter Server session."""
    sessions = serverapp.session_manager
    kernels = serverapp.kernel_manager
    session = await ensure_async(sessions.get_session(path=path, type="notebook"))
    kernel_id = session["kernel"]["id"]
    manager = kernels.get_kernel(kernel_id)
    client = manager.client()
    if not isinstance(client, AsyncKernelClient):
        raise TypeError("Notebook execution requires an async kernel client")
    execution = NotebookExecution(peer, client)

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
            await sleep(0.25)
        await execution.close()

    try:
        await peer.open()
        await ensure_async(client.start_channels(stdin=False, hb=False, control=False))
        with fail_after(30):
            await client.wait_for_ready()
        async with create_task_group() as tasks:
            tasks.start_soon(watch_session)
            try:
                yield execution
            finally:
                tasks.cancel_scope.cancel()
    finally:
        with CancelScope(shield=True):
            await execution.close()
