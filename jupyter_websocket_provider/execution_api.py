from __future__ import annotations

from dataclasses import dataclass, field
from math import inf
from typing import TYPE_CHECKING
from weakref import WeakValueDictionary

from anyio import Event, Lock, create_memory_object_stream, create_task_group, move_on_after
from anyio.abc import TaskGroup
from jupyter_core.utils import ensure_async
from jupyter_server.auth import authorized
from jupyter_server.base.handlers import APIHandler
from tornado.web import HTTPError, authenticated

from .handlers import check_path, get_task_group

if TYPE_CHECKING:
    from .app import WebSocketProviderExtension
    from .execution import NotebookExecution


def source_hash(source: str) -> str:
    """Return MurmurHash2 with seed zero for UTF-8 source."""
    data = source.encode("utf-8")
    multiplier = 0x5BD1E995
    mask = 0xFFFFFFFF
    result = len(data)
    end = len(data) // 4 * 4
    for offset in range(0, end, 4):
        word = int.from_bytes(data[offset:offset + 4], "little")
        word = (word * multiplier) & mask
        word = ((word ^ (word >> 24)) * multiplier) & mask
        result = ((result * multiplier) & mask) ^ word
    if end != len(data):
        result ^= int.from_bytes(data[end:], "little")
        result = (result * multiplier) & mask
    result = ((result ^ (result >> 13)) * multiplier) & mask
    return str(result ^ (result >> 15))


@dataclass
class Sequence:
    next_number: int = 0
    changed: Event = field(default_factory=Event)
    reset_reason: str | None = None

    def reset(self, reason: str):
        if self.reset_reason is None:
            self.reset_reason = reason
            self.changed.set()

    def advance(self):
        self.next_number += 1
        self.changed.set()
        self.changed = Event()


class ExecutionWorker:
    def __init__(self):
        self.ready = Event()
        self.execution: NotebookExecution | None = None
        self.start_error = None
        self.sequences: dict[str, Sequence] = {}
        self.send, self.receive = create_memory_object_stream[list[tuple[str, str]]](inf)

    async def submit(
        self, cells: list[tuple[str, str]], client_id: str | None,
        number: int | None, timeout: float,
    ) -> dict | None:
        sequence = None
        if number is not None:
            assert client_id is not None
            sequence = self.sequences.setdefault(client_id, Sequence())
            if number == 0 and (sequence.next_number or sequence.reset_reason):
                sequence.reset("reset")
                sequence = self.sequences[client_id] = Sequence()
            if number > sequence.next_number and sequence.reset_reason is None:
                with move_on_after(timeout) as scope:
                    while number > sequence.next_number and sequence.reset_reason is None:
                        await sequence.changed.wait()
                if scope.cancel_called:
                    sequence.reset("timeout")
            if sequence.reset_reason is not None:
                return {"error": "session_reset", "reason": sequence.reset_reason}
            if number < sequence.next_number:
                raise HTTPError(400, "Execution sequence was already handled")

        try:
            execution = self.execution
            if execution is None or execution.peer.connection.closed:
                return {"error": "session_reset", "reason": "reset"}
            notebook = execution.peer.notebook
            sources = {
                cell.get("id"): str(cell["source"])
                for cell in notebook.ycells if cell.get("cell_type") == "code"
            }
            batch = []
            # Validation and enqueue have no checkpoint between them.
            for cell_id, expected in cells:
                if cell_id not in sources:
                    raise HTTPError(400, f"Unknown code cell: {cell_id}")
                source = sources[cell_id]
                if source_hash(source) != expected:
                    return {"error": "source_mismatch", "cell_id": cell_id}
                batch.append((cell_id, source))
            self.send.send_nowait(batch)
            return None
        finally:
            if sequence is not None:
                sequence.advance()

    async def run_batches(self, execution: NotebookExecution, kernel_lock: Lock):
        async for batch in self.receive:
            async with kernel_lock:
                try:
                    if len(batch) > 1:
                        await execution.clear_batch({cell_id for cell_id, _ in batch})
                    for cell_id, source in batch:
                        reply = await execution.run_cell(cell_id, source=source)
                        if reply["status"] != "ok":
                            break
                except ConnectionError:
                    return

    def reset(self):
        self.execution = None
        for sequence in self.sequences.values():
            sequence.reset("reset")
        self.send.close()
        self.receive.close()
        self.ready.set()


class ExecutionService:
    def __init__(self, extension: WebSocketProviderExtension):
        self.extension = extension
        self.workers: dict[tuple[str, tuple[str, ...]], ExecutionWorker] = {}
        self.kernel_locks: WeakValueDictionary[str, Lock] = WeakValueDictionary()

    async def worker(self, tasks: TaskGroup, kernel_id: str, room_key: tuple[str, ...]):
        key = (kernel_id, room_key)
        worker = self.workers.get(key)
        if worker is None:
            worker = self.workers[key] = ExecutionWorker()
            tasks.start_soon(self._run_worker, key, worker)
        await worker.ready.wait()
        if worker.start_error is not None:
            raise HTTPError(*worker.start_error)
        return worker

    async def _run_worker(self, key: tuple[str, tuple[str, ...]], worker: ExecutionWorker):
        kernel_id, room_key = key
        try:
            async with self.extension.notebook_execution(room_key, kernel_id) as execution:
                kernel_lock = self.kernel_locks.get(kernel_id)
                if kernel_lock is None:
                    kernel_lock = self.kernel_locks[kernel_id] = Lock()
                worker.execution = execution
                worker.ready.set()
                async with create_task_group() as tasks:
                    tasks.start_soon(worker.run_batches, execution, kernel_lock)
                    await execution.closed.wait()
                    tasks.cancel_scope.cancel()
        except ModuleNotFoundError:
            worker.start_error = (501, "Install the execution extra to run notebook cells")
        except (HTTPError, KeyError, ConnectionError, TimeoutError):
            worker.start_error = (400, "Could not attach the notebook to the requested kernel")
        except Exception:
            self.extension.log.exception("Notebook execution worker failed")
            worker.start_error = (500, "Notebook execution worker failed")
        finally:
            del self.workers[key]
            worker.reset()


class ExecutionHandler(APIHandler):
    def initialize(self, service: ExecutionService):
        self.service = service

    @authenticated
    @authorized(action="execute", resource="kernels")
    @authorized(action="write", resource="contents")
    async def post(self, kernel_id: str):
        body = self.get_json_body()
        if not isinstance(body, dict):
            raise HTTPError(400, "Expected an execution request")
        document_id = body.get("document_id")
        if not isinstance(document_id, str):
            raise HTTPError(400, "Expected a notebook document ID")
        key = tuple(document_id.split(":", 2))
        room = self.service.extension.rooms.get(key)
        if key[:2] != ("json", "notebook") or room is None or room.path is None:
            raise HTTPError(400, "Unknown notebook document")
        await check_path(self, room.path)

        requested = body.get("cells")
        if not isinstance(requested, list) or not requested:
            raise HTTPError(400, "Expected a non-empty list of cells")
        cells = []
        for item in requested:
            if not isinstance(item, dict):
                raise HTTPError(400, "Expected a cell ID and source hash")
            cell_id, expected = item.get("cell_id"), item.get("source_hash")
            if (
                not isinstance(cell_id, str) or not cell_id
                or not isinstance(expected, str) or not expected.isascii() or not expected.isdecimal()
            ):
                raise HTTPError(400, "Expected a cell ID and source hash")
            cells.append((cell_id, expected))

        number = body.get("sequence")
        client_id = body.get("client_id")
        if number is not None and (
            type(number) is not int or number < 0 or not isinstance(client_id, str) or not client_id
        ):
            raise HTTPError(400, "A non-negative sequence requires a client ID")
        try:
            await ensure_async(self.session_manager.get_session(
                path=room.path, type="notebook", kernel_id=kernel_id,
            ))
        except HTTPError as error:
            if error.status_code != 404:
                raise
            raise HTTPError(400, "Kernel is not associated with the notebook") from error
        group = await get_task_group(self.settings)
        worker = await self.service.worker(group, kernel_id, key)
        conflict = await worker.submit(
            cells, client_id, number, self.service.extension.execution_sequence_timeout,
        )
        if conflict is not None:
            self.set_status(409)
            self.finish(conflict)
        else:
            self.log.debug(
                "Queued execution for kernel %s, document %s, request %r",
                kernel_id, document_id, body.get("request_id"),
            )
            self.finish()
