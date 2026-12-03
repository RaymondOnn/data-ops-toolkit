import logging
import queue
import threading
from collections.abc import Callable, Iterator
from typing import TYPE_CHECKING, Any

from api.hooks import Hooks, NoOpHooks
from api.payload import _NO_PAYLOAD, DEFAULT_PAYLOAD_READER, Payload, PayloadReader, payload_size
from api.types import Request

from .cursor import PageCursor, infer_page_cursor

if TYPE_CHECKING:
    from api.client import RESTClient

LOG = logging.getLogger(__name__)


def iter_pages(
    client: "RESTClient",
    first: Request,
    cursor: PageCursor | None = None,
    *,
    payload_reader: PayloadReader = DEFAULT_PAYLOAD_READER,
    infer: Callable[[Any], PageCursor | None] | None = infer_page_cursor,
    max_pages: int = 1000,
    endpoint: str = "",
    hooks: Hooks | None = None,
) -> Iterator[Payload]:
    """Yield one payload per page until pagination ends or the body is exhausted.

    Pagination cursor state is driven by the payload when it is a dict/list;
    non-structured payloads (bytes, str) terminate pagination after one page.
    """
    _hooks = hooks or NoOpHooks()
    req: Request | None = first
    pages = 0

    while req is not None:
        resp = client.send(req)
        try:
            payload = next(payload_reader.read(resp), _NO_PAYLOAD)
        finally:
            resp.close()

        if payload is _NO_PAYLOAD:
            return

        _hooks.on_page(endpoint, pages, payload_size(payload))
        yield payload
        pages += 1
        if pages >= max_pages:
            LOG.warning("Hit max page limit (%d); halting pagination.", max_pages)
            return

        # Cursors read the body. Non-structured payloads → single-page only.
        if not isinstance(payload, (dict | list)):
            return

        if cursor is None and infer is not None:
            cursor = infer(payload)

        req = cursor.next_page(payload, first) if cursor is not None else None


_SENTINEL: Any = object()


def iter_pages_prefetch(
    client: "RESTClient",
    first: Request,
    cursor: PageCursor | None = None,
    *,
    payload_reader: PayloadReader = DEFAULT_PAYLOAD_READER,
    infer: Callable[[Any], PageCursor | None] | None = infer_page_cursor,
    max_pages: int = 1000,
    buffer: int = 1,
    join_timeout: float = 5.0,
) -> Iterator[Any]:
    """Same contract as `iter_pages`, but fetches ahead by `buffer` pages.

    The producer thread runs `iter_pages` sequentially (cursor state is only
    touched by that one thread). The consumer's `yield` returns as soon as a
    payload is in the queue, hiding the next fetch's latency behind the
    consumer's work.

    Why `buffer=1` is the default:
      - memory: only one extra page sits in RAM.
      - rate limits: prefetching 10 pages deep is how you 429.
      - benefit plateaus: the round-trip is already hidden at depth 1.

    Early exit is safe: the `finally` stops the producer and drains the queue.
    Errors raised inside `iter_pages` are re-raised from the consumer's `next()`.
    """
    if buffer < 1:
        raise ValueError("buffer must be >= 1")

    q: queue.Queue[Any] = queue.Queue(maxsize=buffer)
    stop = threading.Event()

    def producer() -> None:
        try:
            for payload in iter_pages(
                client,
                first,
                cursor,
                payload_reader=payload_reader,
                infer=infer,
                max_pages=max_pages,
            ):
                if stop.is_set():
                    return
                # put() blocks if the queue is full — backpressure, not leaks.
                while not stop.is_set():
                    try:
                        q.put(payload, timeout=0.1)
                        break
                    except queue.Full:
                        continue
        except Exception as exc:  # propagate to consumer
            q.put(exc)
        finally:
            q.put(_SENTINEL)

    thread = threading.Thread(target=producer, name="api-paginate-prefetch", daemon=True)
    thread.start()

    try:
        while True:
            item = q.get()
            if item is _SENTINEL:
                return
            if isinstance(item, BaseException):
                raise item
            yield item
    finally:
        stop.set()
        # Drain so the producer can finish its current put() and exit.
        while thread.is_alive():
            try:
                q.get(timeout=0.1)
            except queue.Empty:
                thread.join(timeout=join_timeout)
                break
        thread.join(timeout=join_timeout)
