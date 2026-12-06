"""Downloads block files from storage and returns their block payloads.

The server answers a block request with a ``BlockFile``: a link to an object
in storage plus where the block sits in it. There are two kinds of object:

- a single-block object, whose whole content is one compressed block;
- a consolidated object (CSCB), which holds many blocks in compressed chunks.

A payload is the serialized ``Block`` message, decompressed. A skipped block
has no stored content, so its payload is empty.

Several block files are downloaded in parallel and their payloads are handed
back in order. A chunk that holds several of the wanted blocks is fetched and
decompressed once.

A caller can limit a download in two ways:

- ``deadline``, a ``time.monotonic()`` value the download must be done by.
  No request starts after it, each wait on the connection is cut to the time
  left, and the clock is read between the pieces of a body. When it passes,
  the download raises ``CallTimeoutError``, and no payload is handed over any
  more, not even one that was downloaded ahead in time. A store that keeps
  sending a body very slowly can hold one piece past the deadline, and a block
  that is decompressed at its turn (see ``_Payload``) holds it until it is
  done.
- ``max_response_bytes``, the most bytes one request to the store may return:
  a single-block object, one of the two reads of a consolidated object's
  index (its first 64 KiB, then the rest), or one of its chunks. A read that
  asks for more is refused before it is sent, and any other stops at the
  limit. Both raise ``ResponseTooLargeError``. So a limit below 64 KiB
  refuses every consolidated object. Reading stops with the piece that
  passes the limit. Pieces are at most 1 MiB (64 KiB under a deadline) and
  are sized to end there: a body sent with its length is read a few bytes
  past the limit at most, one per piece, and a body the store sends in
  chunks of its own less than one piece past it. It limits what is fetched,
  not the decompressed size, which is limited to ``cscb.MAX_CHUNK_BYTES`` for
  a chunk of several blocks and to ``cscb.MAX_BLOCK_BYTES`` for a block stored
  alone, as a single-block object or as a chunk of one block. A block
  whose index and
  chunk are still in the cache needs no request, and is returned. The body of
  a refusal is read within the limit as well: under a limit of less than
  2 KiB, the store's error code can be missing from the ``DownloadError``.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from collections import OrderedDict, deque
from collections.abc import Callable, Hashable, Iterator, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from dataclasses import dataclass
from functools import partial
from typing import Any, TypeVar
from urllib.parse import urlsplit, urlunsplit

import requests
from google.protobuf.message import DecodeError
from requests.adapters import HTTPAdapter

from chainstorage_sdk import cscb
from chainstorage_sdk.config import Config
from chainstorage_sdk.errors import (
    BlockFormatError,
    CallTimeoutError,
    ConfigError,
    DownloadError,
    ResponseTooLargeError,
)
from chainstorage_sdk.retry import call_with_retry, time_left
from coinbase.chainstorage import api_pb2, blockchain_pb2

logger = logging.getLogger(__name__)

T = TypeVar("T")

# How much decompressed data may be on its way at once. One download is
# always allowed, however large. While a chunk is being cut into blocks it is
# held about twice, so the peak is roughly double this.
_IN_FLIGHT_BYTES = 256 * 1024 * 1024

# A single-block object whose block has a length the server does not say
# counts for an equal share of that, and for no less than this. Neither the
# object nor its block is held ahead of its turn when it is longer than the
# share: see _Payload.
_UNKNOWN_BLOCK_BYTES = 8 * 1024 * 1024

# Responses are read in pieces of this size, and never past what is needed.
# With a deadline the pieces are smaller, because the clock is read between
# them.
_RESPONSE_PIECE = 1024 * 1024
_RESPONSE_PIECE_WITH_DEADLINE = 64 * 1024

# A store explains a refusal in a short XML body. Only its error code is
# taken, and no more than these first bytes are read: the rest of the body
# can repeat the request, and it may be large.
_ERROR_BODY_BYTES = 2048
_ERROR_CODE = re.compile(rb"<Code>([A-Za-z0-9.]{1,64})</Code>")

# Parsed indexes and decompressed chunks kept for the next read. The chunk
# cache is capped in bytes (Config.chunk_cache_bytes), and a chunk larger
# than the cap is not kept.
_INDEX_CACHE_ENTRIES = 8
_CHUNK_CACHE_ENTRIES = 4


@dataclass(frozen=True)
class _Limits:
    """What the caller allows one download: see the module docstring."""

    deadline: float | None = None
    max_response_bytes: int | None = None


_NO_LIMITS = _Limits()


# A block's payload, or, for a block too large to hold ahead of its turn, what
# makes it then. The caller's own thread runs that, so one block at a time.
_Payload = bytes | Callable[[], bytes]


class _TooLongAhead(DownloadError):
    """An object is longer than what may be held of it ahead of its turn."""


@dataclass
class _Unit:
    """One download: the payloads at ``positions``, produced by ``run``."""

    positions: list[int]
    cost: int
    run: Callable[[], Sequence[_Payload]]


class BlockDownloader:
    def __init__(
        self,
        config: Config,
        *,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._config = config
        self._sleep = sleep
        if session is None:
            session = requests.Session()
            adapter = HTTPAdapter(
                pool_connections=config.num_workers, pool_maxsize=config.num_workers
            )
            session.mount("https://", adapter)
            session.mount("http://", adapter)
        self._session = session
        self._executor = ThreadPoolExecutor(
            max_workers=config.num_workers, thread_name_prefix="chainstorage-download"
        )
        self._indexes = _Cache(_INDEX_CACHE_ENTRIES)
        self._chunks = _Cache(_CHUNK_CACHE_ENTRIES, max_bytes=config.chunk_cache_bytes)

    def close(self) -> None:
        self._executor.shutdown(wait=False, cancel_futures=True)
        self._session.close()

    def download(
        self,
        block_file: api_pb2.BlockFile,
        *,
        deadline: float | None = None,
        max_response_bytes: int | None = None,
    ) -> bytes:
        return self.download_many(
            [block_file], deadline=deadline, max_response_bytes=max_response_bytes
        )[0]

    def download_many(
        self,
        block_files: Sequence[api_pb2.BlockFile],
        *,
        deadline: float | None = None,
        max_response_bytes: int | None = None,
    ) -> list[bytes]:
        """Returns one payload per block file, in the order given."""
        return list(
            self.iter_download(
                block_files, deadline=deadline, max_response_bytes=max_response_bytes
            )
        )

    def iter_download(
        self,
        block_files: Sequence[api_pb2.BlockFile],
        *,
        deadline: float | None = None,
        max_response_bytes: int | None = None,
    ) -> Iterator[bytes]:
        """Yields one payload per block file, in the order given.

        Downloads run ahead of the caller, up to ``num_workers`` at a time and
        within a memory budget, so a long list never has to fit in memory.

        ``deadline`` and ``max_response_bytes`` are described at the top of
        this module.
        """
        if max_response_bytes is not None and (
            isinstance(max_response_bytes, bool)
            or not isinstance(max_response_bytes, int)
            or max_response_bytes < 1
        ):
            raise ConfigError(
                f"max_response_bytes must be a positive number of bytes, got {max_response_bytes!r}"
            )
        return self._iter_download(block_files, _Limits(deadline, max_response_bytes))

    def _iter_download(
        self, block_files: Sequence[api_pb2.BlockFile], limits: _Limits
    ) -> Iterator[bytes]:
        units = iter(self._plan(block_files, limits))
        upcoming = next(units, None)
        in_flight: deque[tuple[_Unit, Future[Sequence[_Payload]]]] = deque()
        in_flight_bytes = 0
        ready: dict[int, _Payload] = {}
        position = 0
        try:
            while in_flight or upcoming is not None:
                while upcoming is not None and (
                    not in_flight
                    or (
                        len(in_flight) < self._config.num_workers
                        and in_flight_bytes + upcoming.cost <= _IN_FLIGHT_BYTES
                    )
                ):
                    in_flight.append((upcoming, self._executor.submit(upcoming.run)))
                    in_flight_bytes += upcoming.cost
                    upcoming = next(units, None)
                unit, task = in_flight.popleft()
                ready.update(zip(unit.positions, _result(task, limits), strict=True))
                in_flight_bytes -= unit.cost
                # Drop the finished download now: its payloads must not stay
                # alive, through these names, while the next ones arrive.
                del unit, task
                while position in ready:
                    # The caller may have taken its time since the last one:
                    # a payload that is ready is not handed over late either.
                    _check_in_time(limits)
                    yield _at_its_turn(ready.pop(position), limits)
                    position += 1
        finally:
            for _, task in in_flight:
                task.cancel()

    def to_block(self, block_file: api_pb2.BlockFile, payload: bytes) -> blockchain_pb2.Block:
        """Parses a payload into a ``Block``.

        A skipped block is built from the block file. A block from a
        consolidated object gets its metadata from the block file. Both are
        what the Go SDK does.
        """
        if block_file.skipped:
            return blockchain_pb2.Block(
                blockchain=self._config.blockchain,
                network=self._config.network,
                side_chain=self._config.sidechain,
                metadata=blockchain_pb2.BlockMetadata(
                    tag=block_file.tag, height=block_file.height, skipped=True
                ),
            )
        block = blockchain_pb2.Block()
        try:
            block.ParseFromString(payload)
        except DecodeError as exc:
            raise BlockFormatError(
                f"failed to parse block at height {block_file.height}: {exc}"
            ) from exc
        if is_consolidated(block_file):
            block.metadata.CopyFrom(_metadata_from_block_file(block_file))
        return block

    def _plan(self, block_files: Sequence[api_pb2.BlockFile], limits: _Limits) -> list[_Unit]:
        """Groups the block files into downloads, in the order of their first
        block: one per single-block object, and one per chunk of a
        consolidated object."""
        # Every consolidated object's index is needed to know its chunks.
        urls: dict[str, str] = {}
        for block_file in block_files:
            if not block_file.skipped and is_consolidated(block_file):
                urls.setdefault(_object_key(block_file.file_url), block_file.file_url)
        tasks = [self._executor.submit(self._index, key, url, limits) for key, url in urls.items()]
        try:
            indexes = dict(zip(urls, [_result(task, limits) for task in tasks], strict=True))
        finally:
            for task in tasks:
                task.cancel()

        # The downloads that can be on their way at once share the budget. One
        # that is alone shares it with none: it may be as large as any block.
        share = cscb.MAX_BLOCK_BYTES
        if len(block_files) > 1:
            at_once = min(self._config.num_workers, len(block_files))
            share = max(_IN_FLIGHT_BYTES // at_once, _UNKNOWN_BLOCK_BYTES)
        units: list[_Unit] = []
        chunk_units: dict[tuple[str, int], tuple[_Unit, list[cscb.BlockRecord]]] = {}
        for position, block_file in enumerate(block_files):
            if block_file.skipped:
                units.append(_Unit([position], 0, lambda: [b""]))
            elif not is_consolidated(block_file):
                run = partial(self._download_single, block_file, limits, share)
                cost = block_file.uncompressed_length or share
                units.append(_Unit([position], cost, run))
            else:
                key = _object_key(block_file.file_url)
                index = indexes[key]
                record, chunk = cscb.lookup_block(index, block_file)
                planned = chunk_units.get((key, chunk.index))
                if planned is None:
                    records: list[cscb.BlockRecord] = []
                    run = partial(
                        self._download_chunk,
                        key,
                        urls[key],
                        index.header.codec,
                        chunk,
                        records,
                        limits,
                    )
                    unit = _Unit([], chunk.uncompressed_length, run)
                    units.append(unit)
                    planned = chunk_units[(key, chunk.index)] = (unit, records)
                planned[0].positions.append(position)
                planned[1].append(record)
        return units

    def _download_single(
        self, block_file: api_pb2.BlockFile, limits: _Limits, share: int
    ) -> list[_Payload]:
        """Downloads and decompresses a single-block object ahead of its turn.

        Neither the object nor its block is held then when it is longer than
        the budget has let in: the length the server says the block has, or
        ``share`` when that is longer. The rest of the work waits for its turn.
        """
        cap = cscb.MAX_BLOCK_BYTES
        declared = block_file.uncompressed_length
        if declared > cap:
            raise BlockFormatError(
                f"block {block_file.height} declares {declared} bytes, more than the {cap} allowed"
            )
        ahead = max(declared, share)
        if ahead >= cap:
            return [self._download_whole(block_file, limits)]
        try:
            body = self._request(
                block_file.file_url, None, limit=ahead, limits=limits, too_long=_TooLongAhead
            )
        except _TooLongAhead:
            # What was read of it is dropped.
            return [partial(self._download_whole, block_file, limits)]
        try:
            payload = _decompress(block_file, body, ahead)
        except cscb.DecompressedTooLongError:
            if declared:
                raise
            # The object is kept: it is no longer than the share.
            return [partial(_unpack, block_file, body)]
        del body  # the payload is copied below: do not hold its object too
        return [bytes(payload)]

    def _download_whole(self, block_file: api_pb2.BlockFile, limits: _Limits) -> bytes:
        """Downloads a single-block object of any length a block may have."""
        cap = cscb.MAX_BLOCK_BYTES
        body = self._request(block_file.file_url, None, limit=cap, limits=limits)
        payload = _decompress(block_file, body, cap)
        del body  # the payload is copied below: do not hold its object too
        return bytes(payload)

    def _index(self, key: str, url: str, limits: _Limits) -> cscb.Index:
        index = self._indexes.get(key)
        if index is None:
            first = self._get_range(url, 0, cscb.INITIAL_INDEX_READ_SIZE - 1, limits)
            needed = cscb.parse_header(first).index_length
            if needed > len(first):
                first += self._get_range(url, len(first), needed - 1, limits)
            index = cscb.parse_index(first[:needed])
            self._indexes.put(key, index)
        return index

    def _download_chunk(
        self,
        key: str,
        url: str,
        codec: int,
        chunk: cscb.ChunkRecord,
        records: Sequence[cscb.BlockRecord],
        limits: _Limits,
    ) -> list[bytes]:
        cache_key = (key, chunk.index)
        chunk_payload = self._chunks.get(cache_key)
        if chunk_payload is None:
            if chunk.compressed_length <= 0:
                raise BlockFormatError(f"CSCB chunk {chunk.index} has no data")
            start = chunk.compressed_payload_offset
            frame = self._get_range(url, start, start + chunk.compressed_length - 1, limits)
            chunk_payload = cscb.decode_chunk(frame, codec, chunk)
            self._chunks.put(cache_key, chunk_payload, size=len(chunk_payload))
        return cscb.extract_blocks(chunk_payload, chunk, records)

    def _get_range(self, url: str, start: int, end: int, limits: _Limits) -> bytes:
        """Reads bytes ``start..end`` (inclusive) of an object."""
        expected = end - start + 1
        allowed = limits.max_response_bytes
        if allowed is not None and expected > allowed:
            raise ResponseTooLargeError(
                f"a read of {expected} bytes of {_redact(url)} is more than the {allowed} allowed"
            )

        def check(status: int, body: bytes) -> bytes:
            if status == 200:
                # The store ignored the range and sent the whole object. That
                # is only usable for a read from the start.
                if start != 0:
                    raise DownloadError(
                        f"range request was not honoured for {_redact(url)}", status_code=status
                    )
                return body[:expected]
            if len(body) > expected or (start != 0 and len(body) != expected):
                # A cut-off transfer: worth another attempt.
                raise DownloadError(
                    f"range body length mismatch for {_redact(url)}: "
                    f"got {len(body)} want {expected}",
                    status_code=status,
                    retryable=True,
                )
            return body

        # One byte more than wanted shows a store that sent too much.
        return self._request(
            url, {"Range": f"bytes={start}-{end}"}, check, limit=expected, limits=limits
        )

    def _request(
        self,
        url: str,
        headers: dict[str, str] | None,
        check: Callable[[int, bytes], bytes] | None = None,
        *,
        limit: int,
        limits: _Limits,
        too_long: type[DownloadError] = DownloadError,
    ) -> bytes:
        """Gets ``url`` and returns its body, read up to ``limit`` + 1 bytes.

        Reading stops there, so a store that ignores a range or sends a huge
        object never makes us hold more. Without ``check``, a longer body is
        refused with a ``too_long`` error.
        """
        allowed = limits.max_response_bytes
        if allowed is not None and allowed < limit:
            limit, too_long = allowed, ResponseTooLargeError

        def attempt() -> bytes:
            timeout = _attempt_timeout(self._config.http_timeout, limits)
            try:
                with self._session.get(
                    url, headers=headers, timeout=timeout, stream=True
                ) as response:
                    status = response.status_code
                    if status not in (200, 206):
                        code = _error_code(response, limits)
                        # A refusal that arrives after the deadline is a
                        # timeout, like an answer that does.
                        _check_in_time(limits)
                        raise DownloadError(
                            f"received status {status}{f' ({code})' if code else ''} "
                            f"for {_redact(url)}",
                            status_code=status,
                            error_code=code,
                            retryable=status in (408, 429) or status >= 500,
                        )
                    body = _read_at_most(response, limit + 1, limits)
            except requests.RequestException as exc:
                # The exception text can hold the signed link, so only its
                # type is reported, and it is not chained.
                raise DownloadError(
                    f"failed to download {_redact(url)}: {type(exc).__name__}", retryable=True
                ) from None
            if check is not None:
                return check(status, body)
            if len(body) > limit:
                raise too_long(
                    f"{_redact(url)} is longer than the {limit} bytes allowed", status_code=status
                )
            return body

        return call_with_retry(
            attempt,
            retryable=lambda exc: isinstance(exc, DownloadError) and exc.retryable,
            policy=self._config.retry,
            sleep=self._sleep,
            what="a block file download",
            reason=_reason,
            deadline=limits.deadline,
        )


def _decompress(block_file: api_pb2.BlockFile, body: bytes, limit: int) -> bytes | bytearray:
    """Decompresses a single-block object.

    The block must be as long as the server says. When the server does not
    say, it may be up to ``limit`` bytes long.
    """
    declared = block_file.uncompressed_length
    if not declared:
        return cscb.decompress(body, block_file.compression, limit=limit)
    payload = cscb.decompress(body, block_file.compression, max_size=declared)
    if len(payload) != declared:
        raise BlockFormatError(
            f"block {block_file.height} is {len(payload)} bytes long, not the {declared} "
            "bytes the server reported"
        )
    return payload


def _unpack(block_file: api_pb2.BlockFile, body: bytes) -> bytes:
    return bytes(_decompress(block_file, body, cscb.MAX_BLOCK_BYTES))


def _at_its_turn(payload: _Payload, limits: _Limits) -> bytes:
    if isinstance(payload, bytes):
        return payload
    made = payload()
    _check_in_time(limits)
    return made


def _reason(exc: Exception) -> str:
    """The few words about a failed attempt that go into the retry log line.
    Never the error text: it names the object, and may hold a signed link."""
    status = getattr(exc, "status_code", None)
    if status is None:
        return "no response"
    return f"status {status} {getattr(exc, 'error_code', '')}".rstrip()


def _out_of_time() -> CallTimeoutError:
    return CallTimeoutError(
        "a block file download did not finish in time", code="DEADLINE_EXCEEDED"
    )


def _check_in_time(limits: _Limits) -> None:
    left = time_left(limits.deadline)
    if left is not None and left <= 0:
        raise _out_of_time()


def _attempt_timeout(timeout: float, limits: _Limits) -> float:
    """Returns how long one wait on the connection may take: ``timeout``, or
    the time left until the deadline when that is less."""
    left = time_left(limits.deadline)
    if left is None:
        return timeout
    if left <= 0:
        raise _out_of_time()
    return min(timeout, left)


def _result(task: Future[T], limits: _Limits) -> T:
    """Waits for a download, no longer than the deadline allows.

    The download itself stops at the deadline. This wait also ends then, for
    a download that is still queued behind those of other callers.
    """
    left = time_left(limits.deadline)
    if left is None:
        return task.result()
    try:
        # The longest wait a lock takes: a deadline without end is no limit.
        return task.result(timeout=min(left, threading.TIMEOUT_MAX))
    except FutureTimeoutError:
        if task.done():
            # Not this wait: the download ended meanwhile, or ran out of
            # time itself. Its own result or error is the answer.
            return task.result()
        task.cancel()
        raise _out_of_time() from None


def _read_at_most(response: requests.Response, size: int, limits: _Limits = _NO_LIMITS) -> bytes:
    """Reads the body of a streamed response, stopping after ``size`` bytes.

    The body arrives in pieces of one length, set when the read starts.
    That length is chosen so that whole pieces end at ``size``, or at most
    one byte per piece after it: a small ``size`` is not answered with a
    large piece. A store that sends shorter pieces of its own can make the
    last one pass ``size`` by less than a piece. What passes is dropped.
    """
    piece_size = _RESPONSE_PIECE if limits.deadline is None else _RESPONSE_PIECE_WITH_DEADLINE
    # As many pieces as the full length needs, all of the same length.
    pieces_wanted = -(-size // piece_size)
    piece_size = -(-size // pieces_wanted)
    pieces: list[bytes] = []
    read = 0
    for piece in response.iter_content(chunk_size=piece_size):
        pieces.append(piece)
        read += len(piece)
        if read >= size:
            break
        _check_in_time(limits)
    # The last piece counts too: a body that is complete only after the
    # deadline is not returned.
    _check_in_time(limits)
    body = b"".join(pieces)
    return body if len(body) <= size else body[:size]


def _error_code(response: requests.Response, limits: _Limits = _NO_LIMITS) -> str:
    """Returns the store's error code from a refusal, or "" when it has none.

    A body that cannot be read changes nothing: the status is still reported.
    The caller's ``max_response_bytes`` holds for this body too, so under a
    small limit the code can lie beyond what is read.
    """
    wanted = _ERROR_BODY_BYTES
    if limits.max_response_bytes is not None:
        wanted = min(wanted, limits.max_response_bytes)
    body = b""
    try:
        # Small pieces: a large body is not pulled in to read its first bytes.
        for piece in response.iter_content(chunk_size=wanted):
            body += piece
            if len(body) >= wanted:
                break
    except Exception:
        # Whatever went wrong, its text may hold the signed link.
        return ""
    match = _ERROR_CODE.search(body[:wanted])
    return match.group(1).decode("ascii") if match else ""


def is_consolidated(block_file: api_pb2.BlockFile) -> bool:
    return (
        block_file.object_format == blockchain_pb2.BLOCK_OBJECT_FORMAT_CSCB_BATCH
        and block_file.byte_length != 0
    )


def _metadata_from_block_file(block_file: api_pb2.BlockFile) -> blockchain_pb2.BlockMetadata:
    metadata = blockchain_pb2.BlockMetadata(
        tag=block_file.tag,
        hash=block_file.hash,
        parent_hash=block_file.parent_hash,
        height=block_file.height,
        parent_height=block_file.parent_height,
        skipped=block_file.skipped,
        object_format=block_file.object_format,
        byte_offset=block_file.byte_offset,
        byte_length=block_file.byte_length,
        uncompressed_length=block_file.uncompressed_length,
    )
    if block_file.HasField("block_timestamp"):
        metadata.timestamp.CopyFrom(block_file.block_timestamp)
    return metadata


def _object_key(url: str) -> str:
    """Identifies an object across links: a signed link changes each time it
    is issued, but only in its query string."""
    return _redact(url)


def _redact(url: str) -> str:
    """Drops the query string, which holds the signature of a signed link."""
    parts = urlsplit(url)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))


class _Cache:
    """Keeps the most recently used entries, within a count and a byte limit."""

    def __init__(self, max_entries: int, *, max_bytes: int | None = None) -> None:
        self._max_entries = max_entries
        self._max_bytes = max_bytes
        self._lock = threading.Lock()
        self._entries: OrderedDict[Hashable, tuple[Any, int]] = OrderedDict()
        self._bytes = 0

    def get(self, key: Hashable) -> Any:
        with self._lock:
            if key not in self._entries:
                return None
            self._entries.move_to_end(key)
            return self._entries[key][0]

    def put(self, key: Hashable, value: Any, *, size: int = 0) -> None:
        if self._max_bytes is not None and size > self._max_bytes:
            return
        with self._lock:
            if key in self._entries:
                self._bytes -= self._entries.pop(key)[1]
            self._entries[key] = (value, size)
            self._bytes += size
            while len(self._entries) > self._max_entries or (
                self._max_bytes is not None and self._bytes > self._max_bytes
            ):
                self._bytes -= self._entries.popitem(last=False)[1][1]
