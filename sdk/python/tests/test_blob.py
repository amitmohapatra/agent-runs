"""The blob port's reader and its filesystem adapter (agent-runs' artifacts and run payloads,
and a local runner's payload objects): create-only, atomic writes; reads verified as they
stream. agent-runs' suite runs the same port contract against its GCS adapter too."""

from __future__ import annotations

import hashlib
import os
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from trellis.runs.blob import (
    BlobCorrupt,
    BlobExists,
    BlobNotFound,
    FilesystemBlobStore,
    read,
    read_whole,
    sha256_hex,
)


async def _all(chunks: AsyncIterator[bytes]) -> bytes:
    return b"".join([chunk async for chunk in chunks])


async def test_a_put_reads_back_once_and_is_never_overwritten(tmp_path: Path) -> None:
    store = FilesystemBlobStore(tmp_path)
    stored = await store.put("t/blobs/a", b"bytes", content_type="text/plain")
    assert (stored.size, stored.sha256) == (5, sha256_hex(b"bytes"))
    assert await _all(read(store, "t/blobs/a", sha256=stored.sha256, size=5)) == b"bytes"
    assert await read_whole(store, "t/blobs/a", sha256=stored.sha256, size=5) == b"bytes"
    with pytest.raises(BlobCorrupt):
        await read_whole(store, "t/blobs/a", sha256=stored.sha256, size=4)
    with pytest.raises(BlobExists):
        await store.put("t/blobs/a", b"other", content_type="text/plain")
    with pytest.raises(BlobCorrupt):
        await _all(read(store, "t/blobs/a", sha256=stored.sha256, size=6))
    await store.delete("t/blobs/a")
    await store.delete("t/blobs/a")
    with pytest.raises(BlobNotFound):
        await _all(store.chunks("t/blobs/a"))
    with pytest.raises(BlobNotFound):
        await store.get("t/blobs/a")
    await store.aclose()


async def test_a_stream_is_written_as_it_arrives(tmp_path: Path) -> None:
    async def parts() -> AsyncIterator[bytes]:
        yield b"one "
        yield b"two"

    store = FilesystemBlobStore(tmp_path)
    stored = await store.put_stream("t/s", parts(), content_type="text/plain")
    assert (stored.size, stored.sha256) == (7, sha256_hex(b"one two"))
    assert await _all(store.chunks("t/s")) == b"one two"


async def test_a_stream_that_fails_leaves_nothing_behind(tmp_path: Path) -> None:
    async def broken() -> AsyncIterator[bytes]:
        yield b"half"
        raise OSError("the client went away")

    store = FilesystemBlobStore(tmp_path)
    with pytest.raises(OSError, match="went away"):
        await store.put_stream("t/x", broken(), content_type="text/plain")
    assert not [f for _, _, files in os.walk(tmp_path) for f in files], "nothing is left"


async def test_read_skips_empty_chunks_and_an_empty_object_reads_as_nothing() -> None:
    class Chunks:
        def __init__(self, *parts: bytes) -> None:
            self._parts = parts

        async def chunks(self, key: str) -> AsyncIterator[bytes]:
            for part in self._parts:
                yield part

    data = b"abcdef"
    sha = hashlib.sha256(data).hexdigest()
    store = Chunks(b"", b"abc", b"", b"def", b"")
    assert await _all(read(store, "k", sha256=sha, size=6)) == data  # pyright: ignore[reportArgumentType]
    empty = hashlib.sha256(b"").hexdigest()
    assert await _all(read(Chunks(), "k", sha256=empty, size=0)) == b""  # pyright: ignore[reportArgumentType]


def test_the_filesystem_store_refuses_keys_that_leave_its_root(tmp_path: Path) -> None:
    store = FilesystemBlobStore(tmp_path)
    for key in ("../escape", "a//b", "", "a/./b"):
        with pytest.raises(ValueError, match="invalid blob key"):
            store._path(key)


async def test_a_write_is_durable_its_directories_fsynced_after_the_link(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A crash cannot be staged here; what can be checked is the order of what is made
    durable: the file before its link, then the directory holding the new name, and the
    parent of every directory the write created (each a new name too)."""
    synced: list[Path] = []
    fsync = os.fsync

    def record(fd: int) -> None:
        synced.append(Path(os.readlink(f"/proc/self/fd/{fd}")))
        fsync(fd)

    monkeypatch.setattr(os, "fsync", record)
    store = FilesystemBlobStore(tmp_path / "root")
    (tmp_path / "root").mkdir()
    await store.put("a/b/one", b"1", content_type="text/plain")
    root = (tmp_path / "root").resolve()
    file_synced, *dirs = synced
    assert file_synced.name.startswith(".tmp-"), "the bytes first, before the link"
    assert dirs == [root, root / "a", root / "a" / "b"]
    synced.clear()
    await store.put("a/b/two", b"2", content_type="text/plain")
    assert synced[1:] == [root / "a" / "b"], "nothing new but the name: its directory alone"
    synced.clear()

    async def body() -> AsyncIterator[bytes]:
        yield b"3"

    await store.put_stream("a/c/three", body(), content_type="text/plain")
    assert synced[1:] == [root / "a", root / "a" / "c"]
