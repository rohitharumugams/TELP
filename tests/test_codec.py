"""Frame codec."""

from __future__ import annotations

import asyncio

import pytest

from telp.protocol.codec import ProtocolError, read_frame, write_frame


@pytest.mark.asyncio
async def test_roundtrip_frame() -> None:
    reader_side = asyncio.StreamReader()

    class _Writer:
        def __init__(self) -> None:
            self.buf = bytearray()

        def write(self, data: bytes) -> None:
            self.buf.extend(data)
            reader_side.feed_data(data)

        async def drain(self) -> None:
            return None

    writer = _Writer()
    msg = {"op": "ping", "n": 1}
    await write_frame(writer, msg)  # type: ignore[arg-type]
    got = await read_frame(reader_side)
    assert got == msg


@pytest.mark.asyncio
async def test_rejects_non_object() -> None:
    reader = asyncio.StreamReader()

    class _Writer:
        def __init__(self) -> None:
            self.buf = bytearray()

        def write(self, data: bytes) -> None:
            reader.feed_data(data)

        async def drain(self) -> None:
            return None

    # craft a non-object root
    import json
    import struct

    payload = json.dumps([1, 2, 3]).encode()
    reader.feed_data(struct.pack("!I", len(payload)) + payload)
    with pytest.raises(ProtocolError, match="object"):
        await read_frame(reader)
