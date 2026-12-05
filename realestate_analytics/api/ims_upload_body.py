"""Shared streaming transport for length-framed IMS CSV uploads."""
import errno

from anyio import to_thread
from fastapi import HTTPException


def csv_byte_lengths(request, max_files):
    sizes = request.headers.get("x-ims-csv-sizes")
    if sizes is None:
        return None
    parts = sizes.split(",")
    if not 1 <= len(parts) <= max_files or any(
        not part.isascii() or not part.isdecimal() or len(part) > 19 or int(part) == 0 for part in parts
    ):
        raise HTTPException(status_code=422, detail=f"Send the byte lengths of 1 to {max_files} non-empty CSVs")
    return [int(part) for part in parts]


async def stream_csv_body(request, streams, lengths):
    index = 0
    remaining = lengths[0] if lengths else 0
    mismatch = "CSV byte lengths do not match the uploaded body"
    try:
        async for block in request.stream():
            if lengths is None:
                await to_thread.run_sync(streams[0].write, block)
                continue
            offset = 0
            while offset < len(block):
                if index == len(lengths):
                    raise HTTPException(status_code=422, detail=mismatch)
                size = min(remaining, len(block) - offset)
                await to_thread.run_sync(streams[index].write, memoryview(block)[offset:offset + size])
                offset += size
                remaining -= size
                if remaining == 0:
                    index += 1
                    if index < len(lengths):
                        remaining = lengths[index]
    except OSError as exc:
        if exc.errno in {errno.ENOSPC, errno.EDQUOT}:
            raise HTTPException(status_code=507, detail="Not enough temporary disk space for the IMS upload") from exc
        raise
    if lengths is not None and index != len(lengths):
        raise HTTPException(status_code=422, detail=mismatch)
