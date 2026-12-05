"""Routes for the opt-in local IMS dataset."""
import asyncio
import json
from contextlib import ExitStack
from pathlib import Path
from shutil import disk_usage
from tempfile import TemporaryDirectory
from urllib.parse import unquote

from anyio import to_thread
from fastapi import APIRouter, Depends, HTTPException, Request

from .dependencies import get_repository
from .ims_mapping_schemas import DatasetReport, DatasetStatus
from .ims_upload_body import csv_byte_lengths, stream_csv_body


router = APIRouter(prefix="/api/v1/ims-dataset", tags=["Local IMS dataset"])
_write_lock = asyncio.Lock()


def _store(repository):
    path = repository.settings.ims_duckdb_path
    if path is None:
        raise HTTPException(status_code=503, detail="Set IMS_DUCKDB_PATH in the local FastAPI environment.")
    try:
        from . import ims_dataset
    except ImportError as exc:
        raise HTTPException(status_code=503, detail="The local IMS dataset requires the optional monitor DuckDB dependencies.") from exc
    return path, ims_dataset


async def _run(store, operation, *args):
    try:
        return await to_thread.run_sync(operation, *args)
    except store.InvalidCSV as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except store.MappingFilesUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except (store.duckdb.IOException, OSError) as exc:
        raise HTTPException(status_code=503, detail="Could not access the local IMS DuckDB file. Check the configured path and close any other writer.") from exc


def _filenames(header, count):
    try:
        names = json.loads(unquote(header or "", errors="strict"))
    except ValueError:
        names = None
    if not isinstance(names, list) or len(names) != count or any(
        not isinstance(name, str) or len(name) > 255 or not name.lower().endswith(".csv")
        or any(char in name for char in ("/", chr(92), chr(0), chr(13), chr(10))) for name in names
    ):
        raise HTTPException(status_code=422, detail="Send one valid CSV filename for each uploaded file.")
    return names


@router.get("/status", response_model=DatasetStatus)
async def status(repository=Depends(get_repository)):
    path, store = _store(repository)
    return await _run(store, store.dataset_status, path)


@router.post("/uploads", response_model=DatasetStatus)
async def upload(request: Request, repository=Depends(get_repository)):
    path, store = _store(repository)
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/vnd.ims.csv-batch":
        raise HTTPException(status_code=415, detail="Send an IMS CSV batch.")
    lengths = csv_byte_lengths(request, store.MAX_CSV_FILES)
    if lengths is None:
        raise HTTPException(status_code=422, detail="CSV batches require X-IMS-CSV-Sizes.")
    names = _filenames(request.headers.get("x-ims-csv-names"), len(lengths))
    if _write_lock.locked():
        raise HTTPException(status_code=409, detail="An IMS upload or report rebuild is already running.")
    async with _write_lock:
        directory = Path.home() / "tmp"
        await to_thread.run_sync(lambda: directory.mkdir(parents=True, exist_ok=True))
        if sum(lengths) > (await to_thread.run_sync(disk_usage, directory)).free:
            raise HTTPException(status_code=507, detail="Not enough temporary disk space for the IMS upload.")
        with TemporaryDirectory(prefix="ims-upload-", dir=directory) as temporary, ExitStack() as handles:
            root = Path(temporary)
            files = [(name, root / f"{index}.csv") for index, name in enumerate(names)]
            streams = [handles.enter_context(file.open("wb")) for _, file in files]
            await stream_csv_body(request, streams, lengths)
            handles.close()
            return await _run(store, store.upload_csvs, path, files, root / "spill")


@router.get("/report", response_model=DatasetReport)
async def report(repository=Depends(get_repository)):
    path, store = _store(repository)
    return await _run(store, store.cached_report, path, repository.settings.analytics_cache_dir)


@router.post("/report/refresh", response_model=DatasetReport)
async def refresh(repository=Depends(get_repository)):
    path, store = _store(repository)
    if _write_lock.locked():
        raise HTTPException(status_code=409, detail="An IMS upload or report rebuild is already running.")
    async with _write_lock:
        return await _run(store, store.refresh_report, path, repository.settings.analytics_cache_dir)
