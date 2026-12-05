"""Incremental IMS storage and its local-only API."""
import csv
import io
import json
import subprocess
import sys
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import SkipTest, TestCase
from unittest.mock import patch
from urllib.parse import quote

if find_spec("duckdb") is None:
    raise SkipTest("Local IMS dataset tests require the optional DuckDB monitor dependency.")

import duckdb
import pandas as pd
from fastapi.testclient import TestClient

from realestate_analytics.api.config import Settings
from realestate_analytics.api.dependencies import get_repository
from realestate_analytics.api.ims_dataset import (
    CSV_COLUMNS, InvalidCSV, MappingFilesUnavailable, cached_report, dataset_status,
    refresh_report, upload_csvs,
)
from realestate_analytics.api.main import app


def csv_body(*rows, columns=CSV_COLUMNS):
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, fieldnames=columns)
    writer.writeheader()
    writer.writerows(rows)
    return stream.getvalue().encode("utf-8")


def listing(**changes):
    return dict(dict(Province="ON", MLSID="007", MLSNumber="a001", WrittenDate="2026-01-14T00:00:00",
                     Type="Residential", SubType="Detached", Style="Bungalow", SoldPrice="425000.50"), **changes)


class TestImsDataset(TestCase):
    def setUp(self):
        temporary = TemporaryDirectory(prefix="ims-dataset-fixtures-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.db = self.root / "ims.duckdb"
        self.cache = self.root / "cache"
        self.cache.mkdir()
        self.base = self.cache / "ims_property_type_mapping_v4_df"
        self._base_mapping("DETACHED")
        pd.DataFrame([("Residential", "Duplex", "Bungalow", "OTHER")],
                     columns=["Type", "SubType", "Style", "propertyType"]).to_feather(
                         self.cache / "ims_property_type_lookup_df")

    def _base_mapping(self, prop):
        pd.DataFrame([("Residential", "Detached", "Bungalow", prop)],
                     columns=["Type", "SubType", "Style", "Inferred"]).to_feather(self.base)

    def _file(self, name, *rows, columns=CSV_COLUMNS):
        path = self.root / name
        path.write_bytes(csv_body(*rows, columns=columns))
        return (name, path)

    def _upload(self, *files):
        return upload_csvs(self.db, files, self.root / "spill")

    def test_preserves_raw_columns_and_order_and_distinguishes_same_number(self):
        earlier = self._file("earlier.csv", listing(MLSNumber="A001", Address="older"),
                             listing(Address="within-file winner"), listing(Province="AB"),
                             listing(MLSID="7"), listing(WrittenDate="2025-01-14"))
        extra = 'Future " field'
        newest = self._file("newest.csv", {**listing(Province="on", Address="1 Street, Unit 2\nNext line", Baths="1.5"),
                                            extra: "0012"}, columns=[extra, *reversed(CSV_COLUMNS)])
        status = self._upload(earlier, newest)
        self.assertEqual((status["row_count"], status["written_date_start"], status["written_date_end"]),
                         (4, "2025-01-14", "2026-01-14"))
        self.assertEqual(status["last_upload"]["batch_duplicates"], 2)
        with duckdb.connect(str(self.db), read_only=True) as reader:
            all_columns = {row[1] for row in reader.execute("PRAGMA table_info('ims_sold_listings')").fetchall()}
            self.assertTrue(set(CSV_COLUMNS).issubset(all_columns))
            row = reader.execute("""SELECT Province, MLSID, MLSNumber, Address, County, extra_fields,
                source_file, source_row, sold_price, bath_count FROM ims_sold_analysis
                WHERE province_key='on' AND mlsid_key='007' AND sale_year=2026""").fetchone()
            self.assertEqual(row[:8], ("on", "007", "a001", "1 Street, Unit 2\nNext line", "", {extra: "0012"}, "newest.csv", 1))
            self.assertEqual(tuple(map(str, row[8:])), ("425000.50", "1.50"))
        reopened = subprocess.check_output([sys.executable, "-B", "-c",
            "from pathlib import Path; from sys import argv; from realestate_analytics.api.ims_dataset import dataset_status; print(dataset_status(Path(argv[1]))['row_count'])",
            str(self.db)], text=True, timeout=30)
        self.assertEqual(reopened.strip(), "4")

    def test_revision_and_report_update_on_same_count_correction(self):
        original = self._file("batch.csv", listing(Address="first"), listing(Address="last"))
        first = self._upload(original)
        initial_report = refresh_report(self.db, self.cache)
        self.assertEqual(initial_report["report"]["rows"][0]["SubType"], "Detached")
        self.assertFalse(cached_report(self.db, self.cache)["stale"])
        amended = self._file("correction.csv", listing(WrittenDate="2026-02-05", SubType="Duplex"))
        second = self._upload(amended)
        self.assertEqual((first["row_count"], second["row_count"], second["dataset_revision"]), (1, 1, 2))
        self.assertEqual(second["last_upload"]["changed"], 1)
        self.assertEqual(second["written_date_start"], "2026-02-05")
        self.assertTrue(cached_report(self.db, self.cache)["stale"])
        revised = refresh_report(self.db, self.cache)
        self.assertEqual(revised["report"]["mlsid_breakdown"]["rows"][0]["SubType"], "Duplex")
        self.assertEqual(revised["status"]["report_revision"], 2)
        replayed = self._upload(amended)
        self.assertEqual((replayed["dataset_revision"], replayed["last_upload"]["unchanged"]), (2, 1))
        self.assertEqual(refresh_report(self.db, self.cache)["report"]["read_at"], revised["report"]["read_at"])
        self._base_mapping("OTHER")
        self.assertTrue(cached_report(self.db, self.cache)["stale"])
        self.base.unlink()
        with self.assertRaises(MappingFilesUnavailable):
            refresh_report(self.db, self.cache)
        self.assertEqual(cached_report(self.db, self.cache)["report"]["read_at"], revised["report"]["read_at"])

    def test_bad_batch_preserves_prior_store_and_reports_file_and_record(self):
        self.assertEqual(dataset_status(self.db)["row_count"], 0)
        self.assertFalse(self.db.exists())
        prior = self._upload(self._file("good.csv", listing()))
        valid = self._file("new.csv", listing(MLSNumber="new"))
        invalid = self._file("invalid.csv", listing(), listing(WrittenDate="2026-02-30"))
        with self.assertRaisesRegex(InvalidCSV, "invalid.csv: data row 2"):
            self._upload(valid, invalid)
        self.assertEqual(dataset_status(self.db), prior)
        bad_header = self._file("bad-header.csv", {"Province": "ON"}, columns=["Province"])
        with self.assertRaisesRegex(InvalidCSV, "bad-header.csv: missing columns"):
            self._upload(valid, bad_header)
        self.assertEqual(dataset_status(self.db), prior)

    def test_local_route_upload_and_report_without_es(self):
        settings = Settings(api_key="unused", ims_duckdb_path=self.db, analytics_cache_dir=self.cache)
        override = {get_repository: lambda: SimpleNamespace(settings=settings)}
        folder = self.root / "tmp"
        folder.mkdir()
        home = patch.object(Path, "home", new=classmethod(lambda cls: self.root))
        with patch.dict(app.dependency_overrides, override), home:
            client = TestClient(app)
            url = "/api/v1/ims-dataset"
            self.assertEqual(client.get(f"{url}/status").json()["row_count"], 0)
            body = csv_body(listing())
            headers = {"Content-Type": "application/vnd.ims.csv-batch", "X-IMS-CSV-Sizes": str(len(body)),
                       "X-IMS-CSV-Names": quote(json.dumps(["initial.csv"]))}
            self.assertEqual(client.post(f"{url}/uploads", headers=headers, content=body[:-1]).status_code, 422)
            result = client.post(f"{url}/uploads", headers=headers, content=body)
            self.assertEqual(result.status_code, 200, result.text)
            self.assertEqual(result.json()["row_count"], 1)
            self.assertIsNone(client.get(f"{url}/report").json()["report"])
            refresh = client.post(f"{url}/report/refresh")
            self.assertEqual(refresh.status_code, 200, refresh.text)
            self.assertEqual(refresh.json()["report"]["source_index"], "local_ims_duckdb")
            self.assertEqual(client.get(f"{url}/report").json(), refresh.json())
            self.assertEqual(list(folder.iterdir()), [])
