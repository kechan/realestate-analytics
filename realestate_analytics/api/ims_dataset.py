"""Local IMS sold-listing storage, owned exclusively by the monitoring app."""

import csv
import hashlib
import json
import marshal
import re
from contextlib import contextmanager
from datetime import datetime, timezone

import duckdb
from pandas._libs.parsers import STR_NA_VALUES

from .ims_csv_preview import (
    MAX_CSV_FILES, MAX_CSV_ROWS, InvalidCSV, MappingFilesUnavailable, _clean,
    mapping_report_from_counts,
)
from .ims_mapper_adapter import apply_provincial_exception, mapper_version


CSV_COLUMNS = (
    "MLSNumber", "MLSID", "Address", "City", "FSACity", "County", "Province", "PostalCode",
    "Country", "FSA", "CityProvince", "District", "Community", "ListPrice", "SoldPrice",
    "SoldOverAsk", "ListingSellingPriceDiff", "ListPricePercentOfSold", "SoldPricePercentOfList",
    "ListingDate", "DaysOnMarket", "WrittenDate", "Latitude", "Longitude", "SquareFoot",
    "Bedrooms", "Baths", "IsLuxuryListed", "IsLuxurySold", "Garage", "YearBuilt", "CLASA",
    "Type", "SubType", "Style",
)
KEY = ("province_key", "mlsid_key", "mlsnumber_key", "sale_year")
PROVENANCE = ("source_batch", "source_file", "source_file_index", "source_row")
MAPPING_FILES = ("ims_property_type_mapping_v4_df", "ims_property_type_lookup_df")
REPORT_FORMAT_VERSION = b"ims-duckdb-report-1"


def _quote(identifier):
    return '"' + identifier.replace('"', '""') + '"'


RAW_SQL = ", ".join(map(_quote, CSV_COLUMNS))
KEY_SQL = ", ".join(KEY)
KEY_CONDITION = " AND ".join(f"saved.{column} = incoming.{column}" for column in KEY)
PAYLOAD = (*CSV_COLUMNS, "extra_fields", "payload_hash", "written_date", *PROVENANCE)
UPDATE_SQL = ", ".join(f"{_quote(column)} = incoming.{_quote(column)}" for column in PAYLOAD)


def _initialize(db):
    raw_columns = ", ".join(f"{_quote(column)} VARCHAR" for column in CSV_COLUMNS)
    db.execute(f"""CREATE TABLE IF NOT EXISTS ims_sold_listings (
        {raw_columns}, extra_fields MAP(VARCHAR, VARCHAR) NOT NULL, payload_hash VARCHAR NOT NULL,
        written_date DATE NOT NULL, province_key VARCHAR NOT NULL, mlsid_key VARCHAR NOT NULL,
        mlsnumber_key VARCHAR NOT NULL, sale_year SMALLINT NOT NULL,
        source_batch BIGINT NOT NULL, source_file VARCHAR NOT NULL,
        source_file_index INTEGER NOT NULL, source_row BIGINT NOT NULL,
        PRIMARY KEY ({KEY_SQL})
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS ims_upload_batches (
        batch_id BIGINT PRIMARY KEY, uploaded_at TIMESTAMPTZ NOT NULL, files VARCHAR[] NOT NULL,
        input_rows BIGINT NOT NULL, batch_duplicates BIGINT NOT NULL, inserted BIGINT NOT NULL,
        changed BIGINT NOT NULL, unchanged BIGINT NOT NULL, dataset_revision BIGINT NOT NULL
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS ims_mapping_report (
        slot INTEGER PRIMARY KEY CHECK (slot = 1), dataset_revision BIGINT NOT NULL,
        mapping_fingerprint VARCHAR NOT NULL, generated_at TIMESTAMPTZ NOT NULL, body JSON NOT NULL
    )""")
    db.execute("""CREATE VIEW IF NOT EXISTS ims_sold_analysis AS SELECT
        * EXCLUDE (payload_hash),
        CASE WHEN regexp_matches(ListingDate, '^[0-9]{4}-[0-9]{2}-[0-9]{2}([T ]|$)')
             THEN try_cast(left(ListingDate, 10) AS DATE) END AS listing_date,
        try_cast(ListPrice AS DECIMAL(18, 2)) AS list_price,
        try_cast(SoldPrice AS DECIMAL(18, 2)) AS sold_price,
        try_cast(SquareFoot AS DECIMAL(18, 2)) AS square_foot,
        try_cast(Bedrooms AS DECIMAL(8, 2)) AS bedroom_count,
        try_cast(Baths AS DECIMAL(8, 2)) AS bath_count,
        try_cast(Latitude AS DOUBLE) AS latitude_degrees,
        try_cast(Longitude AS DOUBLE) AS longitude_degrees
        FROM ims_sold_listings""")


@contextmanager
def _open(path, write=False, temp_dir=None):
    if not write and not path.is_file():
        yield None
        return
    db = duckdb.connect(str(path), config={"threads": 4})
    try:
        db.execute("SET TimeZone = 'UTC'")
        if temp_dir is not None:
            db.execute("SET temp_directory = ?", [str(temp_dir)])
        yield db
    finally:
        db.close()


def _has_store(db):
    return db is not None and db.execute("""SELECT count(*) FROM information_schema.tables
        WHERE table_schema = 'main' AND table_name = 'ims_upload_batches'""").fetchone()[0] == 1


def _record(cursor):
    row = cursor.fetchone()
    if row is None:
        return None
    return {column[0]: value.isoformat() if hasattr(value, "isoformat") else value
            for column, value in zip(cursor.description, row)}


def _status(db):
    if not _has_store(db):
        return dict(row_count=0, written_date_start=None, written_date_end=None,
                    dataset_revision=0, last_upload=None, report_revision=None, report_generated_at=None)
    last = _record(db.execute("SELECT * FROM ims_upload_batches ORDER BY batch_id DESC LIMIT 1"))
    report = _record(db.execute("SELECT dataset_revision, generated_at FROM ims_mapping_report"))
    status = _record(db.execute("""SELECT count(*) AS row_count, min(written_date) AS written_date_start,
        max(written_date) AS written_date_end FROM ims_sold_listings"""))
    return dict(status, dataset_revision=last["dataset_revision"] if last else 0, last_upload=last,
                report_revision=report["dataset_revision"] if report else None,
                report_generated_at=report["generated_at"] if report else None)


def dataset_status(path):
    with _open(path) as db:
        if db is not None:
            db.execute("BEGIN TRANSACTION")
        return _status(db)


def _read_header(path, name):
    try:
        with path.open(encoding="utf-8-sig", newline="") as stream:
            header = [column.strip() for column in next(csv.reader(stream, strict=True))]
    except (UnicodeError, csv.Error, StopIteration) as exc:
        raise InvalidCSV(f"{name}: could not read the CSV header.") from exc
    if any(not column or '\x00' in column for column in header) or len(set(map(str.casefold, header))) != len(header):
        raise InvalidCSV(f"{name}: CSV headers must be nonempty and unique.")
    missing = [column for column in CSV_COLUMNS if column not in header]
    if missing:
        raise InvalidCSV(f"{name}: missing columns: {', '.join(missing)}.")
    return header


def _stage_file(db, path, name, index, batch_id, remaining_rows):
    header = _read_header(path, name)
    extra = sorted(set(header).difference(CSV_COLUMNS))
    extra_values = ("[" + ", ".join(f"raw.{_quote(column)}" for column in extra) + "]::VARCHAR[]"
                    if extra else "[]::VARCHAR[]")
    # Single-threaded CSV scans preserve file order, including quoted multiline records.
    try:
        db.execute(f"""INSERT INTO ims_stage
            SELECT {RAW_SQL}, extra_fields, sha256(to_json(row({RAW_SQL}, extra_fields))), written_date,
                lower(Province), lower(MLSID), lower(MLSNumber), year(written_date), ?, ?, ?,
                row_number() OVER ()
            FROM (
                SELECT {', '.join(f'raw.{_quote(column)}' for column in CSV_COLUMNS)},
                    map(?::VARCHAR[], {extra_values}) AS extra_fields,
                    CASE WHEN regexp_matches(raw.WrittenDate, '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}([T ]|$)')
                        THEN try_cast(left(raw.WrittenDate, 10) AS DATE) END AS written_date
                FROM read_csv(?, header=true, delim=',', all_varchar=true, parallel=false,
                    strict_mode=true, names=?, force_not_null=?) AS raw
                LIMIT ?
            ) AS parsed""", [batch_id, name, index, extra, str(path), header, header, remaining_rows + 1])
    except duckdb.InvalidInputException as exc:
        location = re.search(r"\bline (\d+)", str(exc))
        line = f" near line {location.group(1)}" if location else ""
        raise InvalidCSV(f"{name}: malformed CSV{line}. Check the delimiter, encoding, and column count.") from exc
    rows, bad_row = db.execute("""WITH missing_value AS (SELECT unnest(?::VARCHAR[]) AS value)
        SELECT count(*), min(source_row) FILTER (WHERE written_date IS NULL
        OR regexp_full_match(Province, '[[:space:]]*') OR Province IN (SELECT value FROM missing_value)
        OR regexp_full_match(MLSID, '[[:space:]]*') OR MLSID IN (SELECT value FROM missing_value)
        OR regexp_full_match(MLSNumber, '[[:space:]]*') OR MLSNumber IN (SELECT value FROM missing_value))
        FROM ims_stage WHERE source_file_index = ?""", [sorted(STR_NA_VALUES), index]).fetchone()
    if rows == 0:
        raise InvalidCSV(f"{name}: the CSV contains no data rows.")
    if rows > remaining_rows:
        raise InvalidCSV(f"CSV uploads support up to {MAX_CSV_ROWS:,} rows per batch.")
    if bad_row is not None:
        raise InvalidCSV(f"{name}: data row {bad_row} needs Province, MLSID, MLSNumber, and a valid WrittenDate.")
    return rows


def upload_csvs(path, files, temp_dir):
    """Publish a complete ordered batch or roll back all of its changes."""
    if not 1 <= len(files) <= MAX_CSV_FILES:
        raise InvalidCSV(f"Choose 1 to {MAX_CSV_FILES} IMS CSVs.")
    with _open(path, write=True, temp_dir=temp_dir) as db:
        db.execute("BEGIN")
        try:
            _initialize(db)
            previous = db.execute("""SELECT batch_id, dataset_revision FROM ims_upload_batches
                ORDER BY batch_id DESC LIMIT 1""").fetchone()
            batch_id, revision = (previous[0] + 1, previous[1]) if previous else (1, 0)
            db.execute("CREATE TEMP TABLE ims_stage AS SELECT * FROM ims_sold_listings LIMIT 0")
            input_rows = 0
            for index, (name, csv_path) in enumerate(files):
                input_rows += _stage_file(db, csv_path, name, index, batch_id, MAX_CSV_ROWS - input_rows)
            db.execute(f"""CREATE TEMP TABLE ims_winners AS SELECT * FROM ims_stage
                QUALIFY row_number() OVER (PARTITION BY {KEY_SQL}
                    ORDER BY source_file_index DESC, source_row DESC) = 1""")
            db.execute("DROP TABLE ims_stage")
            inserted, changed, unchanged = db.execute(f"""SELECT
                count(*) FILTER (WHERE saved.sale_year IS NULL),
                count(*) FILTER (WHERE saved.payload_hash <> incoming.payload_hash),
                count(*) FILTER (WHERE saved.payload_hash = incoming.payload_hash)
                FROM ims_winners incoming LEFT JOIN ims_sold_listings saved ON {KEY_CONDITION}""").fetchone()
            if changed:
                db.execute(f"""UPDATE ims_sold_listings saved SET {UPDATE_SQL}
                    FROM ims_winners incoming WHERE {KEY_CONDITION}
                    AND saved.payload_hash <> incoming.payload_hash""")
            if inserted:
                db.execute(f"""INSERT INTO ims_sold_listings SELECT incoming.* FROM ims_winners incoming
                    ANTI JOIN ims_sold_listings saved ON {KEY_CONDITION}""")
            revision += int(inserted + changed > 0)
            db.execute("INSERT INTO ims_upload_batches VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", [
                batch_id, datetime.now(timezone.utc), [name for name, _ in files], input_rows,
                input_rows - inserted - changed - unchanged, inserted, changed, unchanged, revision,
            ])
            db.execute("COMMIT")
        except Exception:
            db.execute("ROLLBACK")
            raise
        return _status(db)


def _mapping_fingerprint(cache_dir):
    if cache_dir is None:
        raise MappingFilesUnavailable("Set ANALYTICS_CACHE_DIR to the current IMS mapping files.")
    digest = hashlib.sha256(REPORT_FORMAT_VERSION)
    digest.update(mapper_version().encode())
    digest.update(marshal.dumps(apply_provincial_exception.__code__, 2))
    for name in MAPPING_FILES:
        try:
            digest.update(hashlib.sha256((cache_dir / name).read_bytes()).digest())
        except OSError as exc:
            raise MappingFilesUnavailable(f"The mapping file {name} is unavailable.") from exc
    return digest.hexdigest()


def _report(db, cache_dir):
    status = _status(db)
    if not status["row_count"]:
        return dict(status=status, report=None, stale=False, issue=None)
    cached = db.execute("SELECT dataset_revision, mapping_fingerprint, body FROM ims_mapping_report").fetchone()
    issue = None
    try:
        fingerprint = _mapping_fingerprint(cache_dir)
    except MappingFilesUnavailable as exc:
        fingerprint = None
        issue = str(exc)
    stale = not cached or cached[:2] != (status["dataset_revision"], fingerprint)
    return dict(status=status, report=json.loads(cached[2]) if cached else None, stale=stale, issue=issue)


def cached_report(path, cache_dir):
    with _open(path) as db:
        if db is not None:
            db.execute("BEGIN TRANSACTION")
        return _report(db, cache_dir)


def _build_report(db, row_count, cache_dir):
    fields = ["Type", "SubType", "Style", "Province"]
    grouped = db.execute("""SELECT Type, SubType, Style, Province, MLSID, count(*) AS count
        FROM ims_sold_listings GROUP BY ALL""").fetchdf()
    # Match CSV preview parsing and trimming without changing any stored source value.
    for column in fields:
        grouped[column] = grouped[column].mask(grouped[column].isin(STR_NA_VALUES))
    grouped[fields[:3]] = grouped[fields[:3]].transform(_clean)
    counts = grouped.groupby(fields, dropna=False, sort=False, as_index=False)["count"].sum()
    province = grouped["Province"].astype("string").str.strip().str.upper()
    grouped["Province"] = province.mask(province.eq(""))
    grouped["MLSID"] = grouped["MLSID"].astype("string").str.strip().str.lower()
    rows = grouped.groupby([*fields, "MLSID"], dropna=False, sort=False, as_index=False)["count"].sum()
    mlsid = {"missing_mlsid_count": 0, "rows": json.loads(rows.to_json(orient="records", force_ascii=False))}
    report = mapping_report_from_counts(counts, row_count, mlsid, cache_dir)
    report["source_index"] = "local_ims_duckdb"
    return report


def refresh_report(path, cache_dir):
    with _open(path) as db:
        result = _report(db, cache_dir)
        if not result["stale"]:
            return result
        if result["issue"]:
            raise MappingFilesUnavailable(result["issue"])
        fingerprint = _mapping_fingerprint(cache_dir)
        status = result["status"]
        report = _build_report(db, status["row_count"], cache_dir)
        if fingerprint != _mapping_fingerprint(cache_dir):
            raise MappingFilesUnavailable("Mapping files changed during computation. Retry the report.")
        generated_at = datetime.now(timezone.utc)
        db.execute("""INSERT INTO ims_mapping_report VALUES (1, ?, ?, ?, ?)
            ON CONFLICT (slot) DO UPDATE SET dataset_revision = excluded.dataset_revision,
                mapping_fingerprint = excluded.mapping_fingerprint, generated_at = excluded.generated_at,
                body = excluded.body""", [status["dataset_revision"], fingerprint, generated_at, json.dumps(report)])
        return dict(status=dict(status, report_revision=status["dataset_revision"],
                                report_generated_at=generated_at.isoformat()), report=report, stale=False, issue=None)
