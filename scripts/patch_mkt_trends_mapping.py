"""
One-off: add metrics.median_sold_minus_ask nested field to rlp_mkt_trends_current.

Idempotent: no-op if already mapped. Preserves existing _meta (notably
_meta.new_ims_just_imported) — the PUT body contains no _meta key, and the
script snapshots _meta before/after to confirm it was not clobbered.

This script is one-shot per environment; it is NOT wired into any scheduled run.

Usage:
  # local ES (plain http, no API key)
  python scripts/patch_mkt_trends_mapping.py --config scripts/prod_config.yaml \\
    --es_host localhost --es_port 9200

  # PROD (direct, IP-whitelisted; no SSH tunnel)
  python scripts/patch_mkt_trends_mapping.py --config scripts/prod_config.yaml

Optional flags:
  --dry-run   print the planned PUT body and exit without applying
  --yes       skip the interactive confirmation prompt
"""
import argparse
import json
import logging
import os
import sys
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv, find_dotenv

from realestate_analytics.etl.run_utils import load_config, send_etl_error_alert
from realestate_analytics.data.es import Datastore

DEFAULT_ES_HOST = "localhost"
DEFAULT_ES_PORT = 9200
DEFAULT_LOG_LEVEL = "INFO"
JOB_ID = "patch_mkt_trends_mapping"

FIELD_NAME = "median_sold_minus_ask"
FIELD_MAPPING = {
  "type": "nested",
  "properties": {
    "month": {"type": "date", "format": "yyyy-MM"},
    "value": {"type": "float"},
  },
}

# NOTE: no _meta key — PUT _mapping replaces _meta as a whole, so omitting it
# leaves existing _meta (including new_ims_just_imported) untouched.
PUT_MAPPING_BODY = {
  "properties": {
    "metrics": {
      "properties": {
        FIELD_NAME: FIELD_MAPPING,
      }
    }
  }
}


def get_script_dir():
  return Path(__file__).resolve().parent


def _resolve_single_backing_index(datastore) -> str:
  """Return the single backing index behind the mkt_trends alias; raise if not exactly one."""
  alias = datastore.es.indices.get_alias(name=datastore.mkt_trends_index_name)
  if len(alias) != 1:
    raise ValueError(
      f"Expected alias '{datastore.mkt_trends_index_name}' to resolve to exactly one "
      f"backing index, got {list(alias)}"
    )
  (backing_index,) = alias.keys()
  return backing_index


def _get_existing_field_type(datastore) -> str:
  """
  Return the current ES type of metrics.<FIELD_NAME>, or '' if the field is absent.
  Raises if the alias resolves to != 1 index.
  """
  mapping = datastore.es.indices.get_mapping(index=datastore.mkt_trends_index_name)
  if len(mapping) != 1:
    raise ValueError(
      f"Expected '{datastore.mkt_trends_index_name}' to resolve to exactly one "
      f"backing index, got {list(mapping)}"
    )
  (index_body,) = mapping.values()
  metrics_props = (index_body.get('mappings', {})
                   .get('properties', {})
                   .get('metrics', {})
                   .get('properties', {}))
  existing = metrics_props.get(FIELD_NAME)
  return existing.get('type', '') if existing else ''


def _verify_field_mapped(datastore) -> None:
  """Re-fetch mapping and assert new field is present with the expected nested shape."""
  mapping = datastore.es.indices.get_mapping(index=datastore.mkt_trends_index_name)
  (index_body,) = mapping.values()
  metrics_props = index_body['mappings']['properties']['metrics']['properties']
  got = metrics_props.get(FIELD_NAME)
  if got is None:
    raise RuntimeError(f"Post-apply: metrics.{FIELD_NAME} not found in mapping.")
  if got.get('type') != 'nested':
    raise RuntimeError(
      f"Post-apply: metrics.{FIELD_NAME}.type = {got.get('type')!r}, expected 'nested'."
    )
  want_props = FIELD_MAPPING['properties']
  got_props = got.get('properties', {})
  if got_props.get('month') != want_props['month']:
    raise RuntimeError(
      f"Post-apply: metrics.{FIELD_NAME}.properties.month = {got_props.get('month')!r}, "
      f"expected {want_props['month']!r}."
    )
  if got_props.get('value') != want_props['value']:
    raise RuntimeError(
      f"Post-apply: metrics.{FIELD_NAME}.properties.value = {got_props.get('value')!r}, "
      f"expected {want_props['value']!r}."
    )


def main():
  load_dotenv(find_dotenv())

  parser = argparse.ArgumentParser(
    description=f"Add metrics.{FIELD_NAME} nested field to the mkt_trends index (one-off, idempotent)"
  )
  parser.add_argument("--config", required=True, help="Path to the YAML configuration file")
  parser.add_argument("--es_host", help="Elasticsearch host (overrides config)")
  parser.add_argument("--es_port", type=int, help="Elasticsearch port (overrides config)")
  parser.add_argument(
    "--log_level",
    choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
    help="Logging level",
  )
  parser.add_argument("--yes", action="store_true", help="Skip the interactive confirmation prompt")
  parser.add_argument("--dry-run", action="store_true",
                      help="Show the planned PUT body and exit without applying")
  args = parser.parse_args()

  config_path = Path(args.config).resolve()
  if not config_path.exists():
    print(f"Configuration file not found: {config_path}. Exiting.")
    sys.exit(1)
  config = load_config(config_path)

  es_host = args.es_host or config.get('es_host') or DEFAULT_ES_HOST
  es_port = args.es_port or config.get('es_port') or DEFAULT_ES_PORT
  log_level = args.log_level or config.get('log_level') or DEFAULT_LOG_LEVEL
  api_key = os.getenv('RLP_LISTING_ES_API_KEY')   # None on local; set in .env on PROD

  log_filename = get_script_dir() / f"{JOB_ID}.log"
  logging.basicConfig(
    filename=str(log_filename),
    level=log_level,
    format='%(asctime)s [%(levelname)s] [Logger: %(name)s]: %(message)s',
    filemode='a',
  )
  logging.getLogger('elasticsearch').setLevel(logging.WARNING)
  logging.info(f"Starting {JOB_ID} at {datetime.now().isoformat()} against {es_host}:{es_port}")

  try:
    datastore = Datastore(host=es_host, port=es_port, api_key=api_key)

    backing_index = _resolve_single_backing_index(datastore)
    print(f"Target: {es_host}:{es_port}, alias '{datastore.mkt_trends_index_name}' -> '{backing_index}'")
    logging.info(f"Alias resolves to backing index '{backing_index}'")

    # Snapshot _meta BEFORE. Guards against clobbering the other team's
    # new_ims_just_imported handshake flag.
    meta_before = datastore.get_mkt_trends_meta()
    print(f"_meta before: {meta_before}")
    logging.info(f"_meta before: {meta_before}")

    # Idempotency check
    existing_type = _get_existing_field_type(datastore)
    if existing_type == 'nested':
      msg = f"metrics.{FIELD_NAME} is already mapped as 'nested'. No-op."
      print(msg)
      logging.info(msg)
      return
    if existing_type:
      raise ValueError(
        f"Field metrics.{FIELD_NAME} already exists but has type {existing_type!r}, "
        f"not 'nested'. Reindex is required to change a field's type; aborting."
      )

    # Dry-run: print body and exit
    if args.dry_run:
      print("\n--- DRY RUN: would apply the following PUT body ---")
      print(json.dumps(PUT_MAPPING_BODY, indent=2))
      print("\n(No _meta key in body, so existing _meta would be preserved.)")
      logging.info("Dry-run requested; not applying.")
      return

    # Confirm
    print("\nPlanned PUT body (no _meta key — existing _meta will be preserved):")
    print(json.dumps(PUT_MAPPING_BODY, indent=2))
    if not args.yes:
      resp = input(
        f"\nApply to {es_host}:{es_port} / alias '{datastore.mkt_trends_index_name}'? [y/N] "
      )
      if resp.strip().lower() not in {'y', 'yes'}:
        print("Aborted by user.")
        logging.info("Aborted by user.")
        return

    # Apply
    datastore.es.indices.put_mapping(
      index=datastore.mkt_trends_index_name,
      body=PUT_MAPPING_BODY,
    )
    logging.info(f"Applied put_mapping for metrics.{FIELD_NAME}")

    # Verify the new field
    _verify_field_mapped(datastore)
    logging.info(f"Verified metrics.{FIELD_NAME} is mapped as nested with expected properties.")

    # Verify _meta preserved (the critical guardrail)
    meta_after = datastore.get_mkt_trends_meta()
    logging.info(f"_meta after: {meta_after}")
    if meta_after != meta_before:
      raise RuntimeError(
        f"_meta changed unexpectedly. before={meta_before} after={meta_after}. "
        f"The other team's handshake flag may have been clobbered — investigate."
      )

    msg = (f"Successfully added metrics.{FIELD_NAME} to '{backing_index}'. "
           f"_meta preserved: {meta_after}")
    print(msg)
    logging.info(msg)

  except Exception as e:
    logging.exception(f"{JOB_ID} failed: {e}")
    print(f"{JOB_ID} failed: {e}")
    send_etl_error_alert(JOB_ID, f"Patch mkt_trends mapping with metrics.{FIELD_NAME}", str(e))
    sys.exit(1)


if __name__ == "__main__":
  main()
