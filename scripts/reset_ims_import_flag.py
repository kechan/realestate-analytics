"""
Reset the mkt_trends index `_meta.new_ims_just_imported` flag to False.

Run once, unconditionally, right after the historic-metrics (SoldMedianMetricsProcessor) province loop in
scripts/run_all_etl.sh - regardless of whether individual province runs succeeded (provinces stay decoupled;
a failed province's `sold_metrics_last_updated` is patched manually if needed).

Protocol: the IMS import workflow sets the flag True after a fully successful IMS import; while True, each
province run stamps `sold_metrics_last_updated` on its own docs; this script then sets it back to False.

If the flag is not True (False, missing key, or no `_meta`), nothing is written.
On failure: logs, sends an email alert, exits 1. The flag then stays True, so the next night's province
runs would stamp again with that night's date - the alert is the cue to reset it (rerun this script).

Usage:
  python scripts/reset_ims_import_flag.py --config scripts/prod_config.yaml
"""
import argparse
import logging, sys, os
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv, find_dotenv

from realestate_analytics.etl.run_utils import load_config, send_etl_error_alert
from realestate_analytics.data.es import Datastore

DEFAULT_ES_HOST = "localhost"
DEFAULT_ES_PORT = 9200
DEFAULT_LOG_LEVEL = "INFO"
JOB_ID = "reset_ims_import_flag"


def get_script_dir():
  return Path(__file__).resolve().parent


def main():
  load_dotenv(find_dotenv())

  parser = argparse.ArgumentParser(description="Reset _meta.new_ims_just_imported to False on the mkt_trends index")
  parser.add_argument("--config", required=True, help="Path to the YAML configuration file")
  parser.add_argument("--es_host", help="Elasticsearch host")
  parser.add_argument("--es_port", type=int, help="Elasticsearch port")
  parser.add_argument("--log_level", choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"], help="Logging level")
  args = parser.parse_args()

  config_path = Path(args.config).resolve()
  if not config_path.exists():
    print(f"Configuration file not found: {config_path}. Exiting.")
    sys.exit(1)
  config = load_config(config_path)

  es_host = args.es_host or config.get('es_host') or DEFAULT_ES_HOST
  es_port = args.es_port or config.get('es_port') or DEFAULT_ES_PORT
  log_level = args.log_level or config.get('log_level') or DEFAULT_LOG_LEVEL
  api_key = os.getenv('RLP_LISTING_ES_API_KEY')   # None on local/UAT; set in .env on prod

  log_filename = get_script_dir() / f"{JOB_ID}.log"
  logging.basicConfig(
    filename=str(log_filename),
    level=log_level,
    format='%(asctime)s [%(levelname)s] [Logger: %(name)s]: %(message)s',
    filemode='a'
  )
  logging.getLogger('elasticsearch').setLevel(logging.WARNING)
  logging.info(f"Starting {JOB_ID} at {datetime.now().isoformat()} against {es_host}:{es_port}")

  try:
    datastore = Datastore(host=es_host, port=es_port, api_key=api_key)
    key = Datastore.NEW_IMS_JUST_IMPORTED_KEY
    if datastore.is_new_ims_just_imported():
      datastore.set_mkt_trends_meta_key(key, False)
      msg = f"_meta.{key} was True; reset to False."
    else:
      msg = f"_meta.{key} is not True; nothing to reset."
    logging.info(msg)
    print(msg)
  except Exception as e:
    logging.exception(f"{JOB_ID} failed: {e}")
    print(f"{JOB_ID} failed: {e}")
    send_etl_error_alert(JOB_ID, "Reset _meta.new_ims_just_imported on mkt_trends index", str(e))
    sys.exit(1)


if __name__ == "__main__":
  main()
