"""
Unit tests for the `sold_metrics_last_updated` feature:
  - Datastore mkt_trends `_meta` helpers (get / set-key / is_new_ims_just_imported)
  - SoldMedianMetricsProcessor stamp in load() (non-blocking, per-province)
  - scripts/reset_ims_import_flag.py

Fully mocked: no Elasticsearch (UAT/local/PROD), no cache, no .env, no email is sent.

Run (from the tests/ dir):
  python -m unittest test_sold_metrics_last_updated
"""
import importlib.util
import logging
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

import pandas as pd

from realestate_analytics.data.es import Datastore
from realestate_analytics.data.es_index_schemas import MKT_TRENDS_INDEX_MAPPING
import realestate_analytics.etl.historic_sold_median_metrics as hist_mod
from realestate_analytics.etl.historic_sold_median_metrics import SoldMedianMetricsProcessor

FIELD = 'sold_metrics_last_updated'
FLAG = 'new_ims_just_imported'
REPO_ROOT = Path(__file__).resolve().parent.parent

logging.disable(logging.CRITICAL)


def make_datastore(meta=None, n_indices=1):
  """Datastore without __init__ (no ES connection); es.indices.get_mapping returns the given _meta."""
  ds = object.__new__(Datastore)
  ds.logger = logging.getLogger('test')
  ds.mkt_trends_index_name = 'rlp_mkt_trends_current'
  ds.es = mock.Mock()
  mappings = {'properties': {}}
  if meta is not None:
    mappings['_meta'] = meta
  ds.es.indices.get_mapping.return_value = {f'rlp_mkt_trends_{i + 1}': {'mappings': mappings} for i in range(n_indices)}
  return ds


class TestSchema(unittest.TestCase):
  def test_field_declared_next_to_last_updated(self):
    props = MKT_TRENDS_INDEX_MAPPING['mappings']['properties']
    self.assertEqual(props[FIELD], {'type': 'date', 'format': 'yyyy-MM-dd'})
    self.assertEqual(props['last_updated'], {'type': 'date'})

  def test_no_meta_in_schema(self):
    # _meta holds runtime state, not a declaration; a fresh index starts without it (== False).
    self.assertNotIn('_meta', MKT_TRENDS_INDEX_MAPPING['mappings'])


class TestDatastoreMetaHelpers(unittest.TestCase):
  def test_get_meta_absent_returns_empty_dict(self):
    self.assertEqual(make_datastore(meta=None).get_mkt_trends_meta(), {})

  def test_get_meta_returns_copy(self):
    ds = make_datastore(meta={FLAG: True, 'other': 1})
    self.assertEqual(ds.get_mkt_trends_meta(), {FLAG: True, 'other': 1})

  def test_get_meta_raises_if_alias_spans_multiple_indices(self):
    with self.assertRaises(ValueError):
      make_datastore(meta={}, n_indices=2).get_mkt_trends_meta()

  def test_is_new_ims_just_imported(self):
    cases = [(None, False), ({}, False), ({FLAG: False}, False), ({FLAG: 'true'}, False),
             ({FLAG: 1}, False), ({FLAG: True}, True)]
    for meta, expected in cases:
      with self.subTest(meta=meta):
        self.assertIs(make_datastore(meta=meta).is_new_ims_just_imported(), expected)

  def test_is_new_ims_just_imported_propagates_es_errors(self):
    ds = make_datastore(meta={})
    ds.es.indices.get_mapping.side_effect = ConnectionError('ES unreachable')
    with self.assertRaises(ConnectionError):
      ds.is_new_ims_just_imported()

  def test_set_key_merges_other_keys(self):
    ds = make_datastore(meta={'other': 'keep-me', FLAG: False})
    ds.set_mkt_trends_meta_key(FLAG, True)
    ds.es.indices.put_mapping.assert_called_once_with(
      index='rlp_mkt_trends_current', body={'_meta': {'other': 'keep-me', FLAG: True}})

  def test_set_key_creates_meta_if_absent(self):
    ds = make_datastore(meta=None)
    ds.set_mkt_trends_meta_key(FLAG, True)
    ds.es.indices.put_mapping.assert_called_once_with(index='rlp_mkt_trends_current', body={'_meta': {FLAG: True}})


def make_processor(flag=True, series=None):
  """SoldMedianMetricsProcessor without __init__ (no ES, no cache, no geog validator)."""
  p = object.__new__(SoldMedianMetricsProcessor)
  p.logger = logging.getLogger('test')
  p.prov_code = 'ON'
  p.job_id = 'hist_median_metrics_test'
  p.cache_prefix = 'SoldMedianMetricsProcessor/'
  p.SOLD_METRICS_LAST_UPDATED_FIELD = FIELD
  p.LOAD_SUCCESS_THRESHOLD = 0.5
  p.datastore = mock.Mock()
  p.datastore.mkt_trends_index_name = 'rlp_mkt_trends_current'
  if isinstance(flag, Exception):
    p.datastore.is_new_ims_just_imported.side_effect = flag
  else:
    p.datastore.is_new_ims_just_imported.return_value = flag
  p.cache = mock.Mock()
  p.cache.get.return_value = series
  p.get_current_datetime = lambda: datetime(2026, 12, 8, 8, 15)
  return p


SERIES = pd.DataFrame({
  'geog_id': ['g10_a', 'g10_a', 'g30_b'],
  'propertyType': [None, 'CONDO', float('nan')],     # ALL row may come back from cache as None or NaN
  'geo_level': [10, 10, 30],
  '2026-11': [1.0, 2.0, 3.0],
})


class TestProcessorStamp(unittest.TestCase):
  def setUp(self):
    # Never send a real email from tests.
    patcher = mock.patch.object(hist_mod, 'send_sold_metrics_stamp_failure_alert')
    self.alert = patcher.start()
    self.addCleanup(patcher.stop)

  def run_stamp(self, p, **bulk_kwargs):
    with mock.patch.object(hist_mod, 'bulk', **bulk_kwargs) as bulk:
      p._stamp_sold_metrics_last_updated_if_new_ims()    # must never raise
    return bulk

  def test_flag_false_writes_nothing(self):
    bulk = self.run_stamp(make_processor(flag=False, series=SERIES), return_value=(0, []))
    bulk.assert_not_called()
    self.alert.assert_not_called()

  def test_flag_true_stamps_only_this_provinces_ids(self):
    captured = []
    def fake_bulk(es, actions, **kw):
      captured.extend(actions)
      return len(captured), []
    p = make_processor(flag=True, series=SERIES)
    self.run_stamp(p, side_effect=fake_bulk)

    p.cache.get.assert_called_once_with('SoldMedianMetricsProcessor/on_five_years_price_series')
    self.assertEqual([a['_id'] for a in captured], ['g10_a_ALL', 'g10_a_CONDO', 'g30_b_ALL'])
    for a in captured:
      self.assertEqual(a['_op_type'], 'update')
      self.assertEqual(a['_index'], 'rlp_mkt_trends_current')
      self.assertEqual(a['doc'], {FIELD: '2026-12-08'})          # partial doc: only this field, date only
      self.assertEqual(a['retry_on_conflict'], 3)
      self.assertNotIn('upsert', a)
      self.assertNotIn('doc_as_upsert', a)
    p.datastore.set_mkt_trends_meta_key.assert_not_called()      # never touches the flag
    self.alert.assert_not_called()

  def test_empty_or_missing_series_writes_nothing(self):
    for series in [None, pd.DataFrame(columns=['geog_id', 'propertyType'])]:
      with self.subTest(series=type(series)):
        bulk = self.run_stamp(make_processor(flag=True, series=series), return_value=(0, []))
        bulk.assert_not_called()
    self.alert.assert_not_called()

  def test_missing_docs_are_skipped_without_alert(self):
    missing = {'update': {'_id': 'x', 'error': {'type': 'document_missing_exception'}}}
    self.run_stamp(make_processor(series=SERIES), return_value=(2, [missing]))
    self.alert.assert_not_called()

  def test_failures_alert_but_do_not_raise(self):
    conflict = {'update': {'_id': 'y', 'error': {'type': 'version_conflict_engine_exception'}}}
    transport = {'update': {'_id': 'z', 'error': 'ConnectionTimeout(...)', 'status': 'N/A'}}   # string error
    cases = {
      'flag read error': (make_processor(flag=ConnectionError('ES unreachable'), series=SERIES), dict(return_value=(0, []))),
      'per-doc failure': (make_processor(series=SERIES), dict(return_value=(2, [conflict]))),
      'transport failure': (make_processor(series=SERIES), dict(return_value=(0, [transport]))),
      'bulk raises': (make_processor(series=SERIES), dict(side_effect=RuntimeError('boom'))),
    }
    for name, (p, bulk_kwargs) in cases.items():
      with self.subTest(name):
        self.alert.reset_mock()
        self.run_stamp(p, **bulk_kwargs)
        self.alert.assert_called_once()
        job_id, prov_code, _error = self.alert.call_args[0]
        self.assertEqual((job_id, prov_code), ('hist_median_metrics_test', 'ON'))


class TestProcessorLoad(unittest.TestCase):
  def make_loadable(self, update_result):
    p = make_processor(series=SERIES)
    p._was_success = lambda stage: False
    p.marked = []
    p._mark_success = p.marked.append
    p.update_mkt_trends_ts_index = lambda: update_result
    return p

  def test_stamp_failure_never_blocks_load(self):
    p = self.make_loadable((10, []))
    with mock.patch.object(SoldMedianMetricsProcessor, '_stamp_sold_metrics_last_updated',
                           side_effect=RuntimeError('stamp failed')), \
         mock.patch.object(hist_mod, 'send_sold_metrics_stamp_failure_alert') as alert:
      self.assertEqual(p.load(), (10, []))
    self.assertEqual(p.marked, ['load'])
    alert.assert_called_once()

  def test_stamp_skipped_when_load_below_threshold(self):
    p = self.make_loadable((1, [{}] * 5))
    with mock.patch.object(SoldMedianMetricsProcessor, '_stamp_sold_metrics_last_updated_if_new_ims') as stamp:
      p.load()
    stamp.assert_not_called()
    self.assertEqual(p.marked, [])

  def test_already_loaded_does_nothing(self):
    p = self.make_loadable((10, []))
    p._was_success = lambda stage: True
    with mock.patch.object(SoldMedianMetricsProcessor, '_stamp_sold_metrics_last_updated_if_new_ims') as stamp:
      self.assertEqual(p.load(), (0, []))
    stamp.assert_not_called()


def load_reset_script():
  path = REPO_ROOT / 'scripts' / 'reset_ims_import_flag.py'
  spec = importlib.util.spec_from_file_location('reset_ims_import_flag', path)
  module = importlib.util.module_from_spec(spec)
  spec.loader.exec_module(module)
  return module


class TestResetScript(unittest.TestCase):
  def setUp(self):
    self.mod = load_reset_script()
    tmp = tempfile.NamedTemporaryFile('w', suffix='.yaml', delete=False)
    tmp.write('es_host: "localhost"\nes_port: 9200\n')
    tmp.close()
    self.config = tmp.name
    self.addCleanup(lambda: Path(self.config).unlink(missing_ok=True))

    for target in ['load_dotenv', 'send_etl_error_alert']:
      patcher = mock.patch.object(self.mod, target)
      setattr(self, target, patcher.start())
      self.addCleanup(patcher.stop)
    patcher = mock.patch.object(self.mod.logging, 'basicConfig')     # don't write a log file
    patcher.start()
    self.addCleanup(patcher.stop)

  def run_main(self, datastore):
    with mock.patch.object(self.mod, 'Datastore') as DS, \
         mock.patch.object(sys, 'argv', ['reset_ims_import_flag.py', '--config', self.config]), \
         mock.patch('builtins.print'):
      DS.NEW_IMS_JUST_IMPORTED_KEY = FLAG
      DS.return_value = datastore
      self.mod.main()

  def test_resets_when_true(self):
    ds = mock.Mock()
    ds.is_new_ims_just_imported.return_value = True
    self.run_main(ds)
    ds.set_mkt_trends_meta_key.assert_called_once_with(FLAG, False)
    self.send_etl_error_alert.assert_not_called()

  def test_no_write_when_not_true(self):
    ds = mock.Mock()
    ds.is_new_ims_just_imported.return_value = False
    self.run_main(ds)
    ds.set_mkt_trends_meta_key.assert_not_called()
    self.send_etl_error_alert.assert_not_called()

  def test_failure_alerts_and_exits_1(self):
    ds = mock.Mock()
    ds.is_new_ims_just_imported.side_effect = ConnectionError('ES unreachable')
    with self.assertRaises(SystemExit) as cm:
      self.run_main(ds)
    self.assertEqual(cm.exception.code, 1)
    self.send_etl_error_alert.assert_called_once()


if __name__ == '__main__':
  unittest.main()
