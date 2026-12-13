from typing import Dict, List, Union
import pandas as pd
import numpy as np

import logging, gc
from collections import Counter

from datetime import datetime, date, timedelta
import pytz
from tqdm.auto import tqdm

from .base_etl import BaseETLProcessor
from .run_utils import send_sold_metrics_stamp_failure_alert
from ..data.caching import FileBasedCache
from ..data.es import Datastore
from ..utils.validators import ProvinceGeogIdValidator
from elasticsearch.helpers import scan, bulk

import realestate_core.common.class_extensions
from realestate_core.common.class_extensions import *
from realestate_core.common.utils import load_from_pickle, save_to_pickle, join_df


class SoldMedianMetricsProcessor(BaseETLProcessor):
  def __init__(self, job_id: str, datastore: Datastore, prov_code: str = 'ON'):
    super().__init__(job_id=job_id, datastore=datastore, prov_code=prov_code)

    self.logger.info(f'Province: {self.prov_code}')

    self.geog_id_validator = ProvinceGeogIdValidator(
      archive_dir=self.archiver.archive_dir,
      prov_code=self.prov_code
    )

    self.sold_listing_df = None
    self.geo_entry_df = None

    self.final_price_series = None
    self.final_dom_series = None
    self.final_over_ask_series = None
    self.final_below_ask_series = None
    self.final_sold_listing_count_series = None
    self.final_median_sold_minus_ask_series = None

    self.diff_price_series = None
    self.diff_dom_series = None
    self.diff_over_ask_series = None
    self.diff_below_ask_series = None
    self.diff_sold_listing_count_series = None
    self.diff_median_sold_minus_ask_series = None

    self.sold_listing_selects = [
      'mls',
      'lastTransition', 'transitions', 
      'listingType', 'searchCategoryType', 
      'listingStatus',
      'beds', 'bedsInt', 'baths', 'bathsInt',        
      'price','soldPrice',
      'daysOnMarket',
      'lat', 'lng',
      'city','neighbourhood',
      'provState',
      'guid',
      'propertyType'
    ]

    # The number of days to look back for sold and current listings in the delta load
    # IMS dataset: sold listings can arrive up to 1 year late, so we need longer lookback
    self.DELTA_SOLD_LISTINGS_LOOKBACK_DAYS = 365

    self.geo_levels = [10, 20, 30, 40]

    self.OVER_ASK_PERC_ROUND_DIGITS = 2
    self.BELOW_ASK_PERC_ROUND_DIGITS = 2

    self.LOAD_SUCCESS_THRESHOLD = 0.5

    # Top-level date-only field ("YYYY-MM-DD") on mkt_trends docs: when sold metrics last took up a new IMS
    # import. Stamped on this province's docs only while _meta.new_ims_just_imported is True (see load()).
    self.SOLD_METRICS_LAST_UPDATED_FIELD = 'sold_metrics_last_updated'

    self.BATCH_SIZE_MONTHS = 12   # this is the batch size (in # of months) for the time series computation

    # Master switch for the quarterly sold-metrics feature (median price/DOM/over-ask/
    # below-ask/sold-count computed and written per quarter, alongside the existing monthly
    # ones). Requirement is still not firm as of 2026-07, so default OFF - flip to True to
    # enable the whole feature (compute, cache/diff, and ES writes) without deleting any code.
    self.ENABLE_QUARTERLY_METRICS = False

    self.final_quarterly_price_series = None
    self.final_quarterly_dom_series = None
    self.final_quarterly_over_ask_series = None
    self.final_quarterly_below_ask_series = None
    self.final_quarterly_sold_listing_count_series = None

    self.diff_quarterly_price_series = None
    self.diff_quarterly_dom_series = None
    self.diff_quarterly_over_ask_series = None
    self.diff_quarterly_below_ask_series = None
    self.diff_quarterly_sold_listing_count_series = None

  def extract(self, from_cache=False):
    super().extract(from_cache=from_cache)
  
  def _extract_from_datastore(self):
    if self._was_success('extract'):
      self.logger.info("Extract stage already completed. Loading from cache.")
      self._load_from_cache()
      return
    
    last_run = self.cache.get(self.last_run_key)
    self.logger.info(f"Last run: {last_run}")

    try:       
      if last_run is None:       # first run

        end_time = self.get_current_datetime()
        start_time = datetime(end_time.year - 5, end_time.month, 1)

        success, self.sold_listing_df = self.datastore.get_ims_sold_listings(
          start_time = start_time,
          end_time = end_time,
          selects=self.sold_listing_selects,
          prov_code = self.prov_code
        )
        if not success:
          self.logger.error(f"Failed to retrieve sold listings for {self.prov_code} from {start_time} to {end_time}")
          raise ValueError(f"Failed to retrieve sold listings for {self.prov_code}")

      else:   # inc/delta load
        # Load existing data from cache
        cache_key = f'{self.cache_prefix}{self.prov_code.lower()}_five_years_sold_listing'
        self.sold_listing_df = self.cache.get(cache_key)
        if self.sold_listing_df is None:
          self.logger.error(f"Cache is inconsistent. Missing prior sold_listing_df with key: {cache_key}")
          raise ValueError(f"Cache is inconsistent. Missing prior sold_listing_df with key: {cache_key}")
        
        # get the sold listings from last run till now
        start_time = last_run - timedelta(days=self.DELTA_SOLD_LISTINGS_LOOKBACK_DAYS)    # load from 365 days before last run to have bigger margin of safety.
        end_time = self.get_current_datetime()

        success, delta_sold_listing_df = self.datastore.get_ims_sold_listings(
          start_time=start_time,
          end_time=end_time,
          selects=self.sold_listing_selects,
          prov_code=self.prov_code
        )
        if not success:
          self.logger.error(f"Failed to retrieve delta sold listings for {self.prov_code} from {start_time} to {end_time}")
          raise ValueError(f"Failed to retrieve delta sold listings for {self.prov_code}")
        
        self.logger.info(f'Loaded {len(delta_sold_listing_df)} sold listings from {start_time} to {end_time}')

        # Merge delta for sold listings
        self.sold_listing_df = pd.concat([self.sold_listing_df, delta_sold_listing_df], axis=0, ignore_index=True)
        self.sold_listing_df.drop_duplicates(subset=['_id'], inplace=True, keep='last')   # keep='last' so delta overwrites stale cached data

        # Filter out sold listings older than 5 years (but incl. the full 1st month)
        len_sold_listing_df_before_delete = len(self.sold_listing_df)
        five_years_ago_from_now = datetime(end_time.year - 5, end_time.month, 1)
        drop_idxs = self.sold_listing_df.q("lastTransition < @five_years_ago_from_now").index
        self.sold_listing_df.drop(index=drop_idxs, inplace=True)
        self.sold_listing_df.reset_index(drop=True, inplace=True)
        len_sold_listing_df_after_delete = len(self.sold_listing_df)
        self.logger.info(f'removed {len_sold_listing_df_before_delete - len_sold_listing_df_after_delete} sold listings older than 5 years')

      # if all operations are successful, update the cache
      self._save_to_cache()
      self.cache.set(key=self.last_run_key, value=end_time)
      self._mark_success('extract')

    except Exception as e:
      self.logger.error(f"Error occurred during extract: {e}")
      raise

 
  def _load_from_cache(self):
    super()._load_from_cache() 

    self.sold_listing_df = self.cache.get(f'{self.cache_prefix}{self.prov_code.lower()}_five_years_sold_listing')

    self.geo_entry_df = self.cache.get('all_geo_entry')
    self.geo_entry_df.drop_duplicates(subset=['MLS', 'CITY', 'PROV_STATE'], keep='last', inplace=True)

    if self.sold_listing_df is None or self.geo_entry_df is None:
      self.logger.error("Missing sold_listing_df or geo_entry_df.")
      raise ValueError("Missing sold_listing_df or geo_entry_df.")

    self.logger.info(f"Loaded {len(self.sold_listing_df)} sold listings and {len(self.geo_entry_df)} geo entries from cache.")

  def _save_to_cache(self):
    super()._save_to_cache()

    # Remove 'sold_over_ask' column if it exists before saving to cache
    # this col. is a pre-computed col. in 
    if 'sold_over_ask' in self.sold_listing_df.columns:
      cache_df = self.sold_listing_df.drop(columns=['sold_over_ask'])
    else:
      cache_df = self.sold_listing_df
    
    self.cache.set(f'{self.cache_prefix}{self.prov_code.lower()}_five_years_sold_listing', cache_df)

    # self.cache.set(f'{self.cache_prefix}five_years_sold_listing', self.sold_listing_df)
    self.logger.info(f"Saved {len(self.sold_listing_df)} sold listings to cache.")


  def transform(self):
    if self._was_success('transform'):
      self.logger.info("Transform already successful. Loading checkpoint from cache.")
      self.diff_price_series = self.cache.get(f"{self.cache_prefix}{self.job_id}_diff_price_series")
      self.diff_dom_series = self.cache.get(f"{self.cache_prefix}{self.job_id}_diff_dom_series")
      self.diff_over_ask_series = self.cache.get(f"{self.cache_prefix}{self.job_id}_diff_over_ask_series")
      self.diff_below_ask_series = self.cache.get(f"{self.cache_prefix}{self.job_id}_diff_below_ask_series")
      self.diff_sold_listing_count_series = self.cache.get(f"{self.cache_prefix}{self.job_id}_diff_sold_listing_count_series")
      # May be None on the first run after this field was added; update_mkt_trends_ts_index guards against None.
      self.diff_median_sold_minus_ask_series = self.cache.get(f"{self.cache_prefix}{self.job_id}_diff_median_sold_minus_ask_series")

      if self.ENABLE_QUARTERLY_METRICS:
        self.diff_quarterly_price_series = self.cache.get(f"{self.cache_prefix}{self.job_id}_diff_quarterly_price_series")
        self.diff_quarterly_dom_series = self.cache.get(f"{self.cache_prefix}{self.job_id}_diff_quarterly_dom_series")
        self.diff_quarterly_over_ask_series = self.cache.get(f"{self.cache_prefix}{self.job_id}_diff_quarterly_over_ask_series")
        self.diff_quarterly_below_ask_series = self.cache.get(f"{self.cache_prefix}{self.job_id}_diff_quarterly_below_ask_series")
        self.diff_quarterly_sold_listing_count_series = self.cache.get(f"{self.cache_prefix}{self.job_id}_diff_quarterly_sold_listing_count_series")
      return

    try:
      self.compute_5_year_metrics()  # compute and place results onto self.final_*_series
      if self.ENABLE_QUARTERLY_METRICS:
        self.compute_5_year_quarterly_metrics()  # compute and place results onto self.final_quarterly_*_series

      # Add geog_ids to sold listings, this is needed only for legacy data
      # self.add_geog_ids_to_sold_listings()  # this could be obsolete
      # self.compute_5_year_metrics_old()

      # optimize such that we don't update on things that didnt change from last run
      prov_prefix = f'{self.cache_prefix}{self.prov_code.lower()}_'
      prev_price_series = self.cache.get(f'{prov_prefix}five_years_price_series')
      prev_dom_series = self.cache.get(f'{prov_prefix}five_years_dom_series')
      prev_over_ask_series = self.cache.get(f'{prov_prefix}five_years_over_ask_series')
      prev_below_ask_series = self.cache.get(f'{prov_prefix}five_years_below_ask_series')
      prev_sold_listing_count_series = self.cache.get(f'{prov_prefix}five_years_sold_listing_count_series')

      if (prev_price_series is None or prev_dom_series is None or
          prev_over_ask_series is None or prev_below_ask_series is None or prev_sold_listing_count_series is None):
        self.logger.info("No previous times series found. Keeping entire currently computed time series.")
        self.diff_price_series = self.final_price_series
        self.diff_dom_series = self.final_dom_series
        self.diff_over_ask_series = self.final_over_ask_series
        self.diff_below_ask_series = self.final_below_ask_series
        self.diff_sold_listing_count_series = self.final_sold_listing_count_series
      else:
        self.logger.info("Previous times series found. Computing update delta.")
        self.diff_price_series = self._get_delta_dataframe(self.final_price_series, prev_price_series)
        self.diff_dom_series = self._get_delta_dataframe(self.final_dom_series, prev_dom_series)
        self.diff_over_ask_series = self._get_delta_dataframe(self.final_over_ask_series, prev_over_ask_series)
        self.diff_below_ask_series = self._get_delta_dataframe(self.final_below_ask_series, prev_below_ask_series)
        self.diff_sold_listing_count_series = self._get_delta_dataframe(self.final_sold_listing_count_series, prev_sold_listing_count_series)

      # Independent delta block for median_sold_minus_ask. Separate from the all-or-nothing
      # guard above so the first run after this field was added publishes a full 5-year backfill
      # for this one series while existing series keep their normal small delta path.
      prev_median_sold_minus_ask_series = self.cache.get(f'{prov_prefix}five_years_median_sold_minus_ask_series')
      if prev_median_sold_minus_ask_series is None:
        self.logger.info("No previous median_sold_minus_ask series found. Keeping entire currently computed series.")
        self.diff_median_sold_minus_ask_series = self.final_median_sold_minus_ask_series
      else:
        self.logger.info("Previous median_sold_minus_ask series found. Computing update delta.")
        self.diff_median_sold_minus_ask_series = self._get_delta_dataframe(
          self.final_median_sold_minus_ask_series, prev_median_sold_minus_ask_series)

      if self.ENABLE_QUARTERLY_METRICS:
        prev_quarterly_price_series = self.cache.get(f'{prov_prefix}five_years_quarterly_price_series')
        prev_quarterly_dom_series = self.cache.get(f'{prov_prefix}five_years_quarterly_dom_series')
        prev_quarterly_over_ask_series = self.cache.get(f'{prov_prefix}five_years_quarterly_over_ask_series')
        prev_quarterly_below_ask_series = self.cache.get(f'{prov_prefix}five_years_quarterly_below_ask_series')
        prev_quarterly_sold_listing_count_series = self.cache.get(f'{prov_prefix}five_years_quarterly_sold_listing_count_series')

        if (prev_quarterly_price_series is None or prev_quarterly_dom_series is None or
            prev_quarterly_over_ask_series is None or prev_quarterly_below_ask_series is None or prev_quarterly_sold_listing_count_series is None):
          self.logger.info("No previous quarterly time series found. Keeping entire currently computed quarterly time series.")
          self.diff_quarterly_price_series = self.final_quarterly_price_series
          self.diff_quarterly_dom_series = self.final_quarterly_dom_series
          self.diff_quarterly_over_ask_series = self.final_quarterly_over_ask_series
          self.diff_quarterly_below_ask_series = self.final_quarterly_below_ask_series
          self.diff_quarterly_sold_listing_count_series = self.final_quarterly_sold_listing_count_series
        else:
          self.logger.info("Previous quarterly time series found. Computing update delta.")
          self.diff_quarterly_price_series = self._get_delta_dataframe(self.final_quarterly_price_series, prev_quarterly_price_series)
          self.diff_quarterly_dom_series = self._get_delta_dataframe(self.final_quarterly_dom_series, prev_quarterly_dom_series)
          self.diff_quarterly_over_ask_series = self._get_delta_dataframe(self.final_quarterly_over_ask_series, prev_quarterly_over_ask_series)
          self.diff_quarterly_below_ask_series = self._get_delta_dataframe(self.final_quarterly_below_ask_series, prev_quarterly_below_ask_series)
          self.diff_quarterly_sold_listing_count_series = self._get_delta_dataframe(self.final_quarterly_sold_listing_count_series, prev_quarterly_sold_listing_count_series)

      self.logger.info(f'Prepared to update {len(self.diff_price_series)} price time series, '
                         f'{len(self.diff_dom_series)} DOM time series, and '
                         f'{len(self.diff_over_ask_series)} over-ask percentage time series, and '
                         f'{len(self.diff_below_ask_series)} below-ask percentage time series, and '
                         f'{len(self.diff_sold_listing_count_series)} listing count time series, and '
                         f'{len(self.diff_median_sold_minus_ask_series)} median sold-minus-ask time series.'
                         )
      if self.ENABLE_QUARTERLY_METRICS:
        self.logger.info(f'Prepared to update {len(self.diff_quarterly_price_series)} quarterly price time series, '
                           f'{len(self.diff_quarterly_dom_series)} quarterly DOM time series, and '
                           f'{len(self.diff_quarterly_over_ask_series)} quarterly over-ask percentage time series, and '
                           f'{len(self.diff_quarterly_below_ask_series)} quarterly below-ask percentage time series, and '
                           f'{len(self.diff_quarterly_sold_listing_count_series)} quarterly listing count time series.'
                           )

      # Cache the current data for the next run
      prov_prefix = f'{self.cache_prefix}{self.prov_code.lower()}_'
      self.cache.set(f'{prov_prefix}five_years_price_series', self.final_price_series)
      self.cache.set(f'{prov_prefix}five_years_dom_series', self.final_dom_series)
      self.cache.set(f'{prov_prefix}five_years_over_ask_series', self.final_over_ask_series)
      self.cache.set(f'{prov_prefix}five_years_below_ask_series', self.final_below_ask_series)
      self.cache.set(f'{prov_prefix}five_years_sold_listing_count_series', self.final_sold_listing_count_series)
      self.cache.set(f'{prov_prefix}five_years_median_sold_minus_ask_series', self.final_median_sold_minus_ask_series)

      if self.ENABLE_QUARTERLY_METRICS:
        self.cache.set(f'{prov_prefix}five_years_quarterly_price_series', self.final_quarterly_price_series)
        self.cache.set(f'{prov_prefix}five_years_quarterly_dom_series', self.final_quarterly_dom_series)
        self.cache.set(f'{prov_prefix}five_years_quarterly_over_ask_series', self.final_quarterly_over_ask_series)
        self.cache.set(f'{prov_prefix}five_years_quarterly_below_ask_series', self.final_quarterly_below_ask_series)
        self.cache.set(f'{prov_prefix}five_years_quarterly_sold_listing_count_series', self.final_quarterly_sold_listing_count_series)

      # checkpoint the diff_*_series, this will be cleared when the entire ETL process is completed.
      self.diff_price_series.reset_index(drop=True, inplace=True)
      self.diff_dom_series.reset_index(drop=True, inplace=True)
      self.diff_over_ask_series.reset_index(drop=True, inplace=True)
      self.diff_below_ask_series.reset_index(drop=True, inplace=True)
      self.diff_sold_listing_count_series.reset_index(drop=True, inplace=True)
      self.diff_median_sold_minus_ask_series.reset_index(drop=True, inplace=True)

      self.cache.set(f"{self.cache_prefix}{self.job_id}_diff_price_series", self.diff_price_series)
      self.cache.set(f"{self.cache_prefix}{self.job_id}_diff_dom_series", self.diff_dom_series)
      self.cache.set(f"{self.cache_prefix}{self.job_id}_diff_over_ask_series", self.diff_over_ask_series)
      self.cache.set(f"{self.cache_prefix}{self.job_id}_diff_below_ask_series", self.diff_below_ask_series)
      self.cache.set(f"{self.cache_prefix}{self.job_id}_diff_sold_listing_count_series", self.diff_sold_listing_count_series)
      self.cache.set(f"{self.cache_prefix}{self.job_id}_diff_median_sold_minus_ask_series", self.diff_median_sold_minus_ask_series)

      if self.ENABLE_QUARTERLY_METRICS:
        self.diff_quarterly_price_series.reset_index(drop=True, inplace=True)
        self.diff_quarterly_dom_series.reset_index(drop=True, inplace=True)
        self.diff_quarterly_over_ask_series.reset_index(drop=True, inplace=True)
        self.diff_quarterly_below_ask_series.reset_index(drop=True, inplace=True)
        self.diff_quarterly_sold_listing_count_series.reset_index(drop=True, inplace=True)

        self.cache.set(f"{self.cache_prefix}{self.job_id}_diff_quarterly_price_series", self.diff_quarterly_price_series)
        self.cache.set(f"{self.cache_prefix}{self.job_id}_diff_quarterly_dom_series", self.diff_quarterly_dom_series)
        self.cache.set(f"{self.cache_prefix}{self.job_id}_diff_quarterly_over_ask_series", self.diff_quarterly_over_ask_series)
        self.cache.set(f"{self.cache_prefix}{self.job_id}_diff_quarterly_below_ask_series", self.diff_quarterly_below_ask_series)
        self.cache.set(f"{self.cache_prefix}{self.job_id}_diff_quarterly_sold_listing_count_series", self.diff_quarterly_sold_listing_count_series)

      self._mark_success('transform')

    except Exception as e:
      self.logger.error(f"Error occurred during transform: {e}")
      raise

  def _get_batch(self, start_date, end_date):
    start_ts = pd.Timestamp(start_date)
    end_ts = pd.Timestamp(end_date)
    mask = (
      (self.sold_listing_df['lastTransition'] >= start_ts) &
      (self.sold_listing_df['lastTransition'] < end_ts)
    )
    return self.sold_listing_df[mask]

  def _expand_batch(self, batch_df):
    # Step 1: Select only the relevant columns early to reduce memory usage
    batch_df = batch_df[['_id', 'propertyType', 'soldPrice', 'daysOnMarket',
                         'lastTransition', 'price', 'guid']].copy()

    # Step 2: Split the 'guid' column into lists
    batch_df['geog_id'] = batch_df['guid'].str.split(',')

    # Step 3: Explode the 'geog_id' list into separate rows
    expanded_df = batch_df.explode('geog_id')

    # Filter out cross-province geog_ids to prevent contamination
    if not self.geog_id_validator.bypass_mode:
      before_count = len(expanded_df)
      invalid_mask = ~expanded_df['geog_id'].isin(self.geog_id_validator.valid_geog_ids)
      contaminated_count = int(invalid_mask.sum())

      if contaminated_count > 0:
        contamination_pct = 100 * contaminated_count / before_count
        sample_ids = expanded_df.loc[invalid_mask, 'geog_id'].dropna().unique()[:5]
        sample_str = ", ".join(sample_ids) if len(sample_ids) > 0 else "None"
        self.logger.warning(
          f"[CONTAMINATION] Filtered {contaminated_count} cross-province geog_ids "
          f"({contamination_pct:.2f}%) for province {self.prov_code}. "
          f"Sample geog_id(s): {sample_str}"
        )
      else:
        self.logger.info(f"No cross-province contamination detected for {self.prov_code}")

      expanded_df = expanded_df[~invalid_mask].reset_index(drop=True)
    else:
      self.logger.warning(
        f"[VALIDATION BYPASS] Skipping geog_id validation for {self.prov_code} - "
        f"validator is in bypass mode. Contamination checks are NOT active."
      )

    # Step 4: Calculate 'sold_over_ask' and 'sold_below_ask' in a vectorized way
    expanded_df['sold_over_ask'] = expanded_df['soldPrice'] > expanded_df['price']
    expanded_df['sold_below_ask'] = expanded_df['soldPrice'] < expanded_df['price']

    # Signed dollar gap sold - ask, per listing. NaN propagates (NaN - x = NaN), so
    # pandas' default skipna=True median excludes any listing with a missing price.
    expanded_df['sold_minus_ask'] = expanded_df['soldPrice'] - expanded_df['price']

    # Step 5: Drop the now unnecessary 'guid' column
    expanded_df = expanded_df.drop(columns=['guid'])

    del batch_df
    gc.collect()
    
    return expanded_df

  def compute_metrics(self, df):
    grouped = df.groupby(['geog_id', 'propertyType', pd.Grouper(key='lastTransition', freq='M')])
    metrics = grouped.agg({
      'soldPrice': 'median',
      'daysOnMarket': 'median',
      'sold_over_ask': lambda x: (x.sum() / len(x)) * 100,
      'sold_below_ask': lambda x: (x.sum() / len(x)) * 100,
      'sold_minus_ask': 'median',
      '_id': 'count'
    }).reset_index()

    # Calculate metrics for all property types combined
    grouped_all = df.groupby(['geog_id', pd.Grouper(key='lastTransition', freq='M')])
    metrics_all = grouped_all.agg({
      'soldPrice': 'median',
      'daysOnMarket': 'median',
      'sold_over_ask': lambda x: (x.sum() / len(x)) * 100,
      'sold_below_ask': lambda x: (x.sum() / len(x)) * 100,
      'sold_minus_ask': 'median',
      '_id': 'count'
    }).reset_index()
    metrics_all['propertyType'] = None

    metrics_combined = pd.concat([metrics, metrics_all], ignore_index=True)

    # Round the signed median dollar gap to whole dollars at compute time, so cached
    # final/diff series and the ES docs all carry the same integer-valued floats.
    metrics_combined['sold_minus_ask'] = metrics_combined['sold_minus_ask'].round(0)

    # Pivot the data to create time series
    price_series = metrics_combined.pivot(index=['geog_id', 'propertyType'],
                                          columns='lastTransition',
                                          values='soldPrice')
    dom_series = metrics_combined.pivot(index=['geog_id', 'propertyType'],
                                        columns='lastTransition',
                                        values='daysOnMarket')
    over_ask_series = metrics_combined.pivot(index=['geog_id', 'propertyType'],
                                              columns='lastTransition',
                                              values='sold_over_ask')
    below_ask_series = metrics_combined.pivot(index=['geog_id', 'propertyType'],
                                              columns='lastTransition',
                                              values='sold_below_ask')
    sold_listing_count_series = metrics_combined.pivot(index=['geog_id', 'propertyType'],
                                                  columns='lastTransition',
                                                  values='_id')
    median_sold_minus_ask_series = metrics_combined.pivot(index=['geog_id', 'propertyType'],
                                                  columns='lastTransition',
                                                  values='sold_minus_ask')

    # Rename columns to YYYY-MM format
    for series in [price_series, dom_series, over_ask_series, below_ask_series,
                   sold_listing_count_series, median_sold_minus_ask_series]:
      series.columns = series.columns.strftime('%Y-%m')

      # Remove the 'lastTransition' label from the column index
      series.columns.name = None

      # Reset index to make geog_id and propertyType regular columns
      # Rename the geog_id_<N> uniformly to geog_id
      series.reset_index(inplace=True)

      # Replace NaN with None in the propertyType
      series['propertyType'] = series['propertyType'].where(series['propertyType'].notna(), None)

    return (price_series, dom_series, over_ask_series, below_ask_series,
            sold_listing_count_series, median_sold_minus_ask_series)

  def compute_quarterly_metrics(self, df):
    """
    Quarterly counterpart of compute_metrics(). Mirrors it exactly (same columns,
    same aggregations, same ALL-property-type combination), except grouping is by
    calendar quarter instead of calendar month. This is a separate method (not a
    parameterized version of compute_metrics) so the existing monthly code path is
    never touched by this addition.
    """
    grouped = df.groupby(['geog_id', 'propertyType', pd.Grouper(key='lastTransition', freq='Q')])
    metrics = grouped.agg({
      'soldPrice': 'median',
      'daysOnMarket': 'median',
      'sold_over_ask': lambda x: (x.sum() / len(x)) * 100,
      'sold_below_ask': lambda x: (x.sum() / len(x)) * 100,
      '_id': 'count'
    }).reset_index()

    # Calculate metrics for all property types combined
    grouped_all = df.groupby(['geog_id', pd.Grouper(key='lastTransition', freq='Q')])
    metrics_all = grouped_all.agg({
      'soldPrice': 'median',
      'daysOnMarket': 'median',
      'sold_over_ask': lambda x: (x.sum() / len(x)) * 100,
      'sold_below_ask': lambda x: (x.sum() / len(x)) * 100,
      '_id': 'count'
    }).reset_index()
    metrics_all['propertyType'] = None

    metrics_combined = pd.concat([metrics, metrics_all], ignore_index=True)

    # Pivot the data to create time series
    price_series = metrics_combined.pivot(index=['geog_id', 'propertyType'],
                                          columns='lastTransition',
                                          values='soldPrice')
    dom_series = metrics_combined.pivot(index=['geog_id', 'propertyType'],
                                        columns='lastTransition',
                                        values='daysOnMarket')
    over_ask_series = metrics_combined.pivot(index=['geog_id', 'propertyType'],
                                              columns='lastTransition',
                                              values='sold_over_ask')
    below_ask_series = metrics_combined.pivot(index=['geog_id', 'propertyType'],
                                              columns='lastTransition',
                                              values='sold_below_ask')
    sold_listing_count_series = metrics_combined.pivot(index=['geog_id', 'propertyType'],
                                                  columns='lastTransition',
                                                  values='_id')

    # Rename columns to YYYY-Qn format (e.g. 2026-Q1)
    for series in [price_series, dom_series, over_ask_series, below_ask_series, sold_listing_count_series]:
      series.columns = [f'{ts.year}-Q{ts.quarter}' for ts in series.columns]

      # Remove the 'lastTransition' label from the column index
      series.columns.name = None

      # Reset index to make geog_id and propertyType regular columns
      series.reset_index(inplace=True)

      # Replace NaN with None in the propertyType
      series['propertyType'] = series['propertyType'].where(series['propertyType'].notna(), None)

    return price_series, dom_series, over_ask_series, below_ask_series, sold_listing_count_series

  def _merge_series(self, series_list):
    if not series_list:
      return pd.DataFrame()

    merged_df = series_list[0]
    for series in series_list[1:]:
      merged_df = pd.merge(merged_df, series, on=['geog_id', 'propertyType'], how='outer', suffixes=('', '_dup'))
      # Drop duplicate columns if any
      merged_df = merged_df.loc[:, ~merged_df.columns.str.endswith('_dup')]

    return merged_df

  def load(self):
    if self._was_success('load'):
      self.logger.info("Load already successful.")
      return 0, []
    
    success, failed = self.update_mkt_trends_ts_index()
    total_attempts = success + len(failed)

    if total_attempts != 0 and success / total_attempts < self.LOAD_SUCCESS_THRESHOLD:
      self.logger.error(f"Less than 50% success rate. Only {success} out of {total_attempts} documents updated.")

      self.datastore.summarize_update_failures(failed)
    else:
      # Non-blocking: never raises; failures are logged + emailed (see method docstring).
      self._stamp_sold_metrics_last_updated_if_new_ims()
      self._mark_success('load')

    return success, failed

  def _stamp_sold_metrics_last_updated_if_new_ims(self):
    """
    If the IMS import workflow has flagged a new import (_meta.new_ims_just_imported is True), set
    `sold_metrics_last_updated` = run date on every mkt_trends doc of THIS province that carries sold metrics.
    Never touches the flag; it is reset once after all provinces have run (scripts/reset_ims_import_flag.py).

    NON-BLOCKING by design: the date is secondary to the sold metrics, so any error here (reading the flag
    or stamping) is logged at ERROR and emailed via send_sold_metrics_stamp_failure_alert(), but never
    raised - load still succeeds and the remaining provinces still run. Fix by patching the date manually.
    """
    try:
      self._stamp_sold_metrics_last_updated()
    except Exception as e:
      self.logger.error(f"Failed to stamp {self.SOLD_METRICS_LAST_UPDATED_FIELD} for {self.prov_code} "
                        f"(non-blocking, load continues): {e}", exc_info=True)
      send_sold_metrics_stamp_failure_alert(self.job_id, self.prov_code, str(e))

  def _stamp_sold_metrics_last_updated(self):
    """
    Raising implementation of _stamp_sold_metrics_last_updated_if_new_ims().
    Docs are identified by the same composite ids this processor writes ({geog_id}_{propertyType|ALL}),
    taken from this province's full 5-year price series in cache (saved by transform(); available on reruns).
    """
    if not self.datastore.is_new_ims_just_imported():
      self.logger.info("_meta.new_ims_just_imported is not True; not stamping sold_metrics_last_updated.")
      return

    run_date = self.get_current_datetime().date().isoformat()
    price_series = self.cache.get(f'{self.cache_prefix}{self.prov_code.lower()}_five_years_price_series')
    if price_series is None or price_series.empty:
      self.logger.warning(f"No cached 5-year price series for {self.prov_code}; nothing to stamp.")
      return

    field = self.SOLD_METRICS_LAST_UPDATED_FIELD
    index_name = self.datastore.mkt_trends_index_name

    def generate_actions():
      for geog_id, property_type in price_series[['geog_id', 'propertyType']].itertuples(index=False):
        property_type_id = "ALL" if property_type is None or pd.isna(property_type) else property_type
        yield {
          "_op_type": "update",
          "_index": index_name,
          "_id": f"{geog_id}_{property_type_id}",
          "retry_on_conflict": 3,       # same value every attempt, so re-applying on a conflict is safe
          "doc": {field: run_date}
        }

    # Partial-doc updates in small bulk chunks: idempotent, so client-side retries are harmless.
    success, failed = bulk(self.datastore.es, generate_actions(), raise_on_error=False, raise_on_exception=False)

    # `error` is a dict for per-doc failures but a plain string when a whole chunk failed at transport level.
    def error_type(failure):
      error = failure.get('update', {}).get('error')
      return error.get('type', 'unknown') if isinstance(error, dict) else 'transport_error'

    # A doc that doesn't exist has nothing to stamp (never upsert a doc holding only this field).
    missing_count = 0
    other_reasons = Counter()
    for f in failed:
      reason = error_type(f)
      if reason == 'document_missing_exception':
        missing_count += 1
      else:
        other_reasons[reason] += 1

    if missing_count:
      self.logger.warning(f"{missing_count} docs not found while stamping {field}; skipped.")
    if other_reasons:
      n = sum(other_reasons.values())
      raise RuntimeError(f"Failed to stamp {field}={run_date} on {n} of {success + len(failed)} docs "
                         f"for {self.prov_code}: {dict(other_reasons)}")

    self.logger.info(f"Stamped {field}={run_date} on {success} docs for {self.prov_code}.")


  def cleanup(self, remove_es_metrics=False):
    super().cleanup()
    
    cache_keys = [f'{self.prov_code.lower()}_five_years_sold_listing',
                  f'{self.prov_code.lower()}_five_years_dom_series',
                  f'{self.prov_code.lower()}_five_years_price_series',
                  f'{self.prov_code.lower()}_five_years_over_ask_series',
                  f'{self.prov_code.lower()}_five_years_below_ask_series',
                  f'{self.prov_code.lower()}_five_years_sold_listing_count_series',
                  f'{self.prov_code.lower()}_five_years_median_sold_minus_ask_series',
                  f'{self.prov_code.lower()}_five_years_quarterly_dom_series',
                  f'{self.prov_code.lower()}_five_years_quarterly_price_series',
                  f'{self.prov_code.lower()}_five_years_quarterly_over_ask_series',
                  f'{self.prov_code.lower()}_five_years_quarterly_below_ask_series',
                  f'{self.prov_code.lower()}_five_years_quarterly_sold_listing_count_series',
                  ]
    
    for key in cache_keys:
      try:
        self.cache.delete(f'{self.cache_prefix}{key}')
      except Exception as e:
        self.logger.error(f"Error deleting cache key {key}: {e}")

    self.logger.info("Cache cleanup complete.")

    # Reset instance variables
    self.sold_listing_df = None

    self.final_price_series = None
    self.final_dom_series = None
    self.final_over_ask_series = None
    self.final_below_ask_series = None
    self.final_sold_listing_count_series = None
    self.final_median_sold_minus_ask_series = None

    self.diff_price_series = None
    self.diff_dom_series = None
    self.diff_over_ask_series = None
    self.diff_below_ask_series = None
    self.diff_sold_listing_count_series = None
    self.diff_median_sold_minus_ask_series = None

    self.final_quarterly_price_series = None
    self.final_quarterly_dom_series = None
    self.final_quarterly_over_ask_series = None
    self.final_quarterly_below_ask_series = None
    self.final_quarterly_sold_listing_count_series = None

    self.diff_quarterly_price_series = None
    self.diff_quarterly_dom_series = None
    self.diff_quarterly_over_ask_series = None
    self.diff_quarterly_below_ask_series = None
    self.diff_quarterly_sold_listing_count_series = None

    self.logger.info("Instance variables reset.")

    # Remove selected metrics from ES if specified
    if remove_es_metrics:
      self.logger.info("Removing selected metrics from ES documents...")
      updated, failures = self.remove_metrics_from_mkt_trends_ts()
      self.logger.info(f"Removed metrics from {updated} docs in mkt_trends_ts index with {failures} failures.")
      
  
  def reset(self, remove_es_metrics=False):
    super().reset()
    if remove_es_metrics:
      self.cleanup(remove_es_metrics=remove_es_metrics)
  

  def full_refresh(self, remove_es_metrics=False):
      self.logger.info("Starting full refresh for SoldMedianMetricsProcessor...")
      if remove_es_metrics:
        self.cleanup(remove_es_metrics=remove_es_metrics)
      super().full_refresh()  # This will call self.run()
      self.logger.info("Full refresh completed for SoldMedianMetricsProcessor.")


  def compute_5_year_metrics(self):
    current_date = self.get_current_datetime().date()
    current_month_start = date(current_date.year, current_date.month, 1)
    start_date = (current_month_start.replace(day=1) - pd.DateOffset(months=60)) #.date()
    self.logger.info(f'Computing 5 yr metrics for start_date: {start_date} to current_date: {current_date}')

    all_price_series = []
    all_dom_series = []
    all_over_ask_series = []
    all_below_ask_series = []
    all_sold_listing_count_series = []
    all_median_sold_minus_ask_series = []

    # Convert current_date to a pandas.Timestamp
    current_date_ts = pd.Timestamp(current_date)

    self.sold_listing_df['guid'].replace("None", np.nan, inplace=True)
    self.sold_listing_df.dropna(subset=['guid'], inplace=True)    # guid is None implies geog_id is unknown, and it can't contribute to any time series.

    if self.sold_listing_df.empty:
      self.logger.warning(f"No sold listings available for {self.prov_code} - skipping metrics computation.")
      empty_cols = ['geog_id', 'propertyType', 'geo_level']
      self.final_price_series = pd.DataFrame(columns=empty_cols)
      self.final_dom_series = pd.DataFrame(columns=empty_cols)
      self.final_over_ask_series = pd.DataFrame(columns=empty_cols)
      self.final_below_ask_series = pd.DataFrame(columns=empty_cols)
      self.final_sold_listing_count_series = pd.DataFrame(columns=empty_cols)
      self.final_median_sold_minus_ask_series = pd.DataFrame(columns=empty_cols)
      return

    while start_date < current_date_ts:
      # end_date = min(start_date + pd.DateOffset(months=self.BATCH_SIZE_MONTHS), current_date)
      end_date = min(start_date + pd.DateOffset(months=self.BATCH_SIZE_MONTHS), current_date_ts)

      batch_df = self._get_batch(start_date, end_date)
      expanded_batch_df = self._expand_batch(batch_df)

      (price_series, dom_series, over_ask_series, below_ask_series,
       sold_listing_count_series, median_sold_minus_ask_series) = self.compute_metrics(expanded_batch_df)

      all_price_series.append(price_series)
      all_dom_series.append(dom_series)
      all_over_ask_series.append(over_ask_series)
      all_below_ask_series.append(below_ask_series)
      all_sold_listing_count_series.append(sold_listing_count_series)
      all_median_sold_minus_ask_series.append(median_sold_minus_ask_series)

      start_date = end_date

    # Merge results from all batches on 'geog_id' and 'propertyType'
    self.final_price_series = self._merge_series(all_price_series)
    self.final_dom_series = self._merge_series(all_dom_series)
    self.final_over_ask_series = self._merge_series(all_over_ask_series)
    self.final_below_ask_series = self._merge_series(all_below_ask_series)
    self.final_sold_listing_count_series = self._merge_series(all_sold_listing_count_series)
    self.final_median_sold_minus_ask_series = self._merge_series(all_median_sold_minus_ask_series)

    # Add 'geo_level' column to each final series
    def _extract_geo_level(geog_id):
      match = re.match(r'g(\d+)_', geog_id)
      if match:
          return int(match.group(1))
      return None  # or handle unexpected patterns as needed

    self.final_price_series['geo_level'] = self.final_price_series['geog_id'].apply(_extract_geo_level)
    self.final_dom_series['geo_level'] = self.final_dom_series['geog_id'].apply(_extract_geo_level)
    self.final_over_ask_series['geo_level'] = self.final_over_ask_series['geog_id'].apply(_extract_geo_level)
    self.final_below_ask_series['geo_level'] = self.final_below_ask_series['geog_id'].apply(_extract_geo_level)
    self.final_sold_listing_count_series['geo_level'] = self.final_sold_listing_count_series['geog_id'].apply(_extract_geo_level)
    self.final_median_sold_minus_ask_series['geo_level'] = self.final_median_sold_minus_ask_series['geog_id'].apply(_extract_geo_level)


  def compute_5_year_quarterly_metrics(self):
    """
    Quarterly counterpart of compute_5_year_metrics(). This is a fully independent
    batching loop (own start_date, own while-loop, own final_quarterly_*_series
    outputs) - it does NOT share any state or code path with compute_5_year_metrics(),
    so it cannot regress the existing monthly metrics.

    A separate loop (rather than reusing compute_5_year_metrics()'s batching) is
    necessary because that method's start_date is only month-aligned, not
    quarter-aligned. Since it steps forward in fixed 12-month batches, a
    non-quarter-aligned start_date would cause every batch boundary to split a
    calendar quarter's data across two adjacent batches - and since batches are
    merged by outer-joining on (geog_id, propertyType) and dropping duplicate
    columns (see _merge_series), a split quarter would silently keep only one
    batch's partial data instead of the true full-quarter aggregate. Snapping
    start_date to the nearest quarter start below avoids this entirely, without
    touching compute_5_year_metrics() or its start_date at all.
    """
    current_date = self.get_current_datetime().date()
    current_month_start = date(current_date.year, current_date.month, 1)
    monthly_aligned_start_date = (current_month_start.replace(day=1) - pd.DateOffset(months=60))

    # Floor monthly_aligned_start_date to the nearest quarter start (Jan/Apr/Jul/Oct)
    # so that every subsequent 12-month batch boundary is also a quarter boundary.
    quarter_start_month = ((monthly_aligned_start_date.month - 1) // 3) * 3 + 1
    start_date = pd.Timestamp(year=monthly_aligned_start_date.year, month=quarter_start_month, day=1)

    self.logger.info(f'Computing 5 yr quarterly metrics for start_date: {start_date} to current_date: {current_date}')

    all_quarterly_price_series = []
    all_quarterly_dom_series = []
    all_quarterly_over_ask_series = []
    all_quarterly_below_ask_series = []
    all_quarterly_sold_listing_count_series = []

    current_date_ts = pd.Timestamp(current_date)

    # Note: compute_5_year_metrics() already performs this same guid cleanup on
    # self.sold_listing_df. Repeating it here is defensive/idempotent (a second
    # replace/dropna is a no-op if there's nothing left to clean) so this method
    # remains correct regardless of call order relative to compute_5_year_metrics().
    self.sold_listing_df['guid'].replace("None", np.nan, inplace=True)
    self.sold_listing_df.dropna(subset=['guid'], inplace=True)

    if self.sold_listing_df.empty:
      self.logger.warning(f"No sold listings available for {self.prov_code} - skipping quarterly metrics computation.")
      empty_cols = ['geog_id', 'propertyType', 'geo_level']
      self.final_quarterly_price_series = pd.DataFrame(columns=empty_cols)
      self.final_quarterly_dom_series = pd.DataFrame(columns=empty_cols)
      self.final_quarterly_over_ask_series = pd.DataFrame(columns=empty_cols)
      self.final_quarterly_below_ask_series = pd.DataFrame(columns=empty_cols)
      self.final_quarterly_sold_listing_count_series = pd.DataFrame(columns=empty_cols)
      return

    while start_date < current_date_ts:
      end_date = min(start_date + pd.DateOffset(months=self.BATCH_SIZE_MONTHS), current_date_ts)

      batch_df = self._get_batch(start_date, end_date)
      expanded_batch_df = self._expand_batch(batch_df)

      price_series, dom_series, over_ask_series, below_ask_series, sold_listing_count_series = self.compute_quarterly_metrics(expanded_batch_df)

      all_quarterly_price_series.append(price_series)
      all_quarterly_dom_series.append(dom_series)
      all_quarterly_over_ask_series.append(over_ask_series)
      all_quarterly_below_ask_series.append(below_ask_series)
      all_quarterly_sold_listing_count_series.append(sold_listing_count_series)

      start_date = end_date

    # Merge results from all batches on 'geog_id' and 'propertyType'
    self.final_quarterly_price_series = self._merge_series(all_quarterly_price_series)
    self.final_quarterly_dom_series = self._merge_series(all_quarterly_dom_series)
    self.final_quarterly_over_ask_series = self._merge_series(all_quarterly_over_ask_series)
    self.final_quarterly_below_ask_series = self._merge_series(all_quarterly_below_ask_series)
    self.final_quarterly_sold_listing_count_series = self._merge_series(all_quarterly_sold_listing_count_series)

    # Add 'geo_level' column to each final series
    def _extract_geo_level(geog_id):
      match = re.match(r'g(\d+)_', geog_id)
      if match:
          return int(match.group(1))
      return None  # or handle unexpected patterns as needed

    self.final_quarterly_price_series['geo_level'] = self.final_quarterly_price_series['geog_id'].apply(_extract_geo_level)
    self.final_quarterly_dom_series['geo_level'] = self.final_quarterly_dom_series['geog_id'].apply(_extract_geo_level)
    self.final_quarterly_over_ask_series['geo_level'] = self.final_quarterly_over_ask_series['geog_id'].apply(_extract_geo_level)
    self.final_quarterly_below_ask_series['geo_level'] = self.final_quarterly_below_ask_series['geog_id'].apply(_extract_geo_level)
    self.final_quarterly_sold_listing_count_series['geo_level'] = self.final_quarterly_sold_listing_count_series['geog_id'].apply(_extract_geo_level)


  def add_geog_ids_to_sold_listings(self):
    """
    Warning: this method is obsolete
    """
    legacy_data_path = False   # TODO: remove this when guid bug is fixed on the ES.

    # Function to parse geog_ids
    def parse_geog_ids(geog_string):
      if pd.isna(geog_string):
        return {}
      geog_ids = geog_string.split(',')
      parsed = {}
      for geog_id in geog_ids:
        match = re.match(r'g(\d+)_\w+', geog_id)
        if match:
          level = match.group(1)
          parsed[f'geog_id_{level}'] = geog_id
      return parsed
    
    # TODO: we need to remove legacy path before deployment, this shouldnt be here.
    if legacy_data_path:
      # Merge the geo_entry_df with the sold_listing_df
      self.sold_listing_df = join_df(self.sold_listing_df, 
                                    self.geo_entry_df[['MLS', 'CITY', 'PROV_STATE', 'GEOGRAPHIES']], 
                                    left_on=['mls', 'city', 'provState'], 
                                    right_on=['MLS', 'CITY', 'PROV_STATE'], 
                                    how='left')

      # Apply parsing function and create new columns
      geog_data = self.sold_listing_df.GEOGRAPHIES.apply(parse_geog_ids)
      for level in ['10', '20', '30', '40']:
        self.sold_listing_df[f'geog_id_{level}'] = geog_data.apply(lambda x: x.get(f'geog_id_{level}'))
    else:
      if 'guid' in self.sold_listing_df.columns:
        geo_data = self.sold_listing_df.guid.apply(parse_geog_ids)
        for level in self.geo_levels:
          self.sold_listing_df[f'geog_id_{level}'] = geo_data.apply(lambda x: x.get(f'geog_id_{level}'))
      else:
        self.logger.error("No GUID column found in sold_listing_df. Cannot proceed with geog_id mapping.")
        raise ValueError("No GUID column found in sold_listing_df. Cannot proceed with geog_id mapping.")
    
    
  
  def update_mkt_trends_ts_index(self):
    """
    Updates the market trends time series index in ES with new median price,
    days on market (DOM), and over-ask percentage metrics, both monthly and
    quarterly.

    Returns:
        tuple: A tuple containing the number of successfully updated documents and a list of any failures.
    """
    def generate_actions():
      # Process price series
      for _, row in self.diff_price_series.iterrows():
        new_metrics = {
          "median_sold_price": []
        }

        for col in self.diff_price_series.columns:
          if col.startswith('20'):
            month = col
            value = row[col]
            if pd.notna(value):
              new_metrics["median_sold_price"].append({
                "month": month,
                "value": float(value)
              })

        property_type_id = "ALL" if row['propertyType'] is None else row['propertyType']            
        composite_id = f"{row['geog_id']}_{property_type_id}"

        yield {
          "_op_type": "update",
          "_index": self.datastore.mkt_trends_index_name,
          "_id": composite_id,
          "script": {
            "source": """
            if (ctx._source.metrics == null) {
              ctx._source.metrics = new HashMap();
            }
            ctx._source.metrics.median_sold_price = params.new_metrics.median_sold_price;
            ctx._source.geog_id = params.geog_id;
            ctx._source.propertyType = params.propertyType;
            ctx._source.geo_level = params.geo_level;
            ctx._source.last_updated = params.last_updated;
            """,
            "params": {
              "new_metrics": new_metrics,
              "geog_id": row['geog_id'],
              "propertyType": property_type_id,
              "geo_level": int(row['geo_level']),
              "last_updated": self.get_current_datetime().isoformat()
            }
          },
          "upsert": {
            "geog_id": row['geog_id'],
            "propertyType": property_type_id,
            "geo_level": int(row['geo_level']),
            "metrics": new_metrics,
            "last_updated": self.get_current_datetime().isoformat()
          }
        }

      # Process DOM series
      for _, row in self.diff_dom_series.iterrows():
        new_metrics = {
          "median_dom": []
        }

        for col in self.diff_dom_series.columns:
          if col.startswith('20'):
            month = col
            value = row[col]
            if pd.notna(value):
              new_metrics["median_dom"].append({
                "month": month,
                "value": float(value)
              })

        property_type_id = "ALL" if row['propertyType'] is None else row['propertyType']            
        composite_id = f"{row['geog_id']}_{property_type_id}"

        yield {
          "_op_type": "update",
          "_index": self.datastore.mkt_trends_index_name,
          "_id": composite_id,
          "script": {
            "source": """
            if (ctx._source.metrics == null) {
              ctx._source.metrics = new HashMap();
            }
            ctx._source.metrics.median_dom = params.new_metrics.median_dom;
            ctx._source.geog_id = params.geog_id;
            ctx._source.propertyType = params.propertyType;
            ctx._source.geo_level = params.geo_level;
            ctx._source.last_updated = params.last_updated;
            """,
            "params": {
              "new_metrics": new_metrics,
              "geog_id": row['geog_id'],
              "propertyType": property_type_id,
              "geo_level": int(row['geo_level']),
              "last_updated": self.get_current_datetime().isoformat()
            }
          },
          "upsert": {
            "geog_id": row['geog_id'],
            "propertyType": property_type_id,
            "geo_level": int(row['geo_level']),
            "metrics": new_metrics,
            "last_updated": self.get_current_datetime().isoformat()
          }
        }

      # Process over-ask % series
      for _, row in self.diff_over_ask_series.iterrows():
        new_metrics = {
          "over_ask_percentage": []
        }

        for col in self.diff_over_ask_series.columns:
          if col.startswith('20'):
            month = col
            value = row[col]
            if pd.notna(value):
              new_metrics["over_ask_percentage"].append({
                "month": month,
                "value": round(float(value), self.OVER_ASK_PERC_ROUND_DIGITS)
              })

        property_type_id = "ALL" if row['propertyType'] is None else row['propertyType']
        composite_id = f"{row['geog_id']}_{property_type_id}"

        yield {
          "_op_type": "update",
          "_index": self.datastore.mkt_trends_index_name,
          "_id": composite_id,
          "script": {
            "source": """
            if (ctx._source.metrics == null) {
              ctx._source.metrics = new HashMap();
            }
            ctx._source.metrics.over_ask_percentage = params.new_metrics.over_ask_percentage;
            ctx._source.geog_id = params.geog_id;
            ctx._source.propertyType = params.propertyType;
            ctx._source.geo_level = params.geo_level;
            ctx._source.last_updated = params.last_updated;
            """,
            "params": {
              "new_metrics": new_metrics,
              "geog_id": row['geog_id'],
              "propertyType": property_type_id,
              "geo_level": int(row['geo_level']),
              "last_updated": self.get_current_datetime().isoformat()
            }
          },
          "upsert": {
            "geog_id": row['geog_id'],
            "propertyType": property_type_id,
            "geo_level": int(row['geo_level']),
            "metrics": new_metrics,
            "last_updated": self.get_current_datetime().isoformat()
          }
        }

      # Process below-ask % series
      for _, row in self.diff_below_ask_series.iterrows():
        new_metrics = {
          "below_ask_percentage": []
        }

        for col in self.diff_below_ask_series.columns:
          if col.startswith('20'):
            month = col
            value = row[col]
            if pd.notna(value):
              new_metrics["below_ask_percentage"].append({
                "month": month,
                "value": round(float(value), self.BELOW_ASK_PERC_ROUND_DIGITS)
              })

        property_type_id = "ALL" if row['propertyType'] is None else row['propertyType']
        composite_id = f"{row['geog_id']}_{property_type_id}"

        yield {
          "_op_type": "update",
          "_index": self.datastore.mkt_trends_index_name,
          "_id": composite_id,
          "script": {
            "source": """
            if (ctx._source.metrics == null) {
              ctx._source.metrics = new HashMap();
            }
            ctx._source.metrics.below_ask_percentage = params.new_metrics.below_ask_percentage;
            ctx._source.geog_id = params.geog_id;
            ctx._source.propertyType = params.propertyType;
            ctx._source.geo_level = params.geo_level;
            ctx._source.last_updated = params.last_updated;
            """,
            "params": {
              "new_metrics": new_metrics,
              "geog_id": row['geog_id'],
              "propertyType": property_type_id,
              "geo_level": int(row['geo_level']),
              "last_updated": self.get_current_datetime().isoformat()
            }
          },
          "upsert": {
            "geog_id": row['geog_id'],
            "propertyType": property_type_id,
            "geo_level": int(row['geo_level']),
            "metrics": new_metrics,
            "last_updated": self.get_current_datetime().isoformat()
          }
        }

      # Process listing count series
      for _, row in self.diff_sold_listing_count_series.iterrows():
        new_metrics = {
          "sold_listing_count": []
        }

        for col in self.diff_sold_listing_count_series.columns:
          if col.startswith('20'):
            month = col
            value = row[col]
            if pd.notna(value):
              new_metrics["sold_listing_count"].append({
                "month": month,
                "value": int(value)
              })

        property_type_id = "ALL" if row['propertyType'] is None else row['propertyType']
        composite_id = f"{row['geog_id']}_{property_type_id}"

        yield {
          "_op_type": "update",
          "_index": self.datastore.mkt_trends_index_name,
          "_id": composite_id,
          "script": {
            "source": """
            if (ctx._source.metrics == null) {
              ctx._source.metrics = new HashMap();
            }
            ctx._source.metrics.sold_listing_count = params.new_metrics.sold_listing_count;
            ctx._source.geog_id = params.geog_id;
            ctx._source.propertyType = params.propertyType;
            ctx._source.geo_level = params.geo_level;
            ctx._source.last_updated = params.last_updated;
            """,
            "params": {
              "new_metrics": new_metrics,
              "geog_id": row['geog_id'],
              "propertyType": property_type_id,
              "geo_level": int(row['geo_level']),
              "last_updated": self.get_current_datetime().isoformat()
            }
          },
          "upsert": {
            "geog_id": row['geog_id'],
            "propertyType": property_type_id,
            "geo_level": int(row['geo_level']),
            "metrics": new_metrics,
            "last_updated": self.get_current_datetime().isoformat()
          }
        }

      # Process median sold-minus-ask series. Guarded against None in case the transform
      # resume branch loaded a pre-upgrade checkpoint that predates this field.
      if self.diff_median_sold_minus_ask_series is not None:
        for _, row in self.diff_median_sold_minus_ask_series.iterrows():
          new_metrics = {
            "median_sold_minus_ask": []
          }

          for col in self.diff_median_sold_minus_ask_series.columns:
            if col.startswith('20'):
              month = col
              value = row[col]
              if pd.notna(value):
                new_metrics["median_sold_minus_ask"].append({
                  "month": month,
                  "value": float(value)
                })

          property_type_id = "ALL" if row['propertyType'] is None else row['propertyType']
          composite_id = f"{row['geog_id']}_{property_type_id}"

          yield {
            "_op_type": "update",
            "_index": self.datastore.mkt_trends_index_name,
            "_id": composite_id,
            "script": {
              "source": """
              if (ctx._source.metrics == null) {
                ctx._source.metrics = new HashMap();
              }
              ctx._source.metrics.median_sold_minus_ask = params.new_metrics.median_sold_minus_ask;
              ctx._source.geog_id = params.geog_id;
              ctx._source.propertyType = params.propertyType;
              ctx._source.geo_level = params.geo_level;
              ctx._source.last_updated = params.last_updated;
              """,
              "params": {
                "new_metrics": new_metrics,
                "geog_id": row['geog_id'],
                "propertyType": property_type_id,
                "geo_level": int(row['geo_level']),
                "last_updated": self.get_current_datetime().isoformat()
              }
            },
            "upsert": {
              "geog_id": row['geog_id'],
              "propertyType": property_type_id,
              "geo_level": int(row['geo_level']),
              "metrics": new_metrics,
              "last_updated": self.get_current_datetime().isoformat()
            }
          }

      if self.ENABLE_QUARTERLY_METRICS:
        # Process quarterly price series
        for _, row in self.diff_quarterly_price_series.iterrows():
          new_metrics = {
            "quarterly_median_sold_price": []
          }

          for col in self.diff_quarterly_price_series.columns:
            if col.startswith('20'):
              quarter = col
              value = row[col]
              if pd.notna(value):
                new_metrics["quarterly_median_sold_price"].append({
                  "quarter": quarter,
                  "value": float(value)
                })

          property_type_id = "ALL" if row['propertyType'] is None else row['propertyType']
          composite_id = f"{row['geog_id']}_{property_type_id}"

          yield {
            "_op_type": "update",
            "_index": self.datastore.mkt_trends_index_name,
            "_id": composite_id,
            "script": {
              "source": """
              if (ctx._source.metrics == null) {
                ctx._source.metrics = new HashMap();
              }
              ctx._source.metrics.quarterly_median_sold_price = params.new_metrics.quarterly_median_sold_price;
              ctx._source.geog_id = params.geog_id;
              ctx._source.propertyType = params.propertyType;
              ctx._source.geo_level = params.geo_level;
              ctx._source.last_updated = params.last_updated;
              """,
              "params": {
                "new_metrics": new_metrics,
                "geog_id": row['geog_id'],
                "propertyType": property_type_id,
                "geo_level": int(row['geo_level']),
                "last_updated": self.get_current_datetime().isoformat()
              }
            },
            "upsert": {
              "geog_id": row['geog_id'],
              "propertyType": property_type_id,
              "geo_level": int(row['geo_level']),
              "metrics": new_metrics,
              "last_updated": self.get_current_datetime().isoformat()
            }
          }

        # Process quarterly DOM series
        for _, row in self.diff_quarterly_dom_series.iterrows():
          new_metrics = {
            "quarterly_median_dom": []
          }

          for col in self.diff_quarterly_dom_series.columns:
            if col.startswith('20'):
              quarter = col
              value = row[col]
              if pd.notna(value):
                new_metrics["quarterly_median_dom"].append({
                  "quarter": quarter,
                  "value": float(value)
                })

          property_type_id = "ALL" if row['propertyType'] is None else row['propertyType']
          composite_id = f"{row['geog_id']}_{property_type_id}"

          yield {
            "_op_type": "update",
            "_index": self.datastore.mkt_trends_index_name,
            "_id": composite_id,
            "script": {
              "source": """
              if (ctx._source.metrics == null) {
                ctx._source.metrics = new HashMap();
              }
              ctx._source.metrics.quarterly_median_dom = params.new_metrics.quarterly_median_dom;
              ctx._source.geog_id = params.geog_id;
              ctx._source.propertyType = params.propertyType;
              ctx._source.geo_level = params.geo_level;
              ctx._source.last_updated = params.last_updated;
              """,
              "params": {
                "new_metrics": new_metrics,
                "geog_id": row['geog_id'],
                "propertyType": property_type_id,
                "geo_level": int(row['geo_level']),
                "last_updated": self.get_current_datetime().isoformat()
              }
            },
            "upsert": {
              "geog_id": row['geog_id'],
              "propertyType": property_type_id,
              "geo_level": int(row['geo_level']),
              "metrics": new_metrics,
              "last_updated": self.get_current_datetime().isoformat()
            }
          }

        # Process quarterly over-ask % series
        for _, row in self.diff_quarterly_over_ask_series.iterrows():
          new_metrics = {
            "quarterly_over_ask_percentage": []
          }

          for col in self.diff_quarterly_over_ask_series.columns:
            if col.startswith('20'):
              quarter = col
              value = row[col]
              if pd.notna(value):
                new_metrics["quarterly_over_ask_percentage"].append({
                  "quarter": quarter,
                  "value": round(float(value), self.OVER_ASK_PERC_ROUND_DIGITS)
                })

          property_type_id = "ALL" if row['propertyType'] is None else row['propertyType']
          composite_id = f"{row['geog_id']}_{property_type_id}"

          yield {
            "_op_type": "update",
            "_index": self.datastore.mkt_trends_index_name,
            "_id": composite_id,
            "script": {
              "source": """
              if (ctx._source.metrics == null) {
                ctx._source.metrics = new HashMap();
              }
              ctx._source.metrics.quarterly_over_ask_percentage = params.new_metrics.quarterly_over_ask_percentage;
              ctx._source.geog_id = params.geog_id;
              ctx._source.propertyType = params.propertyType;
              ctx._source.geo_level = params.geo_level;
              ctx._source.last_updated = params.last_updated;
              """,
              "params": {
                "new_metrics": new_metrics,
                "geog_id": row['geog_id'],
                "propertyType": property_type_id,
                "geo_level": int(row['geo_level']),
                "last_updated": self.get_current_datetime().isoformat()
              }
            },
            "upsert": {
              "geog_id": row['geog_id'],
              "propertyType": property_type_id,
              "geo_level": int(row['geo_level']),
              "metrics": new_metrics,
              "last_updated": self.get_current_datetime().isoformat()
            }
          }

        # Process quarterly below-ask % series
        for _, row in self.diff_quarterly_below_ask_series.iterrows():
          new_metrics = {
            "quarterly_below_ask_percentage": []
          }

          for col in self.diff_quarterly_below_ask_series.columns:
            if col.startswith('20'):
              quarter = col
              value = row[col]
              if pd.notna(value):
                new_metrics["quarterly_below_ask_percentage"].append({
                  "quarter": quarter,
                  "value": round(float(value), self.BELOW_ASK_PERC_ROUND_DIGITS)
                })

          property_type_id = "ALL" if row['propertyType'] is None else row['propertyType']
          composite_id = f"{row['geog_id']}_{property_type_id}"

          yield {
            "_op_type": "update",
            "_index": self.datastore.mkt_trends_index_name,
            "_id": composite_id,
            "script": {
              "source": """
              if (ctx._source.metrics == null) {
                ctx._source.metrics = new HashMap();
              }
              ctx._source.metrics.quarterly_below_ask_percentage = params.new_metrics.quarterly_below_ask_percentage;
              ctx._source.geog_id = params.geog_id;
              ctx._source.propertyType = params.propertyType;
              ctx._source.geo_level = params.geo_level;
              ctx._source.last_updated = params.last_updated;
              """,
              "params": {
                "new_metrics": new_metrics,
                "geog_id": row['geog_id'],
                "propertyType": property_type_id,
                "geo_level": int(row['geo_level']),
                "last_updated": self.get_current_datetime().isoformat()
              }
            },
            "upsert": {
              "geog_id": row['geog_id'],
              "propertyType": property_type_id,
              "geo_level": int(row['geo_level']),
              "metrics": new_metrics,
              "last_updated": self.get_current_datetime().isoformat()
            }
          }

        # Process quarterly listing count series
        for _, row in self.diff_quarterly_sold_listing_count_series.iterrows():
          new_metrics = {
            "quarterly_sold_listing_count": []
          }

          for col in self.diff_quarterly_sold_listing_count_series.columns:
            if col.startswith('20'):
              quarter = col
              value = row[col]
              if pd.notna(value):
                new_metrics["quarterly_sold_listing_count"].append({
                  "quarter": quarter,
                  "value": int(value)
                })

          property_type_id = "ALL" if row['propertyType'] is None else row['propertyType']
          composite_id = f"{row['geog_id']}_{property_type_id}"

          yield {
            "_op_type": "update",
            "_index": self.datastore.mkt_trends_index_name,
            "_id": composite_id,
            "script": {
              "source": """
              if (ctx._source.metrics == null) {
                ctx._source.metrics = new HashMap();
              }
              ctx._source.metrics.quarterly_sold_listing_count = params.new_metrics.quarterly_sold_listing_count;
              ctx._source.geog_id = params.geog_id;
              ctx._source.propertyType = params.propertyType;
              ctx._source.geo_level = params.geo_level;
              ctx._source.last_updated = params.last_updated;
              """,
              "params": {
                "new_metrics": new_metrics,
                "geog_id": row['geog_id'],
                "propertyType": property_type_id,
                "geo_level": int(row['geo_level']),
                "last_updated": self.get_current_datetime().isoformat()
              }
            },
            "upsert": {
              "geog_id": row['geog_id'],
              "propertyType": property_type_id,
              "geo_level": int(row['geo_level']),
              "metrics": new_metrics,
              "last_updated": self.get_current_datetime().isoformat()
            }
          }

    # Perform bulk update
    success, failed = bulk(self.datastore.es, generate_actions(), raise_on_error=False, raise_on_exception=False)

    self.logger.info(f"Successfully updated {success} docs")
    if failed: self.logger.error(f"Failed to update {len(failed)} docs")

    return success, failed

  
  def delete_all_mkt_trends_ts(self):
    """
    Deletes all documents from the market trends time series index 
    This probably shouldnt be done often, since it also removes
     - monthly median price
     - monthly new listing
     - absorption rate
     - etc.
    """
    query = {
      "query": {
        "match_all": {}
      }
    }
    response = self.datastore.es.delete_by_query(index=self.datastore.mkt_trends_index_name, body=query)
    deleted_count = response["deleted"]
    self.logger.info(f"Deleted {deleted_count} documents from {self.datastore.mkt_trends_index_name}")


  def remove_metrics_from_mkt_trends_ts(self):
    '''
    This method selectively removes only the metrics computed by SoldMedianMetricsProcessor
    from the mkt trends index, preserving other important metrics.
    '''
    def generate_actions():
      for hit in scan(self.datastore.es, 
                      index=self.datastore.mkt_trends_index_name, 
                      query={"query": {"match_all": {}}}):
        yield {
          "_op_type": "update",
          "_index": self.datastore.mkt_trends_index_name,
          "_id": hit["_id"],
          "script": {
            "source": """
              if (ctx._source.metrics != null) {
                ctx._source.metrics.remove('median_sold_price');
                ctx._source.metrics.remove('median_dom');
                ctx._source.metrics.remove('over_ask_percentage');
                ctx._source.metrics.remove('below_ask_percentage');
                ctx._source.metrics.remove('sold_listing_count');
                ctx._source.metrics.remove('median_sold_minus_ask');
                ctx._source.metrics.remove('quarterly_median_sold_price');
                ctx._source.metrics.remove('quarterly_median_dom');
                ctx._source.metrics.remove('quarterly_over_ask_percentage');
                ctx._source.metrics.remove('quarterly_below_ask_percentage');
                ctx._source.metrics.remove('quarterly_sold_listing_count');
              }
            """,
          }
        }

    # Perform bulk update
    success, failed = bulk(self.datastore.es, generate_actions(), stats_only=True, raise_on_error=False)

    self.logger.info(f"Successfully updated {success} documents")
    if failed:
      self.logger.error(f"Failed to update {failed} documents")

    return success, failed

  """
  def _update_es_sold_listings_with_guid(self) -> None:
    '''
    Fix legacy sold listings with guid (aka geog_id).
    Run this only after carefully preparing self.sold_listing_df
    '''
    def generate_updates():
      for _, row in self.sold_listing_df.iterrows():
        yield {
          '_op_type': 'update',
          '_index': self.datastore.sold_listing_index_name,
          '_id': row['_id'],
          'doc': {
            'guid': row['GEOGRAPHIES'] if pd.notna(row['GEOGRAPHIES']) else None
          }
        }

    # Perform bulk update
    bulk(self.datastore.es, generate_updates())
  """

  def _get_delta_dataframe(self, current_df, prev_df) -> pd.DataFrame:
    """
    Identify the delta changes between the current and previous DataFrames.

    This function compares the current DataFrame to the previous DataFrame and identifies
    rows that are either new or have changed. If the columns have changed between the
    two DataFrames, it considers the entire current DataFrame as changed. It ensures
    that the resulting delta DataFrame has the same columns as the original current DataFrame.

    Parameters:
    current_df (pd.DataFrame): The current DataFrame with the latest data.
    prev_df (pd.DataFrame): The previous DataFrame with the data to compare against.

    Returns:
    pd.DataFrame: A DataFrame containing only the rows that are new or have changed,
                  with the columns in the same order as the original current DataFrame.
    """
    # Step 1: Check if columns have changed
    if set(prev_df.columns) != set(current_df.columns):
      # Columns have changed, consider everything as changed
      delta_df = current_df.copy()
    else:
      original_columns = current_df.columns.tolist()
      # Columns have not changed, proceed with finding the delta
      # Ensure both dataframes have the same columns
      all_columns = list(set(prev_df.columns).union(set(current_df.columns)))

      prev_df = prev_df.reindex(columns=all_columns, fill_value=np.nan)
      current_df = current_df.reindex(columns=all_columns, fill_value=np.nan)

      # Sort dataframes to ensure alignment when comparing
      prev_df = prev_df.sort_values(by=['geog_id', 'propertyType']).reset_index(drop=True)
      current_df = current_df.sort_values(by=['geog_id', 'propertyType']).reset_index(drop=True)

      # Merge the dataframes on composite keys to identify new and changed rows
      merged_df = pd.merge(prev_df, current_df, on=['geog_id', 'propertyType'], how='outer', suffixes=('_prev', '_curr'), indicator=True)

      # Identify new rows and changed rows
      def row_changed(row):
        for col in all_columns:
          if col not in ['geog_id', 'propertyType', '_merge']:
            if not pd.isna(row[f'{col}_prev']) or not pd.isna(row[f'{col}_curr']):
              if row[f'{col}_prev'] != row[f'{col}_curr']:
                return True
        return False

      new_or_changed_rows = merged_df[
          (merged_df['_merge'] == 'right_only') | 
          ((merged_df['_merge'] == 'both') & merged_df.apply(row_changed, axis=1))
      ]

      # Extract the relevant columns for the delta dataframe
      relevant_columns = ['geog_id', 'propertyType'] + [col for col in current_df.columns if col not in ['geog_id', 'propertyType']]
      delta_df = new_or_changed_rows[['geog_id', 'propertyType'] + [f'{col}_curr' for col in relevant_columns if col not in ['geog_id', 'propertyType']]].copy()
      delta_df.columns = ['geog_id', 'propertyType'] + [col.replace('_curr', '') for col in delta_df.columns if col not in ['geog_id', 'propertyType']]

      # Drop the rows where all values except 'geog_id' and 'propertyType' are NaN (if such rows are not meaningful)
      delta_df = delta_df.dropna(how='all', subset=[col for col in delta_df.columns if col not in ['geog_id', 'propertyType']])

      # Rearrange columns to match the original order of current_df
      delta_df = delta_df[original_columns]
      current_df = current_df[original_columns]
      prev_df = prev_df[original_columns]
    
    return delta_df

  

  def delete_checkpoints_data(self):
    self.cache.delete(f"{self.cache_prefix}{self.job_id}_diff_price_series")
    self.cache.delete(f"{self.cache_prefix}{self.job_id}_diff_dom_series")
    self.cache.delete(f"{self.cache_prefix}{self.job_id}_diff_over_ask_series")
    self.cache.delete(f"{self.cache_prefix}{self.job_id}_diff_below_ask_series")
    self.cache.delete(f"{self.cache_prefix}{self.job_id}_diff_sold_listing_count_series")
    self.cache.delete(f"{self.cache_prefix}{self.job_id}_diff_median_sold_minus_ask_series")

    if self.ENABLE_QUARTERLY_METRICS:
      self.cache.delete(f"{self.cache_prefix}{self.job_id}_diff_quarterly_price_series")
      self.cache.delete(f"{self.cache_prefix}{self.job_id}_diff_quarterly_dom_series")
      self.cache.delete(f"{self.cache_prefix}{self.job_id}_diff_quarterly_over_ask_series")
      self.cache.delete(f"{self.cache_prefix}{self.job_id}_diff_quarterly_below_ask_series")
      self.cache.delete(f"{self.cache_prefix}{self.job_id}_diff_quarterly_sold_listing_count_series")


if __name__ == '__main__':
  job_id = 'hist_median_metrics_xxx'
  uat_datastore = Datastore(host='localhost', port=9201)
  prod_datastore = Datastore(host='localhost', port=9202)

  processor = SoldMedianMetricsProcessor(
    job_id=job_id,
    datastore=prod_datastore
  )

  # during dev, we extract from PROD but update the UAT as a temporary workaround
  processor.simulate_failure_at = 'transform'
  try:
    processor.run()
  except Exception as e:
    print(e)

  # during dev, continue with the UAT datastore
  processor = SoldMedianMetricsProcessor(
    job_id=job_id,
    datastore=uat_datastore
  )
  processor.run()

  # repeat the above steps every few days or weekly, this will allow a partial current month calculation.


""" Sample doc from the mkt_trends_current index: 
{'geog_id': 'g30_dpz89rm7',
 'propertyType': 'DETACHED',
 'geo_level': 30,
 'metrics': {
 
  'median_sold_price': [{'month': '2023-01', 'value': 1789000.0},
   {'month': '2023-02', 'value': 1320000.0},
   {'month': '2023-03', 'value': 1352500.0},
   {'month': '2023-04', 'value': 1550000.0},
   etc. etc. 
   {'month': '2024-05', 'value': 1435000.0},
   {'month': '2024-06', 'value': 1350000.0},
   {'month': '2024-07', 'value': 1261750.0}],

  'median_dom': [{'month': '2023-01', 'value': 2.0},
   {'month': '2023-02', 'value': 7.0},
   {'month': '2023-03', 'value': 7.0},
   {'month': '2023-04', 'value': 8.0},
   etc. etc.
   {'month': '2024-05', 'value': 9.0},
   {'month': '2024-06', 'value': 9.0},
   {'month': '2024-07', 'value': 14.5}],

  'last_mth_median_asking_price': [{'month': '2024-07', 'value': 1500000.0}],
  'last_mth_new_listings': [{'month': '2024-07', 'value': 887}],
  'absorption_rate': [{'month': '2024-07', 'value': 0.0399}],

  'over_ask_percentage': [{'month': '2023-01', 'value': 66.67},
   {'month': '2023-02', 'value': 53.85},
   {'month': '2023-03', 'value': 45.74},
   {'month': '2023-04', 'value': 40.0},
   etc. etc.
   {'month': '2024-05', 'value': 50.8},
   {'month': '2024-06', 'value': 50.41},
   {'month': '2024-07', 'value': 36.67}],

   'below_ask_percentage': [{'date': '2023-02', 'value': 25.0},
    {'month': '2023-03', 'value': 20.0},
    {'month': '2023-04', 'value': 27.27},
    {'month': '2023-05', 'value': 52.38},
    etc. etc.
    {'month': '2024-06', 'value': 44.44},
    {'month': '2024-07', 'value': 50.0},
    {'month': '2024-08', 'value': 50.0}],

    'sold_listing_count': [{'month': '2019-09', 'value': 122},
    {'month': '2019-10', 'value': 127},
    {'month': '2019-11', 'value': 95},
    {'month': '2019-12', 'value': 54}],

    'quarterly_median_sold_price': [{'quarter': '2023-Q1', 'value': 1450000.0},
     etc. etc.
     {'quarter': '2026-Q2', 'value': 1310000.0}],
    'quarterly_median_dom': [{'quarter': '2023-Q1', 'value': 6.0},
     etc. etc.
     {'quarter': '2026-Q2', 'value': 11.0}],
    'quarterly_over_ask_percentage': [{'quarter': '2023-Q1', 'value': 55.2},
     etc. etc.
     {'quarter': '2026-Q2', 'value': 42.1}],
    'quarterly_below_ask_percentage': [{'quarter': '2023-Q1', 'value': 22.4},
     etc. etc.
     {'quarter': '2026-Q2', 'value': 48.9}],
    'quarterly_sold_listing_count': [{'quarter': '2023-Q1', 'value': 341},
     etc. etc.
     {'quarter': '2026-Q2', 'value': 298}]
   },
   
  

 'last_updated': '2024-08-08T03:59:24.281335'}
"""

""" Sample price times series df
+--------------+-------------+----------+----------+----------+------+----------+----------+----------+----------+
| geog_id      | propertyType| 2023-01  | 2023-02  | 2023-03  | ...  | 2024-05  | 2024-06  | 2024-07  | geo_level|
+--------------+-------------+----------+----------+----------+------+----------+----------+----------+----------+
| g40_f8543be9 | None        | NaN      | 162550.0 | 367450.0 | ...  | 289000.0 | 389900.0 | 300000.0 | 40       |
| g40_f8543be9 | DETACHED    | NaN      | 162550.0 | 367450.0 | ...  | 286000.0 | 389900.0 | 300000.0 | 40       |
| g40_f85dce8h | None        | NaN      | 74900.0  | 165625.0 | ...  | 196000.0 | 367000.0 | 252500.0 | 40       |
+--------------+-------------+----------+----------+----------+------+----------+----------+----------+----------+

Sample DOM times series df
+--------------+-------------+----------+----------+----------+------+----------+----------+----------+----------+
| geog_id      | propertyType| 2023-01  | 2023-02  | 2023-03  | ...  | 2024-05  | 2024-06  | 2024-07  | geo_level|
+--------------+-------------+----------+----------+----------+------+----------+----------+----------+----------+
| g40_f8543be9 | None        | NaN      | 22.0     | 23.5     | ...  | 83.0     | 30.0     | 24.0     | 40       |
| g40_f8543be9 | DETACHED    | NaN      | 22.0     | 23.5     | ...  | 67.0     | 30.0     | 24.0     | 40       |
| g40_f85dce8h | None        | NaN      | 16.0     | 18.0     | ...  | 32.5     | 33.0     | 19.0     | 40       |
+--------------+-------------+----------+----------+----------+------+----------+----------+----------+----------+

"""
