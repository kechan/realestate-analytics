# Stale sold metrics on vanished series (known issue, not fixed)

**Status (2026-12-13): known and accepted, no general fix.** Fix individual docs case by case if anyone reports one.
A complete, tested fix exists as an unapplied patch:
[`docs/patches/stale_vanished_sold_series_fix.patch`](patches/stale_vanished_sold_series_fix.patch). It applies
cleanly to `d6e2ec8`; re-check before using it on a later HEAD.

## Symptom

Some `rlp_mkt_trends_current` docs carry sold metrics (`median_sold_price`, `median_dom`, `over_ask_percentage`,
`below_ask_percentage`, `sold_listing_count`) that the current IMS sold data (`rlp_ims_sold_listing_current`) no
longer supports. It surfaced after the `median_sold_minus_ask` backfill (commit `d6e2ec8`). That backfill published
the full current series, so these docs ended up as the only ones with `median_sold_price` but **no**
`median_sold_minus_ask`. The new metric is correctly absent: today's computation has no row for those series.

Examples (PROD, 2026-12-13):
- `g30_dpwwn0s2_CONDO`: still shows 2026-05. That month has no CONDO sale now; the listings were reclassified to
  DETACHED/OTHER by a CSV correction.
- `g30_c28hwemz_*`, `g30_c31ndeyt_*`: still show 2026-04. Both have zero IMS sales in 2026-04 now.

## Root cause (`SoldMedianMetricsProcessor`, `realestate_analytics/etl/historic_sold_median_metrics.py`)

Line numbers below are as of `d6e2ec8`.

1. `transform()` (~l.207) computes the full current 5-year series (`final_*`). It publishes only the delta against
   the previous run's cached series, via `_get_delta_dataframe(final, prev)`.
2. `_get_delta_dataframe` (~l.1602) keeps `right_only` rows (new) and changed `both` rows (~l.1649). A
   **`left_only` row (in prev, gone from current) is dropped.** Also, a `both` row whose values all became NaN is
   dropped by the `dropna` at ~l.1659.
3. `update_mkt_trends_ts_index` (~l.938) replaces a whole metric array per doc
   (`ctx._source.metrics.median_sold_price = ...`, ~l.976), but only for rows in `diff_*`. A vanished series is
   never in `diff_*`, so its doc is never touched again and the old array stays.
4. The month-roll path doesn't help either. When the month columns change, `_get_delta_dataframe` republishes all
   of `current` (~l.1622), but vanished rows aren't in `current`.
5. Then `transform` caches `final` as the next run's prev (~l.309). After one run, the vanished key is gone from the
   cache too, so **no later delta-based step can detect it**. Only a comparison against ES itself can.

A series vanishes when:
- an IMS correction reclassifies its listing's `propertyType`, or changes its sale date or geog; or
- the 5-year window rolls past the series' only month.

A listing deleted from the IMS index does **not** make its series vanish; it stays in the cache (see limit 2 below).

Normal turnover is small: about 0–0.2% of series per month (measured on local caches, 2026-12-13).

## Scope: what the delta does handle

The gap is only a **whole series** (one geog_id + propertyType) dropping to zero sales across all 60 months. Each
run recomputes the full 5-year series from the cached listings. A series with at least one sale anywhere in the
window is compared row by row, and any changed month rewrites its whole ES array. So these all work today:
- a month going from 0 to some sales, or from some sales to 0, inside a series that still has other months;
- a back-dated correction that moves a sale to another month or propertyType, or changes its price (within the
  refetch window, see limit 1);
- a brand-new series appearing.

The acceptance test in the patch confirms this: with clearing disabled, the only mismatches were whole-series
disappearances, never month-level corrections.

## Related limits on "latest IMS is authoritative" (separate from this issue, not fixed)

Both are in `SoldMedianMetricsProcessor._extract_from_datastore()` (line numbers as of `d6e2ec8`):

1. **Corrections to older sales aren't refetched.** A delta run re-pulls only IMS listings whose sale date
   (`WrittenDate`, the default `date_field` of `Datastore.get_ims_sold_listings()`, `es.py` ~l.1301) falls within
   `DELTA_SOLD_LISTINGS_LOOKBACK_DAYS` = 365 days before the last run (~l.69, ~l.139). Those replace the cached
   copies (`drop_duplicates(subset=['_id'], keep='last')`, ~l.156). A later CSV correction to a listing sold more than
   about a year earlier is never refetched, so the old cached version keeps counting.
2. **Listings deleted from the IMS index stay in the cache.** The extract only adds and de-duplicates listings. The
   only rows it drops are sales older than 5 years (~l.161). A listing a CSV drop removes from
   `rlp_ims_sold_listing_current` keeps contributing to the metrics until it ages out of the window. It's unverified
   whether IMS CSV drops ever actually delete listings.

A full re-extract (`cleanup()` then a first-run load of all 5 years) resets both, at the cost of a full publish.

## Scale on PROD (read-only check, 2026-12-13, after all 13 provinces ran)

- **81 docs** have `median_sold_price` but no `median_sold_minus_ask`. That's 0.28% of the 28,942 docs with
  `median_sold_price`.
- **By province:** ON 35, MB 14, AB 13, BC 9, NS 7, QC 3. SK, NB, PE, NL, YT, NT and NU have none.
- **Size:** every one is a single-month series with **1 sale (73 docs) or 2 sales (8 docs)**.
- **By propertyType:** CONDO 28, TOWNHOUSE 23, SEMI-DETACHED 12, DETACHED 11, ALL 7.
- **By geo_level:** 10 → 57, 30 → 22, 20 → 2.
- **By month:** 2026-05 → 53, 2026-04 → 12, 2026-09 → 7, 2026-08 → 5, 2026-07 → 4.
- **Two kinds**, judged by the parent geog's `_ALL` doc and its sales over the last 12 months:
  - About 66 are **thin property-type slices of ordinary geogs**: the parent has 6–468 sales (median about 30).
  - About 15 are **whole geogs with a single sale ever**. In these, both the propertyType doc and the `_ALL` doc are
    stale.
- In about 25 docs, the parent geog has no sale at all in that month now. So the listing didn't just change
  propertyType; it left that geog or month entirely.

Why this marker is only an upper bound: a genuine one-month series whose only sales lack an asking price gets `[]`
for `median_sold_minus_ask` on a full publish. An ES `exists` query treats `[]` as missing. So decide per doc
against the current computation, not by the marker alone.

Detection query (PROD, read-only):

```json
{"query": {"bool": {
  "must":     [{"nested": {"path": "metrics.median_sold_price",     "query": {"exists": {"field": "metrics.median_sold_price.month"}}}}],
  "must_not": [{"nested": {"path": "metrics.median_sold_minus_ask", "query": {"exists": {"field": "metrics.median_sold_minus_ask.month"}}}}]
}}}
```

## Decision (2026-12-13)

Not fixed. These are 1–2-sale series, so their statistics aren't meaningful, and nobody is expected to rely on them.
A general fix touches the delta/load path of a production ETL, and that risk isn't worth it at this scale. If a
specific doc is reported, fix it by hand (see below). Revisit only if it grows or someone needs it.

## Fixing a single doc by hand (PROD write: needs explicit approval)

Remove only the sold-metric fields from that doc; other metrics stay. Check against IMS first that the series really
has no data now.

```bash
. ~/.rlp_es_env && curl -s -X POST -H "Authorization: ApiKey $RLP_LISTING_ES_API_KEY" -H 'Content-Type: application/json' \
  "https://esp.royallepage.ca:443/rlp_mkt_trends_current/_update/<geog_id>_<propertyType>" -d '{
  "script": {
    "source": "for (String f : params.fields) { ctx._source.metrics.remove(f); }",
    "params": {"fields": ["median_sold_price","median_dom","over_ask_percentage","below_ask_percentage",
                          "sold_listing_count","median_sold_minus_ask"]}
  }}'
```

Leave the PROD VM's ETL cache alone. The vanished key is already absent from it, so nothing will re-create the
fields unless the series gets data again, and then the normal delta writes it correctly.

## If we address it systematically later

Acceptance criterion (the "fair test"): **after every run, the sold metrics in ES must equal what is computed from
the IMS sold data as it exists in the index now**, including after CSV corrections and month rolls.

Options:

1. **Apply the patch (prevents new cases; does not clean up existing ones).** What
   [`stale_vanished_sold_series_fix.patch`](patches/stale_vanished_sold_series_fix.patch) does:
   - **No change to `_get_delta_dataframe`.**
   - Adds `_get_vanished_keys(current, prev)`: keys with at least one non-NaN value in prev and none in current.
     ALL is normalized, so None and NaN match.
   - `transform` builds `self.vanished_sold_metrics` per metric: the 6 monthly metrics, plus the 5 quarterly ones
     when `ENABLE_QUARTERLY_METRICS` is on. It checkpoints the result under `{job_id}_vanished_sold_metrics`, so a
     resumed job keeps it.
   - **Guard:** `transform` raises before overwriting the cache if more than 50 docs **and** more than 5% of the
     previous series would vanish. That signals a bad or empty extract, so the run fails loudly and needs a manual
     rerun. This also changes the behaviour for an empty IMS extract, which used to pass silently.
   - `update_mkt_trends_ts_index` runs a second bulk call, `_clear_vanished_sold_metrics`, with one update per doc.
     The painless script removes only the listed fields and sets `last_updated`. It does nothing if none of the
     fields are present, never upserts, and treats a missing doc as skipped, not failed.
   - Adds `tests/test_vanished_sold_metrics.py` (18 tests). They include the fair test end to end: real
     `compute_5_year_metrics` → `transform` → load, over 3 runs (reclassification, deletion, ask-price fix and
     loss, month roll), against a fake ES. ES equals the statistics computed from the listings after every run.
     With clearing disabled, the same test reproduces the PROD pattern.
   - **Verified 2026-12-13** on local ES using synthetic doc ids, which were deleted afterwards.
2. **One-off reconciliation (cleans up existing cases).** For each province, on the PROD VM (it has the caches):
   - Scan the docs carrying sold fields.
   - Compare them with the keys that have data in the cached `five_years_*_series`.
   - Remove the fields of the orphans.
   - Run a dry-run first; the expected upper bound is the 81 above.
   - Applying option 1 alone never cleans these up (see root cause, step 5).
3. **Reconcile against ES every run** instead of against the prev cache. This is self-healing: it also covers cache
   loss and failed loads. The cost is a full scan per province per run, plus more blast radius in the write path.

## Related pre-existing quirks found along the way (not fixed)

- On a full publish (first run or month roll), a row whose metric is all NaN is written as `[]`. The changed-row
  path omits such rows instead. The API reports `[]` as `available: true` with no data, and a missing field as
  `available: false`.
- `tests/test_get_delta_dataframe.py` fails on `d6e2ec8`: it constructs `SoldMedianMetricsProcessor(None)` without
  `job_id`.
- If fields are ever cleared, the doc keeps its old `sold_metrics_last_updated` stamp.

## The 81 docs (PROD, 2026-12-13)

<details><summary>Expand</summary>

| doc id | month | sales in series | parent ALL sales, last 12 mo |
|---|---|---|---|
| `g10_dpxrgxty_DETACHED` | 2026-05 | 2 | 468 |
| `g10_f25dy13s_TOWNHOUSE` | 2026-04 | 1 | 311 |
| `g10_dpz83vjg_TOWNHOUSE` | 2026-07 | 1 | 123 |
| `g30_f8517qg3_CONDO` | 2026-09 | 1 | 114 |
| `g10_dpxnxs74_SEMI-DETACHED` | 2026-05 | 1 | 113 |
| `g30_dpwzr856_SEMI-DETACHED` | 2026-05 | 1 | 111 |
| `g30_dpwzr856_TOWNHOUSE` | 2026-05 | 2 | 111 |
| `g10_dpz9h2fm_DETACHED` | 2026-05 | 1 | 109 |
| `g30_f841mbem_CONDO` | 2026-09 | 1 | 96 |
| `g30_dpxs1c0m_SEMI-DETACHED` | 2026-05 | 1 | 91 |
| `g10_dpz9nfhy_TOWNHOUSE` | 2026-08 | 1 | 81 |
| `g30_f85eh1pq_CONDO` | 2026-09 | 1 | 81 |
| `g10_dpxjzk3h_CONDO` | 2026-05 | 1 | 80 |
| `g10_dpxjzk3h_TOWNHOUSE` | 2026-05 | 1 | 80 |
| `g10_dpxjzuz7_CONDO` | 2026-05 | 1 | 73 |
| `g10_dpxs320v_SEMI-DETACHED` | 2026-05 | 1 | 70 |
| `g30_dpwwn0s2_CONDO` | 2026-05 | 1 | 66 |
| `g10_f25du4b9_DETACHED` | 2026-04 | 1 | 62 |
| `g10_f25du4b9_SEMI-DETACHED` | 2026-04 | 1 | 62 |
| `g10_dpxjzwyg_TOWNHOUSE` | 2026-05 | 1 | 61 |
| `g10_dpxr72eq_TOWNHOUSE` | 2026-05 | 1 | 61 |
| `g10_dpxjyv5r_TOWNHOUSE` | 2026-05 | 1 | 55 |
| `g10_c3x2ceqx_CONDO` | 2026-05 | 1 | 52 |
| `g10_c3nfwz97_TOWNHOUSE` | 2026-05 | 2 | 46 |
| `g10_cbfum176_CONDO` | 2026-05 | 1 | 46 |
| `g10_c3x0jsh5_TOWNHOUSE` | 2026-05 | 1 | 43 |
| `g10_cbfuj3jr_CONDO` | 2026-05 | 1 | 43 |
| `g10_dpxjzyw7_TOWNHOUSE` | 2026-05 | 2 | 42 |
| `g10_dpxr484t_TOWNHOUSE` | 2026-05 | 1 | 40 |
| `g10_dpxq00p8_TOWNHOUSE` | 2026-05 | 1 | 39 |
| `g10_dpxtu9w6_SEMI-DETACHED` | 2026-07 | 1 | 39 |
| `g30_c3b85jqh_SEMI-DETACHED` | 2026-04 | 1 | 38 |
| `g10_dpwz2355_CONDO` | 2026-05 | 1 | 37 |
| `g10_dpxjv8gr_DETACHED` | 2026-05 | 1 | 35 |
| `g10_dpxnp20f_CONDO` | 2026-05 | 1 | 34 |
| `g10_dxfvcrgr_SEMI-DETACHED` | 2026-09 | 1 | 33 |
| `g10_c3x2g3dr_CONDO` | 2026-05 | 1 | 29 |
| `g30_cc4fsb1g_CONDO` | 2026-05 | 1 | 29 |
| `g30_f0jxjd59_TOWNHOUSE` | 2026-05 | 1 | 29 |
| `g10_c3nf5yw4_SEMI-DETACHED` | 2026-05 | 1 | 27 |
| `g10_dpwz28uu_TOWNHOUSE` | 2026-05 | 2 | 27 |
| `g10_dpxjzhf6_CONDO` | 2026-07 | 1 | 27 |
| `g10_c3ncmszg_CONDO` | 2026-05 | 1 | 26 |
| `g10_dpxnh6mc_TOWNHOUSE` | 2026-05 | 1 | 26 |
| `g10_c3x2h6xy_CONDO` | 2026-05 | 1 | 25 |
| `g30_c0xxwwpt_TOWNHOUSE` | 2026-04 | 1 | 25 |
| `g10_c3rpygkc_CONDO` | 2026-05 | 1 | 23 |
| `g30_cc424sys_CONDO` | 2026-05 | 1 | 22 |
| `g10_dpwz2ghf_TOWNHOUSE` | 2026-05 | 2 | 21 |
| `g10_c2b8d095_CONDO` | 2026-04 | 1 | 20 |
| `g10_cbfgdrnz_CONDO` | 2026-05 | 1 | 20 |
| `g10_dpwxrq8m_DETACHED` | 2026-05 | 1 | 20 |
| `g10_dpxjuqzq_TOWNHOUSE` | 2026-05 | 1 | 20 |
| `g30_cc68xpe9_CONDO` | 2026-05 | 1 | 19 |
| `g10_dpxpjx8m_TOWNHOUSE` | 2026-05 | 1 | 18 |
| `g10_c2b2y4ns_TOWNHOUSE` | 2026-04 | 1 | 17 |
| `g10_c3g9cybf_SEMI-DETACHED` | 2026-05 | 1 | 17 |
| `g10_dpxnp7qw_TOWNHOUSE` | 2026-05 | 1 | 17 |
| `g30_cbcfs9bw_CONDO` | 2026-05 | 2 | 17 |
| `g30_cc441c70_CONDO` | 2026-05 | 2 | 17 |
| `g10_c2b8d621_CONDO` | 2026-04 | 1 | 16 |
| `g30_cbb97ch6_SEMI-DETACHED` | 2026-05 | 1 | 15 |
| `g10_f84cnz8k_CONDO` | 2026-09 | 1 | 13 |
| `g10_c3rrgpuh_CONDO` | 2026-05 | 1 | 7 |
| `g10_c3g3zs4y_SEMI-DETACHED` | 2026-05 | 1 | 4 |
| `g10_dpxrdb7n_CONDO` | 2026-07 | 1 | 2 |
| `g10_c3ngwj9p_ALL` | 2026-05 | 1 | 1 |
| `g10_c3ngwj9p_TOWNHOUSE` | 2026-05 | 1 | 1 |
| `g10_cbfgutvz_ALL` | 2026-05 | 1 | 1 |
| `g10_cbfgutvz_DETACHED` | 2026-05 | 1 | 1 |
| `g10_cbfgvdpw_DETACHED` | 2026-05 | 1 | 1 |
| `g10_dpwz33cx_ALL` | 2026-08 | 1 | 1 |
| `g10_dpwz33cx_DETACHED` | 2026-08 | 1 | 1 |
| `g20_f853kdcv_ALL` | 2026-09 | 1 | 1 |
| `g20_f853kdcv_CONDO` | 2026-09 | 1 | 1 |
| `g30_c28hwemz_ALL` | 2026-04 | 1 | 1 |
| `g30_c28hwemz_DETACHED` | 2026-04 | 1 | 1 |
| `g30_c31ndeyt_ALL` | 2026-04 | 1 | 1 |
| `g30_c31ndeyt_DETACHED` | 2026-04 | 1 | 1 |
| `g30_c8zyq1zj_ALL` | 2026-08 | 1 | 1 |
| `g30_c8zyq1zj_DETACHED` | 2026-08 | 1 | 1 |
</details>
