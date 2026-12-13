- **[FUTURE REFACTOR — do not change production ETL in this frontend/API task] Extract the IMS provincial property-type exception into a pure reusable helper.** The AB duplex rule is currently embedded in both `Datastore.bulk_import_ims_sold_listings()` and `Datastore.bulk_update_ims_sold_listings()` in `realestate_analytics/data/es.py`. The read-only CSV preview cannot call these ES-writing routines. With explicit user approval it temporarily mirrors only this exception in `realestate_analytics/api/ims_provincial_rules.py:apply_provincial_exception()`. All base inference and manual overrides reuse `IMSPropertyTypeMapper` directly. A future, separately scoped production refactor should let all three callers import one pure helper. Until then, when either production provincial block changes, review/update the API mirror and run `test_api_ims_csv.py`; its drift test compares both live production blocks. See the debugging guidance in `AGENTS.md` and the code comment next to the adapter exception.

- **[HIGH PRIORITY] `searchCategoryType` is unreliable for many boards, silently excluding a large fraction of active listings from `LastMthMetricsProcessor`/`AbsorptionRateProcessor`/`CurrentMthMetricsProcessor` for the affected geog_ids — not miscategorized, dropped entirely.** Full investigation, numbers, and reproduction queries: **[docs/PROPERTY_TYPE_MAPPING_GAPS.md](docs/PROPERTY_TYPE_MAPPING_GAPS.md)**.

  **Confirmed 2026-10-17** (live PROD `rlp_listing_current` queries, triggered by a Victoria, BC sanity check that turned out to generalize much further): `Datastore.property_type_query_mappings` (`realestate_analytics/data/es.py`) only extracts listings whose `searchCategoryType` is 101/102/103/104; everything else — including the large `999` "unclassified" bucket, which contains a genuine mix of real detached/condo/etc. listings, not a legitimate separate category — never reaches `derive_property_type()` at all, so it can't even land in `OTHER`.

  **Scale:** province-wide this is worst in **NB** (56.1% of all active SALE listings fall in `999`, only 16.1% mapped) — not a regional pocket, the whole province. BC is better province-wide (68.1% mapped) but that average hides a sharp split: mainland/interior BC (Vancouver, Surrey, Kelowna, etc.) is fine (80-92% mapped), while **every Vancouver Island city checked has zero DETACHED/TOWNHOUSE/SEMI-DETACHED listings extracted at all** (Victoria 55.1% mapped, Nanaimo 14.4%, Port Alberni 1.0%, Salt Spring 0.0%). PE and NS are also degraded province-wide (40.8% and 50.5% mapped). ON/AB are the reliable ones (78.1%/75.4%).

  **Impact:** for affected geog_ids, `mkt_trends`' `ALL` aggregate isn't actually "all" — e.g. every Vancouver Island geog_id's `ALL` metrics are close to CONDO-only, since CONDO (101) is the one code that survives. No alert or halt-gate catches this; it only surfaces via manual spot-checks like the one that found it.

  **Not yet done:** root-cause which board(s) feed Vancouver Island/NB and whether `searchCategoryType` is fixable upstream (outside this repo) vs. needing a workaround here; city-level breakdown for NB/PE/NS (only BC done so far); no remediation designed yet (candidate directions are listed in the doc).

- **[HIGH PRIORITY] Rewrite `LastMthMetricsProcessor.soft_delete_by_checking_es()` — its deletion-detection strategy can silently soft-delete the entire listing cache on a single bad ES response, with no way to recover the loss.** (`realestate_analytics/etl/last_mth_metrics.py`, ~line 526-576, called once a month from `remove_deleted_listings()`.) The method batches every not-yet-deleted `_id` in `self.listing_df`, queries ES via `scan()` for whichever of those IDs currently show `listingStatus == "ACTIVE"`, and treats **any ID not found in that active set** as deleted (`set(batch_ids) - active_ids`). There is no sanity check on how many hits actually came back, and no exception handling around the `scan()` call itself.

  **The danger (analysis from 2026-08-26 session):** this logic cannot distinguish "ES confirmed these specific IDs are inactive" from "the query executed but returned few/zero hits for an unrelated reason" — wrong/empty index, a botched reindex, a repointed alias, a cluster auth/config issue that returns an empty result set instead of an error, or a compromised server. If that happens, `active_ids` comes back empty (or much smaller than expected) and **every ID in the batch — i.e. the entire accumulated cache, not just this month's delta — gets flagged `is_deleted=True`** in one pass. `_save_to_cache()` persists that immediately afterward, with no approval gate, no backup, no alert.

  **Why this is worse than an ordinary bug:** `self.listing_df` is built almost entirely from incremental delta queries (`_delta_extract_from_datastore`) — there is no periodic full historical re-pull. A mass false-positive soft-delete is therefore effectively **irreversible**: the next day's delta only adds newly-added/updated listings, not the wiped backlog, so `compute_last_month_metrics()`'s coverage would silently degrade for many months afterward (median/min/max/new-listings counts collapsing toward near-empty for most geog_id/propertyType combos), with recovery only possible via a full `cleanup()` + from-scratch reload.

  **Contrast with the BQ deletion check** (the other half of `remove_deleted_listings()`): BQ's `get_deleted_listings()` isn't 100% coverage, but whatever it *does* flag as deleted is trustworthy/high-precision — the risk described here is specific to the ES verification pass, which exists precisely to catch what BQ misses, and currently has no equivalent safeguard.

  **Suggested direction for the rewrite:** don't treat "not found among confirmed-active hits" as sufficient evidence of deletion on its own — e.g. require a minimum confirmed-active count/fraction relative to batch size before trusting the negative-space diff, treat a suspiciously low or zero active-hit-count as an error condition (abort that batch + alert, don't soft-delete) rather than silently proceeding, and wrap the `scan()` call in real exception handling so an infra failure surfaces as a loud error instead of a silent mass deletion.

- **[HIGH PRIORITY] `geo_collection.dill` must be updated whenever we add support for a new geog_id level/tier, or `ProvinceGeogIdValidator` will silently drop 100% of that level's data as "cross-province contamination."** `ProvinceGeogIdValidator` (`realestate_analytics/utils/validators.py`) builds its `valid_geog_ids` allow-list from `geo_collection.dill` (loaded/generated via `Datastore._ensure_geo_collection()` in `es.py`, cache-first — it does not re-derive itself automatically). The file is an accurate snapshot of the geo taxonomy as of whenever it was last generated; it isn't wrong or broken, it just needs to be regenerated as a deliberate step any time we start supporting a geog_id level it doesn't yet cover. A geog_id from a level the file has never been updated to include gets treated identically to a genuine wrong-province geog_id and filtered out.

  **Confirmed 2026-08-25** (while testing the `AbsorptionRateProcessor` live-listing-count fetch against local ES + the current local `geo_collection.dill`): filtering 96,352 live ON active listings dropped 119,075 of 366,967 exploded `(listing, geog_id)` rows (32.45%) as "contamination." Verified these are not real contamination — every dropped row's `provState` was `ON`, and every sampled city/neighbourhood was a genuine Ontario place. Cause: the `g37`-level geog_id tier isn't covered by that `geo_collection.dill` at all (0 of ~9,859 geos), so every listing referencing a `g37` geog_id has that specific `(listing, g37-geog_id)` tuple dropped — plus a smaller number of `g10`/`g20`/`g40` geog_ids not yet covered either.

  **Impact:** any geog_id level we start tracking without first updating `geo_collection.dill` to include it will have its `current_count`/metrics silently come out as ~zero everywhere `ProvinceGeogIdValidator` is used (`LastMthMetricsProcessor`, `SoldMedianMetricsProcessor`, and `AbsorptionRateProcessor`'s month-end snapshot), with no error — just quietly wrong numbers for that level, for every province.

  **Action needed:** (1) whenever a new geog_id level/tier is added to what we support or track, regenerate/update `geo_collection.dill` to include it as part of that work, not as an afterthought; (2) audit whether `g37` (and any other currently-uncovered levels) are actually meant to be tracked in `rlp_mkt_trends_current` today — if not tracked, the drops are currently harmless as-is.

- **[LOW PRIORITY — known & accepted, fix case by case] Stale sold metrics stay in `rlp_mkt_trends_current` when a (geog_id, propertyType) series disappears from `SoldMedianMetricsProcessor`'s computation.** The delta (`_get_delta_dataframe`) only publishes rows still present, so a series that loses all its sales (an IMS CSV correction reclassifies or deletes its only listing, or its only month rolls out of the 5-year window) keeps its old arrays forever. **PROD 2026-12-13:** 81 docs (0.28%; ON 35, MB 14, AB 13, BC 9, NS 7, QC 3). Each is a single-month series with only 1–2 sales, so they were judged too thin to matter and a general fix too risky for now. A tested fix (with a fail-loud guard against mass clearing) is kept unapplied as a patch; it would not clean up the existing 81, which would need a one-off reconciliation. Full root cause, numbers, doc list, manual per-doc fix and options: **[docs/STALE_VANISHED_SOLD_SERIES.md](docs/STALE_VANISHED_SOLD_SERIES.md)**.

- **Enhance `IMSPropertyTypeMapper` to use auxiliary attributes (sqft, price) as secondary signals** for ambiguous tuples where the 3-tuple alone is insufficient. Currently the mapper decides solely on `(Type, SubType, Style)` + Province, which causes systematic misclassification for a known pattern:

  **Example — `Residential / N/R / 3-storey` in Ontario:**
  - Classified as `DETACHED` by current mapper (SubType is `N/R`, no signal to distinguish)
  - In practice, 90% of these are **freehold townhouses** (~1,500 sqft, $700K–$1.1M) — confirmed in Cornell, Markham where 215/647 DETACHED listings (33%) are this combo
  - The remaining 10% are genuine large detached homes (sqft > 2,500, $2.7M–$7.7M) in Toronto/Oakville/Halton Hills
  - A sqft threshold (e.g. ≤ 2,000 → TOWNHOUSE, > 2,000 → DETACHED) would correctly split these two populations

  **Proposed approach:**
  - Extend mapper to accept optional `sqft` and/or `price` as secondary signals for flagged ambiguous tuples
  - Define a small set of "ambiguous combos" that trigger the secondary-signal path
  - This is a significant architectural change to the mapper (currently stateless per-tuple) — requires careful design to avoid adding noise to well-classified tuples

  **Impact:** Fixes DETACHED median price inflation in new Cornell-style communities across GTA (Cornell, Stouffville, Milton, Brampton, etc.) where freehold 3-storey townhomes are common.

- **Refactor `es.py`**: file is too long, making it hard to reason about the full pipeline. Natural split points:
  - Extract IMS bulk import/update methods (`bulk_import_ims_sold_listings`, `bulk_update_ims_sold_listings`) into a dedicated `ims_ingest.py` module — these are the largest and most complex methods
  - Extract index/schema management (index creation, alias management, schema definitions) into a separate module
  - Query/search operations are another natural grouping
- **Add regex pattern to `suggest_mapping()`** in `ims.py` to catch multi-unit Type values in `N Units`, `N-plex`, `Nplex` formats (e.g. `6 Units`, `6-plex`, `Sixplex`) and map them to `COMMERCIAL` — currently only range formats like `5-8 units` are handled, causing some multi-unit types to fall through to wrong classifications
- **Cleanup IMS canonical schema drift**: `computed_guid` appears in IMS canonical column lists (`ims_transformers.py`, `get_ims_sold_listings()` empty-result schema) even though IMS import/read paths only populate and use `guid`. This is not a current runtime bug, but it is legacy non-IMS baggage and should eventually be either removed from the IMS canonical schema or initialized explicitly to `None` for consistency.

- Add override entries for low-prevalence IMS mapper mismatches (quadrex, residential mixed use, residential ranch + townhome, duplex storey conflict) in `ims_property_type_lookup_df` if we choose to use the tree model instead of `suggest_mapping()`.
- Decide whether to align ML mapper to cache overrides or updated `suggest_mapping` duplex rules before switching to ML-based mapping.
- ML mapping experiment (not for prod yet): use `IMSPropertyTypeEnsembleModel.evaluate_dataframe(..., min_conf=...)` on new IMS dataframes. For tuples not in the cache, stamp model predictions into ES; log `(Type, SubType, Style, pred, p_pred)` for review and prioritize by lowest `p_pred`. Any `pred == "UNCLEAR"` should be logged as unclear for manual review. Corrections should go to `ims_property_type_lookup_df`; retrain the model on cache + overrides if that table grows too large.
- Starter snippet (offline, ensemble only):
  ```python
  from realestate_analytics.utils.ims_ml import IMSPropertyTypeEnsembleModel, extract_features
  import numpy as np

  model = IMSPropertyTypeEnsembleModel()
  model.fit(mapping_df, label_col="Inferred")

  Xv = model.lr.vec.transform([
    extract_features(row["Type"], row["SubType"], row["Style"])
    for _, row in new_tuples_df.iterrows()
  ])
  lr_probs = model.lr.model.predict_proba(Xv)
  tree_probs = model.tree.model.predict_proba(Xv.toarray())
  classes = model.lr.model.classes_
  avg_probs = (lr_probs + tree_probs) / 2.0
  pred = classes[avg_probs.argmax(axis=1)]
  p_pred = avg_probs.max(axis=1)

  review_df = new_tuples_df.assign(pred=pred, p_pred=p_pred).sort_values("p_pred")
  ```

- **Investigate stale `last_mth_median_asking_price`/`mth_end_snapshot_listing_count` for specific geog_id/propertyType combos in `rlp_mkt_trends_current`.** Most docs update monthly as expected (July 2026 was current everywhere else checked), but some CONDO-specific docs are lagging by multiple months, with count and price sometimes stale by *different* amounts within the same doc — suggesting `LastMthMetricsProcessor` (price) and `AbsorptionRateProcessor` (count) are independently failing/skipping for these specific geog_id/propertyType combos, not just running late together.

  **Confirmed examples (found 2026-08-21, via `realestate-content-transformer`'s v1 city-page rewrite spot-checks):**
  - `g30_f80t7mzs_CONDO` (Fredericton, NB): count **and** price both last updated `2026-04` (3 months stale vs. the `2026-07` current month everywhere else for this geog_id — `ALL`/`DETACHED` are both current).
  - `g30_f84q8h7q_CONDO` (Beaubassin East, NB): count last updated `2026-04`, but price last updated `2026-01` — **6 months stale**, and notably staler than its own count field within the same doc.

  **Impact:** Downstream consumers that only validate *sample size* (e.g. `realestate-content-transformer`'s `get_market_trend_metrics()`, which suppresses a median if its listing count is `< 5`) have no way to detect this — a stale price with a healthy listing count passes that check silently. Concretely, Fredericton's city page currently publishes a condo median of $529,900 sourced from April data, presented as if current. This was flagged as an accepted risk when `realestate-content-transformer`'s v1 was scoped (stale-data detection was explicitly out of scope), but a 6-month gap is worse than what was originally envisioned ("last month's value" staleness), so it's worth understanding the actual failure mode rather than continuing to just accept it.

  **Suggested next step:** Check whether these specific geog_id/propertyType combos have low/zero listing volume for CONDO in a given month (which could cause the processor to skip writing an update rather than write a null/zero), vs. a genuine processing failure/exception being swallowed. If it's the former, that's arguably expected behavior and the real fix belongs in the *consumer* (flag staleness, not just sample size); if it's the latter, that's a real bug in `LastMthMetricsProcessor`/`AbsorptionRateProcessor` worth fixing directly.

  **Resolved 2026-08-26 for the two confirmed examples above:** checked NB's archived `last_mth_metrics_results` snapshots month-by-month (Jan-Aug 2026). Both geog_ids show a single lingering CONDO listing carrying a sticky `median_price` with `new_listings_count: 0` for several months, then disappearing entirely (no row at all) once that listing is no longer in the cache — exactly the genuine-zero-volume pattern, not a processing failure. So for these two, it's expected behavior and the fix does belong in the consumer, per the framing above. Not necessarily proof every stale doc in this category is equally benign, but the specific mechanism is confirmed for these two.
