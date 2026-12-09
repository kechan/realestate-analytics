# Handover: flag a completed IMS import for the sold-metrics ETL

**Audience:** owners of the IMS CSV import workflow (the process that loads a new IMS drop into
`rlp_ims_sold_listing_current`).
**Ask:** add **one step at the very end of each successful import**: set a boolean flag on the market-trends index.

## Why

Market-trends docs (`rlp_mkt_trends_current`) now carry `sold_metrics_last_updated` (date only, e.g. `2026-12-03`):
the date the sold metrics last took up a new IMS import. `last_updated` can't answer this because every ETL write
changes it. The sold-metrics ETL can't tell on its own that a new drop arrived, so the import workflow tells it,
through a flag in the index mapping's `_meta`.

## What happens after you set the flag

1. You set `_meta.new_ims_just_imported = true` on `rlp_mkt_trends_current` once the import has fully succeeded.
2. That night's sold-metrics ETL recomputes the metrics from your data and, for each province, stamps
   `sold_metrics_last_updated = <that run's date>` on the province's docs.
3. Right after the province loop, the ETL resets the flag to `false`.

You only ever set it to `true`. Never set it to `false`, and never write `sold_metrics_last_updated` yourself.

## How

`_meta` is index-level metadata stored in the mapping. It isn't a document field, and writing it doesn't change any
field mappings. `PUT _mapping` **replaces `_meta` as a whole**, so read it first, change only this key, and write
the whole object back.

**Python, if your workflow uses this repo's `Datastore` (recommended):**

```python
from realestate_analytics.data.es import Datastore

ds = Datastore(host=..., port=..., api_key=...)            # same PROD connection you import with
ds.set_mkt_trends_meta_key(Datastore.NEW_IMS_JUST_IMPORTED_KEY, True)   # read-merge-write
assert ds.is_new_ims_just_imported()
```

**curl:**

```bash
# 1. Read the current _meta (it may be absent)
curl -s -H "Authorization: ApiKey $RLP_LISTING_ES_API_KEY" \
  "https://esp.royallepage.ca:443/rlp_mkt_trends_current/_mapping?filter_path=*.mappings._meta&pretty"

# 2. Write it back with the flag set to true. Include every other key returned in step 1 unchanged.
curl -s -X PUT -H "Authorization: ApiKey $RLP_LISTING_ES_API_KEY" -H "Content-Type: application/json" \
  "https://esp.royallepage.ca:443/rlp_mkt_trends_current/_mapping" \
  -d '{"_meta": {"new_ims_just_imported": true}}'
```

Use a JSON boolean `true`, not the string `"true"`. The ETL only acts on a real boolean.

## Rules

- **Only after the whole drop succeeded:** once per drop, as the last step. If the import fails or is partial,
  don't set it.
- **Don't import while the nightly ETL is running.** If the flag is set mid-run, the ETL may stamp and reset it
  before its metrics include your data. Finish before the nightly window starts, or right after it ends.
- **The date means "an IMS import was taken up",** not "a new sold month appeared". A corrections-only import
  still advances it.
- **Permissions:** your API key needs `view_index_metadata` (to read `_meta`) and `manage` (to write it) on
  `rlp_mkt_trends_current` / `rlp_mkt_trends_*`. Plain `read`/`write` privileges aren't enough. Check with:
  ```bash
  curl -s -X POST -H "Authorization: ApiKey $YOUR_KEY" -H "Content-Type: application/json" \
    "https://esp.royallepage.ca:443/_security/user/_has_privileges" \
    -d '{"index":[{"names":["rlp_mkt_trends_current"],"privileges":["view_index_metadata","manage"]}]}'
  ```

## Checking it worked

- Right after your step: `_meta` shows `"new_ims_just_imported": true`.
- The morning after the ETL: `_meta` is back to `false`, and docs show `sold_metrics_last_updated` = the ETL run
  date, e.g. GTA:
  `GET rlp_mkt_trends_current/_doc/g40_dpz3tpuh_ALL?_source_includes=sold_metrics_last_updated`

Analytics-side runbook: `docs/ES_ADMIN.md`, section "`sold_metrics_last_updated` + `_meta.new_ims_just_imported`".
