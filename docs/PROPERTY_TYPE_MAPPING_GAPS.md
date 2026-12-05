# Property-Type Mapping Gaps

Sold IMS can assign a listing to the wrong type during ingestion. The active-listing
query can omit a listing before classification. Absorption rate divides IMS sold
counts by active inventory, and months of inventory uses the inverse. Holding sales
fixed, missing inventory raises absorption and lowers months of inventory. Implementation
follow-ups are tracked in [TODO.md](../TODO.md).

## IMS sold listings

The production mapper looks up `(Type, SubType, Style)` in a cache and infers only
unseen tuples. Manual lookup overrides supersede the base mapping, then the Alberta
duplex rule runs. The historical sold ETL uses the `propertyType` stored in
`rlp_ims_sold_listing_current`. [IMS architecture](ARCHITECTURE.md#imspropertytypemapper)

### Rare or ambiguous tuples

Rare new combinations can lack enough information for a reliable assignment. A tuple
can also receive a consistent but inaccurate label. Review frequency and mapping source
in the IMS Mapping page, then inspect individual listings where the text fields are
ambiguous. The multi-unit rules currently map `6 Units` to `COMMERCIAL` and `6-plex`,
`6plex`, and `Sixplex` to `OTHER` in `suggest_mapping()`. Changing inference for an
existing tuple requires reviewing its cached mapping and any override. Changes to stored
labels also require refreshing the affected historical metrics.
[Mapper rules](../realestate_analytics/utils/ims.py) · [Historical refresh notes](ARCHITECTURE.md#ims-bulk-update-operations)

### Errors concentrated in a locality

`Residential / N/R / 3-storey` can describe both freehold townhouses and genuine detached
homes. The earlier Cornell review recorded 215 of 647 detached-labeled sales with this
tuple. The separate IMS Property-Type Research app's local Markham snapshot, extracted
2026-07-25, contains 10,221 sales across 2023–2026. In that snapshot the tuple accounts
for **262 of 722 detached-labeled sales (36%) in Cornell** and **804 of 5,829 (14%) in the
rest of Markham**. These shares measure potential exposure. Listing-level review is
needed to establish the actual error rate and effect on local medians.

Square footage and price are candidate signals. Of the 262 Cornell records, 69 had
zero square footage recorded and 97 had exactly 2,000 sq. ft. Validate any proposed
rule against reviewed examples in Cornell and elsewhere before applying it broadly.
The local snapshot includes `Community`, `SquareFoot`, `SoldPrice`, and listing IDs.
Its manifest is under `~/Developer/ims-property-type-research/var/snapshots/c65ed2a0-a495-4100-bbae-87c64d4a5e4c/`.

### Saved report and programmatic access

The [IMS Mapping page](http://127.0.0.1:5173/ims-property-type-mapping) groups computed
or stored labels by tuple, with a province breakdown available in newer preview exports.
The saved export `ims-mapping-report-2026-11-07.csv` captures the 2026-11-06
evening run in Toronto. It covers 13 input CSVs,
2,184,723 input rows and 1,837,847 retained records across 6,658 tuples. It reports
zero conflicting and zero new tuples. The exact `Residential / N/R / 3-storey` tuple
has 14,969 records, all Ontario and all labeled `DETACHED` in that preview. The report
contains province-level counts, so use the listing-level snapshot or source CSVs to
study Cornell. A single assigned label per tuple measures consistency. Ground truth
requires independent listing evidence.

**Import report** parses the exported CSV into browser memory. FastAPI has no route
to retrieve that imported snapshot. Read the saved report CSV directly for the exact
grouped results, including the original report metadata and serialized rows. For a
province-aware export, use either `Combined` or `By Province` when totaling counts.
`POST /api/v1/ims-mappings/preview` computes a fresh report from raw IMS CSVs.
`GET /api/v1/ims-mappings` computes a separate report from production Elasticsearch.
[Report workflow](../realestate_analytics/front-end/README.md#ims-property-type-mapping) · [API routes](../realestate_analytics/api/main.py)

## Active listings and board/feed mapping

### ETL filter

`Datastore.property_type_query_mappings` (`realestate_analytics/data/es.py`) is the allow-list that
`get_listings()` and `get_current_active_listings()` use to decide which active listings even enter the
ETL pipeline for `LastMthMetricsProcessor`, `AbsorptionRateProcessor`, and `CurrentMthMetricsProcessor`:

```python
self.property_type_query_mappings = [
  # CONDO
  {"bool": {"must": [
      {"terms": {"listingType.keyword": ["CONDO", "REC"]}},
      {"term": {"searchCategoryType": 101}}
  ]}},
  {"term": {"searchCategoryType": 104}},  # SEMI-DETACHED
  {"term": {"searchCategoryType": 102}},  # TOWNHOUSE
  {"term": {"searchCategoryType": 103}},  # DETACHED
]
```

This is a `should`-clause inside a `must` filter — any listing whose `searchCategoryType` isn't 101/102/103/104
is **excluded from extraction entirely**, before `derive_property_type()` (`ims_transformers.py`) ever runs.
`derive_property_type()`'s `else: return 'OTHER'` branch is therefore effectively dead code for all
current-listing-derived metrics — nothing downstream of this filter can ever land in `OTHER`. (`OTHER` *is*
reachable for sold/historic metrics, which go through the separate IMS text-based `IMSPropertyTypeMapper`
pipeline — a different code path from the one described here.)

This was written assuming `searchCategoryType` is a reliably-populated field across all boards. It isn't.

### October 2026 production audit

On 2026-10-17, the audit counted `transactionType: SALE` in `rlp_listing_current`,
bucketed by `searchCategoryType`. The table measures raw code shares. The inventory
query also requires `listingStatus: ACTIVE` and applies the extra condition for code `101`.

#### Per-province rollup

| Province | Total SALE listings | Mapped % (101/102/103/104) | `999` % | `SEMI` (104) count |
|---|---|---|---|---|
| ON | 70,622 | 78.1% | 0.9% | 515 |
| AB | 29,080 | 75.4% | 0.0% | 1,116 |
| BC | 49,864 | 68.1% | 9.0% | 78 |
| QC | 8,878 | 61.3% | 2.4% | 264 |
| SK | 6,681 | 61.9% | 0.0% | 90 |
| MB | 1,243 | 60.3% | 0.8% | 0 |
| NL | 3,239 | 55.7% | 7.7% | 54 |
| NS | 9,960 | 50.5% | 6.1% | 224 |
| PE | 2,943 | 40.8% | 6.0% | 76 |
| **NB** | 7,073 | **16.1%** | **56.1%** | 3 |

ON and AB had the highest shares of codes 101–104 among the provinces checked.
**NB had the lowest share**, with 56.1% of province-wide SALE records in `999`.
The province aggregate leaves the distribution across individual NB boards open.

Separately (not yet investigated further): `SEMI-DETACHED` (104) is near-zero in BC/SK/MB/NL/PE relative to
ON/AB. Likely those boards/regions simply don't use that code for anything — a distinct, probably
lower-priority quirk from the `999` problem below.

Also noted in passing: a handful of junk `provState` values exist (`colombie-britannique`,
`nouvelle-ecosse`, `nouveau-brunswick`, `Ab`, `autreother` — French/typo variants of real codes), 1–129 docs
each. Minor, separate data-quality issue, not pursued further.

#### BC city-level breakdown

Unlike NB, BC's province-wide 68.1%/9.0% numbers mask a sharp geographic split. Per-city breakdown
(`provState: BC`, `transactionType: SALE`, bucketed by `city.keyword`):

**Mainland/interior BC — normal:** Vancouver (82.9% mapped), Surrey (86.4%), Richmond (85.5%), Burnaby
(87.2%), Kelowna (80.4%), Langley (84.9%), Coquitlam (92.0%), Abbotsford (83.9%), Kamloops (73.9%), Vernon
(61.3%), Prince George (50.0%), Cranbrook (62.2%) — DETACHED/TOWNHOUSE well represented in all of these.

**Vancouver Island:** the cities checked show few or zero detached or townhouse codes,
zero semi-detached codes, and sizable `999` buckets.

| City | Total | Mapped % | `999` | DET | TH | SEMI | CONDO |
|---|---|---|---|---|---|---|---|
| Victoria | 758 | 55.1% | 188 | 0 | 0 | 0 | 418 |
| Nanaimo | 877 | 14.4% | 469 | 2 | 0 | 0 | 124 |
| Langford | 615 | 36.1% | 286 | 0 | 0 | 0 | 222 |
| Saanich | 586 | 22.2% | 391 | 0 | 0 | 0 | 130 |
| Campbell River | 315 | 11.4% | 173 | 1 | 0 | 0 | 35 |
| Duncan | 312 | 7.1% | 207 | 0 | 0 | 0 | 22 |
| Port Alberni | 291 | **1.0%** | 175 | 0 | 0 | 0 | 3 |
| Sooke | 279 | 4.7% | 155 | 0 | 0 | 0 | 13 |
| Parksville | 206 | 16.0% | 129 | 0 | 0 | 0 | 33 |
| Qualicum Beach | 172 | 4.7% | 117 | 0 | 0 | 0 | 8 |
| Ladysmith | 160 | 3.1% | 100 | 0 | 0 | 0 | 5 |
| Colwood | 144 | 17.4% | 88 | 0 | 0 | 0 | 25 |
| Salt Spring | 144 | **0.0%** | 104 | 0 | 0 | 0 | 0 |
| Esquimalt | 143 | 46.9% | 49 | 0 | 0 | 0 | 67 |
| Central Saanich | 142 | 23.9% | 68 | 0 | 0 | 0 | 34 |
| Courtenay | 298 | 23.8% | 152 | 4 | 1 | 0 | 66 |

The October audit grouped by city. Board and feed attribution for that snapshot and
the upstream stage that assigns `searchCategoryType` remain open.

**Effect on `mkt_trends`:** for every Vancouver Island geog_id, the `ALL` property-type aggregate is not
really "all" — it's close to CONDO-only, because CONDO (101) is the one code that survives. The
DETACHED/SEMI/TOWNHOUSE breakdown is effectively dead, and `ALL`'s median asking price / absorption rate /
months-of-inventory are silently skewed toward condo pricing/turnover rather than reflecting the whole
market.

#### What `999` contains

Unlike `401`–`405` (COMMERCIAL_BUSINESS/INDUSTRIAL/OFFICE/RETAIL/OTHER-commercial), `501`/`502`
(VACANT_LAND), `201`/`204` (DUPLEX/FOURPLEX investment) — all of which map cleanly to real, legitimately
out-of-residential-scope categories, confirmed consistent in both Victoria and Toronto samples — `999` is
not a coherent category. Sampled Victoria `999` listings (`listingType: RES` mostly, `propertyType: null`
in nearly all cases):

- `#14-1810B Store St` — 1bd/3ba? unit-numbered address → likely condo
- `717 Robleda Cres` — 5bd/5ba, $4.88M → likely detached estate
- `2639 Prior St` — 2bd/1ba, $799K → likely a house
- `204-588 Pandora Ave` — unit-numbered → likely condo
- one `COMMERCIAL`/`LEASE` listing with `propertyType: OTHER` explicitly set

So `999` is a genuine "board didn't classify this" sentinel catching a real mix of residential property
types, not a legitimate separate bucket that's merely out of scope. This is the part worth fixing — unlike
401-502/201/204, which should stay excluded from residential `mkt_trends` by design.

Toronto's much smaller `999` bucket (45 SALE docs, 0.5%) looks similar in kind (mixed RES/CONDO/commercial)
but trivial in scale — which is likely why this was never noticed via ON/AB data alone.

### May 2024 AVMDataAnalysis archive

The 2024-05-27 raw snapshot under `AVMDataAnalysis/cache/2024_05_27` resolves locally
to `/Volumes/Samsung_T7/jumptools_gdrive/NLImageSearch/avm_listing_info/2024_05_27`.
Reading the 21 `quickquote_prod_snapshot_2024_05_27_*.json` listing files yielded
86,350 records with `transactionType = SALE` and `listingStatus = ACTIVE`, with no
duplicate or missing `jumpId` in that cohort. The files preserve original fields
including `boardType`, `feed`, `searchCategoryType`, `altSearchCategoryType`,
`listingType`, `listingTypeKey`, and `propertyType`.

| Province | Board | Active SALE | `999` count (%) | Feed carrying the `999`s |
|---|---|---:|---:|---:|
| BC | `VANCOUVERISLAND` | 1,897 | 209 (11.0%) | 11 |
| BC | `VICTORIA` | 1,628 | 190 (11.7%) | 11 |
| BC | `KAMLOOPS` | 818 | 132 (16.1%) | 39 |
| NB | `MONCTON` | 995 | 86 (8.6%) | 32 |
| NB | `SAINTJOHN` | 1,680 | 0 (0.0%) | |

The archive shows board and feed concentrations and different mixes within `999`.
Of the 399 Victoria and Vancouver Island `999` records, 372 had the freehold listing
type key and 348 had null `propertyType`. Kamloops had 71 condo and 23 recreational
listing type keys among its 132 `999` records. The Victoria and Vancouver Island
boards still had 1,360 records coded detached and 232 coded townhouse. The October
2026 city audit found those codes had largely disappeared across the Island cities
checked. A matched comparison needs the same status, geographic grouping, and
eligibility criteria on both dates to quantify the change and narrow its timing.

### Impact on market trends

- `ALL`/`DETACHED`/`TOWNHOUSE`/`SEMI-DETACHED` medians, counts, absorption rate, and months-of-inventory for
  any geog_id dominated by an affected board are silently wrong — not missing (which would be visible),
  but computed from a biased subset and presented as if representative.
- In October, 56.1% of NB SALE records were in `999` alone. The BC province average
  masked the much larger coverage gaps in the Island cities checked.
- Nothing in the existing pipeline surfaces this — there's no alert or halt-gate condition for "most of this
  geog's listings got excluded by property-type filtering." It only surfaces via manual inspection like this.

### Open investigation

- Compare newer raw records by province, board, feed, and city using the same
  eligibility criteria as the May baseline. Trace where `searchCategoryType` is
  assigned and whether the affected rules can be fixed at the RLP ingestion layer.
- City-level breakdown for NB/PE/NS (only done for BC so far) — unclear whether NB's problem is uniform
  province-wide or concentrated in specific boards/regions the way BC's is.
- No remediation designed yet. Candidate directions (unevaluated):
  - Route unmapped-but-residential (`999`, `listingType: RES`) listings into `OTHER` instead of dropping
    them, so `ALL` at least includes them even without a DETACHED/TOWNHOUSE/CONDO/SEMI split.
  - Heuristic reclassification of `999 + RES` listings using `address1` (unit-number prefix → CONDO-like),
    `bedsInt`/`bathsInt`/`price`, similar in spirit to the IMS sold-listing mapper's secondary-signal
    approach proposed in TODO.md — unproven for this data, would need validation.
  - Push upstream: fix `searchCategoryType` assignment at the source for the affected boards, if that's
    within RLP's control.

### Reproducing the October production audit

Raw PROD ES queries used (no code changes needed, read-only):

```bash
. ~/.rlp_es_env   # exports RLP_LISTING_ES_API_KEY

# Per-province rollup
curl -s -X POST "https://esp.royallepage.ca:443/rlp_listing_current/_search" \
  -H "Authorization: ApiKey $RLP_LISTING_ES_API_KEY" -H "Content-Type: application/json" \
  -d '{
    "size": 0,
    "query": {"match": {"transactionType": "SALE"}},
    "aggs": {"by_prov": {"terms": {"field": "provState.keyword", "size": 20},
      "aggs": {
        "mapped":  {"filter": {"terms": {"searchCategoryType": [101,102,103,104]}}},
        "sct_999": {"filter": {"term":  {"searchCategoryType": 999}}}
      }}}
  }'

# Per-city breakdown within a province (swap provState value)
curl -s -X POST "https://esp.royallepage.ca:443/rlp_listing_current/_search" \
  -H "Authorization: ApiKey $RLP_LISTING_ES_API_KEY" -H "Content-Type: application/json" \
  -d '{
    "size": 0,
    "query": {"bool": {"must": [{"match": {"provState": "BC"}}, {"match": {"transactionType": "SALE"}}]}},
    "aggs": {"by_city": {"terms": {"field": "city.keyword", "size": 60, "order": {"_count": "desc"}},
      "aggs": {
        "mapped":    {"filter": {"terms": {"searchCategoryType": [101,102,103,104]}}},
        "sct_999":   {"filter": {"term":  {"searchCategoryType": 999}}},
        "detached":  {"filter": {"term":  {"searchCategoryType": 103}}},
        "townhouse": {"filter": {"term":  {"searchCategoryType": 102}}},
        "semi":      {"filter": {"term":  {"searchCategoryType": 104}}},
        "condo":     {"filter": {"term":  {"searchCategoryType": 101}}}
      }}}
  }'
```

See `.claude/skills/realestate-es-query/references/listing_schema.md` for the full `searchCategoryType`
encoding table (101-104 residential, 201-204 investment, 401-405 commercial, 501-502 land).
