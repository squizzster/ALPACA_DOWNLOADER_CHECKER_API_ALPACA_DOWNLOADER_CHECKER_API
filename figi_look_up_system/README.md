# OpenFIGI evidence experiment

This independent Python 3.11 experiment connects three retained evidence layers without changing any of them:

```text
Alpaca public identity and dated ticker range
  -> completed Massive observation: CIK, composite FIGI and share-class FIGI
    -> OpenFIGI mapping: global share class, market composites and venue instruments
```

The experiment does not participate in pricing, lineage, serving, metadata export or Bloodhound publication.
It never supplies runtime ownership facts. Its SQLite database is an inspectable research boundary for comparing
provider observations, preserving disagreements and learning which OpenFIGI dimensions may merit a separately
authorized production design.

The implementation uses only the Python standard library. Uncached requests require `OPEN_FIGI_API_KEY`; the key
is sent in the `X-OPENFIGI-APIKEY` header, is never placed in a URL or retained, and cannot follow a redirect.
[OpenFIGI API documentation](https://www.openfigi.com/api/documentation)

## Source and result boundaries

`figi.py` reads one completed import from
`../cik_look_up_system/state/cik_observations.sqlite3`. The CIK import row is the selector. The linked `update`
experiment carries selected upstream observations for later comparison. The provider-only `update-expanded` path
reads only that selector and its distinct share-class FIGI list; it retains no Massive/CIK observation, public-ID,
range or other upstream link in the FIGI database. Neither path opens Massive response JSON, HTTP caches,
metadata-export payloads, pricing or lineage receipts.

One mapping request admits at most 100 distinct share-class FIGIs. One explicitly bounded operation may select up
to 25,000 and splits them deterministically into 100-job batches. Each batch is committed independently, so a
normal rerun carries completed batches without repeating their HTTP requests. The exact request options are part
of the observation identity. A completed result is carried into later source selections for the same FIGI and
options; `--refresh` explicitly requests a new provider observation. Changed responses become new versions while
older distinct responses remain inspectable. Completed negative mappings and warnings are retained rather than
converted into another provider's conclusion.

The authenticated mapping policy is 250 requests in the provider's 60-second window. The client enforces that
window; at 100 jobs per request its explicit 25,000-FIGI operation cap is also one full mapping window. The slower
20-request search/filter policy is registered separately, but this experiment does not call those OpenFIGI
endpoints. Its `search` command is an offline SQLite query and consumes no API quota. Mapping-values shares the
mapping policy. See the official [OpenFIGI rate limits](https://www.openfigi.com/api/documentation#rate-limits).

The default mapping job contains only `idType=ID_BB_GLOBAL_SHARE_CLASS_LEVEL` and the selected FIGI `idValue`.
Acquisition does not ask OpenFIGI to filter by country, exchange, ticker, name, market sector or security type.
An explicitly selected `includeUnlistedEquities=true` run is a separate provider request scope; it expands the
result set rather than narrowing it. Provider responses are retained as observed. OpenFIGI has no as-of mapping
parameter, so every observation retains its UTC retrieval time.

### Provider evidence and local market classification

Country and market selection belongs after acquisition. The FIGI subsystem retains every OpenFIGI record in the
accepted response; an offline analysis may project a US-market subset without deleting or rewriting cache files,
observations, `response_json` or `record_json`. That projection remains a FIGI-subsystem interpretation. It does
not alter Alpaca, Massive or CIK evidence and does not establish lineage.

A complete US-market projection must not use `records.exchange_code = 'US'` alone. Share-class mapping can return
both country/market composite records and venue-level records. In OpenFIGI's equity hierarchy, `US` identifies the
United States composite row, while individual US venues have their own exchange codes. A complete local
classification therefore joins each returned `exchCode` to a retained, versioned copy of OpenFIGI's
[exchange-code reference](https://www.openfigi.com/about/exchange-codes) and selects reference entries whose
provider `composite_code` or ISO country code is `US`. The reference retrieval time and digest belong with the
derived classification so its result is reproducible. Until that reference is retained under an explicit
boundary, this experiment has no authoritative `is_us_market` column or view.

`is_us_market` means only that OpenFIGI places the returned representation in its US market hierarchy. It does
not mean US issuer, incorporation or domicile, US security nationality, primary listing, current activity or
agreement with another provider. Those are separate questions requiring their own admissible evidence. This
distinction follows OpenFIGI's documented separation of
[share-class, composite and venue levels](https://www.openfigi.com/about/allocation-rules).

Schema 3 makes the provider request context directly queryable on every `observations` row:
`request_options_json`, `include_unlisted_equities`, `exchange_code` and `mic_code`. The SQL view
`openfigi_visibility` considers only current OpenFIGI observations and their OpenFIGI records—never source,
Alpaca, Massive or CIK tables. It reports `default_visible`, `expanded_only`, `not_found`,
`expanded_not_observed`, `default_not_observed` or `indeterminate_error`, together with both observation IDs,
record counts, warnings and retrieval times. `expanded_only` means that the default listed-only request did not
return the FIGI while the expanded request did. It is provider evidence, not a normalized active flag or a claim
about another provider.

Every complete job object and every returned mapping record is retained canonically in `response_json` and
`record_json`, while commonly queried OpenFIGI fields also have ordinary SQL columns. Those convenience columns
do not limit retention: a new or uncommon provider field remains present in canonical JSON even before a column
is designed for it. Warnings, errors, empty results, the exact request, response headers and retrieval time are
retained as provider evidence too.

The exact canonical UTF-8 string `POST /v3/mapping\n<canonical-json-jobs>` is hashed with MD5 to select
`http_cache/<32-lowercase-hex>.json`. MD5 is a filename index, not an integrity claim: admission rechecks the
stored origin and complete request. The cache envelope deliberately matches the CIK experiment's neutral shape:
`schema_version`, `origin`, `request`, `http_status`, `retrieved_at`, selected `headers` and raw `body`. A completed
HTTP 200 entry is admitted only after strict JSON, job-count, field-shape and returned share-class identity
validation, then atomically installed before SQLite publication. SQLite observations retain the cache filename;
completed runs and carried observations do not reopen it. `--refresh` explicitly bypasses the selected cache
entry and replaces it only after another completed HTTP response, while SQLite retains distinct interpreted
versions.

A nonblocking process lock serializes live updates. Rate-window reservations are published under `state/` before
HTTP and survive restart. Validated HTTP 200 and terminal 4xx responses are cached; authentication, throttling,
408/425 and 5xx responses are not. Transport failures and malformed transient HTTP 200 mapping bodies receive at
most three bounded attempts; 429 honors the provider's numeric `retry-after`. Completed earlier batches remain
committed.

Runtime state is ignored by Git:

```text
figi_look_up_system/state/figi_observations.sqlite3
figi_look_up_system/state/rate.json
figi_look_up_system/http_cache/<md5>.json
figi_look_up_system/.run.lock
```

## Plan and update a bounded experiment

Run from the repository root. `plan` performs no HTTP request and writes nothing:

```bash
python3.11 -B figi_look_up_system/figi.py plan \
  --all \
  --summary-only
```

`--all` selects every distinct share-class FIGI from the chosen completed CIK import. `--limit` selects its first
N distinct FIGIs; for a named experiment, repeat `--figi` instead. `--source-import` pins an exact retained CIK
import; otherwise the latest completed import is selected and recorded. A plan records the exact source binding,
request batches, MD5 cache filenames, request count and applicable rate policy. `--summary-only` omits the full
source rows and request bodies from display without changing selection.

Publish the experimental result to its own SQLite boundary:

```bash
python3.11 -B figi_look_up_system/figi.py update \
  --all
```

No exchange or country filter is available in this acquisition command. Repeating an identical completed run
performs no HTTP. `--refresh` is the explicit fresh-observation path. The schema-3 store migrates schema-1 and
schema-2 observations in place, preserving earlier option-scoped evidence without requesting it again.

To retain an expanded OpenFIGI scope, select it explicitly. It remains distinct from the default scope:

```bash
python3.11 -B figi_look_up_system/figi.py update \
  --figi BBG001SQHRC8 \
  --include-unlisted-equities
```

For a complete provider-only dataset, acquire every distinct current share-class FIGI with the expanded scope:

```bash
python3.11 -B figi_look_up_system/figi.py update-expanded
```

Each job has exactly `idType`, `idValue` and `includeUnlistedEquities=true`; no country, exchange, MIC, ticker,
name, security type or CIK is sent as a filter. The command commits each 100-FIGI raw response and its interpreted
SQLite observations independently. After interruption, it carries accepted observations and requests only the
missing FIGIs. Its summary reports selected, carried, processed, mapped and unmapped FIGIs, record and cache
counts, warning/error messages, retrieval bounds and network/cache activity. It does not create `runs`,
`run_results`, `source_selections`, `source_observations` or `source_links`.

An already accepted raw mapping response can be published as provider-only SQL evidence without HTTP or a source
link. Import is idempotent and records its completed cache handoff before later invocations can reuse it:

```bash
python3.11 -B figi_look_up_system/figi.py ingest-cache <32-lowercase-hex>.json
```

## Inspect and compare

All inspection commands are offline:

```bash
python3.11 -B figi_look_up_system/figi.py stats
python3.11 -B figi_look_up_system/figi.py visibility
python3.11 -B figi_look_up_system/figi.py visibility BBG001SQHRC8
python3.11 -B figi_look_up_system/figi.py lookup BBG009S3NB21
python3.11 -B figi_look_up_system/figi.py compare BBG009S3NB21
python3.11 -B figi_look_up_system/figi.py search --cik 0001652044
python3.11 -B figi_look_up_system/figi.py search --ticker GOOG
python3.11 -B figi_look_up_system/figi.py search --public-id <64-hex-public-id>
python3.11 -B figi_look_up_system/figi.py search --composite-figi BBG009S3NB30
python3.11 -B figi_look_up_system/figi.py search --instrument-figi BBG009S3NB30
```

`compare` keeps provider vocabularies separate: Alpaca public IDs and dated ranges, Massive metadata observations,
and OpenFIGI mapping records. It reports exact shared FIGIs and ticker strings, plus both metadata providers'
names, types and exchange codes. It does not infer a ticker punctuation crosswalk, equate Massive MICs with
OpenFIGI exchange codes, parse A/B/C from names, or turn agreement into security ownership.

## Current limits

- This is a bounded experiment, not an automatic universe updater.
- Mapping is the only live OpenFIGI endpoint used; local `search` must not be confused with `POST /v3/search`.
- OpenFIGI mapping supplies no CIK, dated validity, corporate-action history, voting rights or normalized A/B/C
  class field.
- `includeUnlistedEquities` includes both unlisted and delisted equity instruments. The response has no field
  that distinguishes those states, so `expanded_only` must not be renamed to active, inactive or delisted.
- A share-class FIGI can produce both composite-level and venue-level records across many tickers and exchanges.
  OpenFIGI excludes unlisted equities by default; that provider-default evidence limit is retained rather than
  hidden by acquisition logic.
- Provider agreement corroborates an identifier mapping but does not prove Alpaca lineage membership.
- Promotion requires an explicit consumer, freshness policy, full interruption design, scale measurements and a
  separate authorization. The experimental database itself is not a production handoff.

## Verification

```bash
cd /data/alpaca/figi_look_up_system
python3.11 -B test_figi.py -v
```

The tests use synthetic CIK databases and HTTP doubles. They cover exact and all-source binding, multiple public
links, minimal mapping requests, 100-job batching, MD5 cache identity and cross-consumer reuse, persistent rate
windows, schema-1 migration without HTTP, request validation, redirect rejection, provider-identity mismatch,
negative results, response versioning, completed-run reuse, exact request-scope SQL fields, provider-only cache
import, full provider-field retention, interrupted expanded-universe resume without source-link persistence,
unlisted visibility classification and offline cross-provider search. They make no network requests.
