# CIK lookup system

Run from `/data/alpaca/cik_look_up_system`. This separate Python 3.11 tool collects
Massive responses without changing the published Alpaca lineage or inferring new
security ownership. It needs only the standard library and `MASSIVE_API_KEY` for
uncached HTTP requests. Keys are sent in the Authorization header and never logged.

## Update to an audited enriched Bloodhound publication

Use this runbook when a completed data-store update or focused lineage correction
must become a new full CIK-enriched Bloodhound publication. It sequences existing
producer boundaries; it does not revalidate accepted pricing or lineage decisions.
If a changed generic lineage rule should revise an otherwise unchanged retained
group, first use the focused
[rule-adoption workflow](../docs/operations.md#retained-lineage-rule-change-adoption).
The normal updater correctly does not select that work.

Every export and audit destination below must be new; retain the existing CIK
database and caches. `<catalogue-generation>` means the full
generation reported by the completed serving stage; `<generation-prefix>` and
`<through>` are descriptive filename components only. Replace every angle-bracket
placeholder before running a command. The manifest and reports, not their
filenames, are the generation authorities. Stop on any mismatch rather than
combining an older metadata export, SQLite binding or Parquet report with a newer
catalogue.

1. Complete the owning store update. Skip this step only when a focused lineage
   operation has already published the serving generation that is to be exported.

   ```bash
   cd /data/alpaca
   ./alpaca-cli-eod update --store data_pricing
   ```

   Continue only from a successful result with no failed or pending work. Record
   the full `stages.serving_catalogue.generation` from that result; do not run a
   second update merely to rediscover it.

2. Export a new default `all_online` metadata boundary from that catalogue.

   ```bash
   ./alpaca-cli-eod export metadata \
     --store data_pricing \
     --output exports/metadata/cik-all-online-generation-<generation-prefix>
   ```

   The producer publishes `manifest.json` last. Its `catalogue_generation` must be
   the full selected generation and `selection.kind` must be `all_online`.

3. Complete the CIK plan and exact SQLite import for that manifest.

   ```bash
   cd /data/alpaca/cik_look_up_system
   python3.11 -B super_batch.py \
     --meta-export ../exports/metadata/cik-all-online-generation-<generation-prefix>/manifest.json
   ```

   Require `complete: true`, `pending_ranges: 0`, every planned range linked, and
   the reported metadata binding to name the selected full catalogue generation.
   Existing current CIK observations and completed interpreted pages are carried;
   only unresolved dated sections may use Massive. Do not delete the SQLite store
   or caches between generations, and do not use `--fresh` for this normal cycle.

4. Return to the repository root and publish a new immutable native numerical pair.

   ```bash
   cd /data/alpaca
   ./alpaca-cli-eod export bloodhound \
     --store data_pricing \
     --output exports/bloodhound-complete-<through>-generation-<generation-prefix>-native.parquet
   ```

   Consume it only after the adjacent `.parquet.report.json` publishes. The report
   must name the same full catalogue generation. Preserve this native pair; never
   enrich it in place.

5. Publish the separately named enriched pair from the exact three completed
   handoffs: native report, metadata manifest and SQLite database.

   ```bash
   bloodhound_app/.venv/bin/python -B cik_look_up_system/parquet_enrich.py \
     --bloodhound-report exports/bloodhound-complete-<through>-generation-<generation-prefix>-native.parquet.report.json \
     --meta-export exports/metadata/cik-all-online-generation-<generation-prefix>/manifest.json \
     --database cik_look_up_system/state/cik_observations.sqlite3 \
     --output exports/bloodhound-complete-<through>-generation-<generation-prefix>-cik.parquet
   ```

   Exact generation, public-ID membership and ticker-section coverage are checked
   before the source Parquet opens. The enriched report publishes last and records
   its accepted native source and metadata/SQLite provenance.

6. Audit both completed pairs independently.

   ```bash
   ./alpaca-cli-eod audit bloodhound \
     --parquet exports/bloodhound-complete-<through>-generation-<generation-prefix>-native.parquet
   ./alpaca-cli-eod audit bloodhound \
     --parquet exports/bloodhound-complete-<through>-generation-<generation-prefix>-cik.parquet
   ```

   A successful enriched publication requires successful producer completion and
   audit results for both the immutable numerical source and the derived output.
   The [audit guide](../docs/exports.md#bloodhound-integrity-audit) explains screening candidates
   and the import-registration check that a fresh export skips.

The canonical publication is each Parquet file together with its adjacent report.
An optional `/tmp` copy is only a delivery copy, not a new publication. Deliver the
chosen pair, not a lone Parquet, and refuse to overwrite an existing target:

```bash
test ! -e /tmp/<chosen-name>.parquet
test ! -e /tmp/<chosen-name>.parquet.report.json
cp --preserve=timestamps \
  exports/<chosen-name>.parquet \
  exports/<chosen-name>.parquet.report.json \
  /tmp/
chmod 0444 \
  /tmp/<chosen-name>.parquet \
  /tmp/<chosen-name>.parquet.report.json
```

Copy the `-native` pair when the consumer needs the immutable numerical source and
the `-cik` pair when it needs populated identity fields. A filename prefix or
read-only delivery mode never substitutes for the full generation/provenance checks.

## Default all-online source and update cycle

The default CIK source is the latest completed `all_online` security metadata
export from the Alpaca data store. The CIK system never derives lineage from a
Parquet file and never reads Parquet prices. Create a new export directory after
each data-store/catalogue update:

```bash
cd /data/alpaca
./alpaca-cli-eod export metadata \
  --output exports/metadata/<new-cik-export-directory>
```

The completed directory contains `manifest.json` and `securities.jsonl.gz`.
Consume it only after `manifest.json` publishes, and confirm that it identifies the
new catalogue generation and the default selection:

```bash
jq '{catalogue_generation, identity_count, selection}' \
  exports/metadata/<new-cik-export-directory>/manifest.json
```

`selection.kind` must be `"all_online"`. The explicit `--meta-export` input below
is intentional: it prevents an updated data store from silently running against a
stale metadata generation.

Run the complete CIK plan with the selected manifest:

```bash
cd /data/alpaca/cik_look_up_system
python3.11 -B super_batch.py \
  --meta-export ../exports/metadata/<new-cik-export-directory>/manifest.json
```

A successful run automatically imports every completed ticker-range section into
`state/cik_observations.sqlite3` under that exact export binding. Existing provider
observations remain versioned and reusable. Before HTTP planning, the runner reads
the current SQLite boundary once. A new dated ticker section carries an accepted
non-null CIK observation when its query date is inside that section and all such
current observations agree on one CIK. The exact accepted observation enters the
new run transactionally; its response cache is not reopened or reinterpreted.

Sections with no known CIK, only absent/no-CIK/ambiguous results, an out-of-range
observation, or conflicting in-range CIKs remain HTTP work. Maximum-coverage date
cohorts are recomputed over only those unresolved sections, so known CIKs neither
consume API requests nor distort the remaining batching. The completed run still
imports one generation-qualified lineage link for every section, whether carried
or queried. Do not normally delete the database between catalogue generations.

Repeat this export-and-run cycle whenever the Alpaca data store publishes a new
catalogue generation. The successful run is not complete until every planned range
has an export-qualified SQLite lineage link.

Parquet pairing is optional and is not the default. If a separate task requires CIK
coverage for exactly the identities in one completed Bloodhound Parquet, generate
the metadata companion with `export metadata --bloodhound-report <report.json>`.
Use the Parquet report, never the `.parquet` file itself; the paired manifest records
`selection.kind: "bloodhound"`, the report reference and its output checksum.

## Populate a named Bloodhound Parquet

First create a native Parquet from the same current catalogue generation used by
the completed CIK metadata export and SQLite import. Keep that native file as the
immutable numerical source:

```bash
cd /data/alpaca
./alpaca-cli-eod export bloodhound \
  --output exports/<native-name>.parquet
```

Then publish a separate enriched file. This command needs the PyArrow environment
installed from `requirements-bloodhound.txt`:

```bash
cd /data/alpaca
bloodhound_app/.venv/bin/python -B cik_look_up_system/parquet_enrich.py \
  --bloodhound-report exports/<native-name>.parquet.report.json \
  --meta-export exports/metadata/<new-cik-export-directory>/manifest.json \
  --database cik_look_up_system/state/cik_observations.sqlite3 \
  --output exports/<enriched-name>.parquet
```

The completed Bloodhound report supplies the accepted public-ID-to-series-ID map.
The metadata export supplies the exact dated ticker-section bounds, including the
start of active sections whose API lookup needed only the final eligible date. The
SQLite export ID must identify that same manifest and catalogue generation. Exact
public-ID membership and complete ticker-section coverage are required before the
source Parquet is opened. A generation mismatch therefore fails without reading or
rewriting prices.

The enricher consumes the current SQLite result for each linked ticker and date.
For assessed listing ranges, attributed NYSE and Nasdaq tape observations bound
exchange slices. Two agreeing points support the interval between them when no
intervening observation contradicts them. A single point supports its own session.
Unknown tape and conflicting evidence break the inference. A missing reference
result leaves supported exchange available. Matching dated reference observations
inside the slice provide CIK, FIGIs, company name and security type. For a missing
field, the enricher can carry an agreed value from completed links for the same
ticker section and exchange. CIK and security type can also carry across supported
NYSE and Nasdaq slices within one ticker section. The enricher can cover a
newly appended terminal slice when a current active asset snapshot agrees with
the last observation and the preceding assessment ends at that observation.
Outside supported slices, a dated reference result supplies only its own session.
Sections without a historical listing assessment retain their section-wide
reference behavior.

Distinct non-null values in the same scope leave that field unresolved. A contrary
exchange observation leaves its inferred slice unresolved. Existing non-null or
non-unknown Parquet values retain their conflict check. Active status remains in
SQLite because the Bloodhound schema has no active-status column.

The source file is unchanged. The output preserves row order, all numerical columns
and the 18-column schema, adds provenance to Parquet metadata, and publishes a new
adjacent `.report.json` last. That report carries the accepted source digest and
records field fill, retained, unresolved and ambiguity counts. The producer hashes
and checks its newly written output; it does not re-hash the completed source merely
to re-prove its report. The standard offline audit can consume the new pair:

```bash
./alpaca-cli-eod audit bloodhound \
  --parquet exports/<enriched-name>.parquet
```

## Filter securities in an enriched Parquet

The Parquet's `ohlcv_series_id` identifies a lineage security across ticker changes. A CIK can be
shared by several securities. Apply exchange, security type and CIK conditions to the same dated
row, then count distinct series IDs. From the repository root, this DuckDB query counts Nasdaq and
NYSE common stocks with a CIK across the enriched file's full history.

```sql
SELECT count(DISTINCT ohlcv_series_id) AS securities, count(*) AS price_rows
FROM read_parquet('exports/<enriched-name>.parquet')
WHERE exchange IN ('XNAS', 'XNYS')
  AND security_type = 'CS'
  AND nullif(trim(cik), '') IS NOT NULL;
```

For a single session, add `AND date = DATE 'YYYY-MM-DD'` using the trading date of interest.

To export the historical selection, run the offline script from the repository root:

```bash
bloodhound_app/.venv/bin/python -B cik_look_up_system/parquet_filter.py \
  --bloodhound-report exports/<enriched-name>.parquet.report.json \
  --output exports/bloodhound/<filtered-name>.parquet \
  --copy-to /tmp
```

The script selects NYSE/Nasdaq (`XNYS`/`XNAS`) common-stock (`CS`) rows with a nonblank CIK.
It applies no current-active, tradability or latest-session requirement, so inactive and delisted
securities qualify on their historical evidence. Selection covers published online histories;
unresolved or offline lineage is outside this export. It keeps only qualifying dates for each
security, preserves numerical values, row order, all 18 columns and the source Arrow metadata,
and counts distinct lineage series IDs rather than tickers or CIKs.

One source stream constructs the filtered Parquet and its counts. The source report is accepted
once; no source checksum audit, store reads, provider calls or lineage inference takes place.
A previously completed `alpaca.filtered_parquet_count` selection can instead be supplied with
`--count-selection <selection.json>`. This carries its source binding, criteria, identity membership
and counts without reopening the source report or rediscovering membership. Source Parquet metadata
must match the selected catalogue generation; an incompatible binding fails before row assembly.

Consume the new file only after its adjacent `.parquet.report.json` publishes. This is a separate
`cik.filtered_bloodhound` report recording selection, provenance, counts and the new output digest;
the full source report remains with its original file. It is not a native full-catalogue conversion
report for `audit bloodhound`. The producer checks its newly written schema and row count and hashes
only its new output. No existing target can be overwritten. Ordinary failure rolls back partial
publication; process termination can leave an unselected file without a report, requiring a new
output path or explicit operator cleanup.

`--copy-to` is optional. When supplied, it copies the completed Parquet/report pair into that directory,
checks the new copy's digest while writing, and sets both delivery files to mode `0444`. Canonical
exports remain under `exports/`; a `/tmp` copy is delivery only. An existing delivery target fails
before export. A failed delivery preserves the completed canonical pair; the library's `deliver`
function can retry from its completed report without rebuilding the export.

### Completed export and delivery paths

The retained export through December 4, 2026 contains **7,550 lineage securities** and
**12,246,417 qualifying daily rows**, including active and inactive historical securities:

```text
exports/bloodhound/bloodhound-nyse-nasdaq-common-stock-cik-through-2026-12-04-16d72d3ed33f.parquet
exports/bloodhound/bloodhound-nyse-nasdaq-common-stock-cik-through-2026-12-04-16d72d3ed33f.parquet.report.json
```

Its accepted source catalogue generation is `16d72d3ed33f4f52af32d9b053337dd8`.
Delivery copies use the same two basenames directly under `/tmp`, both with mode `0444`.
The retained pair under `exports/bloodhound/` is the canonical publication; `/tmp` is temporary.
These counts describe this named export, not the size of every future selection. Read a completed
filtered report's `securities`, `output_rows`, `criteria` and `source` fields for its exact scope.
Use a new output basename for subsequent exports; the script refuses to replace either member
of an existing canonical or delivery pair.

## Dated ticker observations in SQLite

```bash
python3.11 -B observation_store.py import-run runs/<completed-run> \
  --meta-export lineage_export/manifest.json
python3.11 -B observation_store.py lookup BBBY
python3.11 -B observation_store.py lookup BBBY --date 2023-05-02
python3.11 -B observation_store.py stats
```

The offline importer requires the completed metadata export applicable to its input
and accepts completed or explicitly interrupted maximum-coverage run directories,
completed historical trial reports and individual dated lookup reports. Its database
defaults to `state/cik_observations.sqlite3`; `--database` before the subcommand
selects another file inside this trial directory. It makes no provider requests,
opens neither response cache, and carries each producer's completed result without
reinterpreting its HTTP response. New range-run handoffs carry the export binding and
must match `--meta-export`. A legacy range run additionally requires its accepted
`--plan-handoff`, which supplies the binding already selected by that producer.
Undated early active experiments cannot enter this dated boundary.

`super_batch.py` invokes this importer before reporting a successful completed run.
It requires exactly one SQL lineage link for every completed plan range and no
unlinked item. `--plan-only`, failed runs and interrupted partial runs do not update
SQLite; the explicit importer remains available for an intentionally retained
interrupted snapshot.

`observations` indexes each retained result by ticker and explicit `query_date`.
It promotes CIK, composite and share-class FIGI, security type, primary exchange,
active status and dated provider name into nullable columns. The complete normalized
result remains in `result_json`. `received_at_utc` records when that response
version was first acquired, while `last_checked_at_utc` records the latest provider
acquisition that returned the same material response. Neither is the historical
query date or later SQL import time. Missing tickers, matches without a CIK and
ambiguous CIKs retain distinct dispositions.

Rows have an auto-increment ID and a monotonically increasing `version_int` per
ticker/date. A partial unique index permits exactly one `is_current_version=1`
row for that query. Repeating the current material provider result reuses its row;
a repeat only advances `last_checked_at_utc`. A different result retires the current
row and inserts the next version. A later reversion to an older value is a new
check of that existing distinct result: its original row becomes current again and
its last-checked time advances. A uniqueness constraint on ticker, date and material
result prevents duplicate result rows. Lookup returns all distinct versions in order
and marks the current one; it never silently chooses between different ticker dates.

`metadata_exports` retains the canonical manifest, catalogue generation, selection
and identity count. Every new `imports` row references one such export. `lineage_links`
separately retains each source run, range ID, public ID and original range description.
Identical provider observations can therefore serve multiple links without merging
securities. Planned runs reuse their completed range links. For a dated report that
did not carry ranges, the importer streams the selected export once and attaches every
public ID whose ticker range contains the query date; zero or multiple matches remain
explicit. Lookup returns `public_ids` and the complete export-qualified link records.
These links describe applicability to their exact export and never silently transfer
to a changed export. A CIK identifies an SEC registrant and does not establish that
two security classes are identical.

An `imports` acknowledgement and any applicable `lineage_links` commit with the
observation updates in one transaction. Repeating an import returns that
acknowledgement without reopening source reports, response caches or provider
interpretation. Identical later checks do not create run-provenance rows. An
explicitly interrupted run may contribute
its committed completed peer rows; malformed or unacknowledged partial output is
rejected. Source run directories are immutable after publication. This transition
imports selected, completed ticker decisions, not every incidental provider row
on a range page, whose pagination may not have been completed for that ticker.
The main Alpaca CLI does not yet consume this independent observation store.

## Maximum-coverage planner and HTTP range seeks

```bash
python3.11 -B super_batch.py --meta-export lineage_export/manifest.json --plan-only
python3.11 -B super_batch.py --meta-export lineage_export/manifest.json
```

This runner covers the active selection and every historical range. Active
observations use the export's latest stored session explicitly, including when all
active tickers share that date; their full ticker-section starts remain in the plan
so applicable older observations can be carried. For historical sections with
attributed NYSE or Nasdaq tape, the planner selects query dates within each
supported listing slice. An applicable carried CIK observation must fall in that
slice, agree on the exchange and supply a security type. Other sections keep their three-session buffers
and short-range midpoint rules. A resumed run consumes its saved plan and
observations under their original scope.

The base planner evaluates every distinct date-eligibility configuration. The
incremental planner then freezes one current-CIK carry selection for that metadata
plan, removes carried sections, and repeats the same optimization over the remaining
scope: choose the date covering the most remaining distinct tickers, remove its
covered ranges, and continue. Ties prefer more covered ranges, then the earliest
date. Interval endpoints represent every possible maximum-coverage choice without
re-reading the calendar. The same accepted metadata/carry selection produces the
same plan. A warm invocation trusts that completed plan without reopening SQLite or
recalculating its cohorts. Sorted logical job lots contain at most 400 tickers; they
do not force separate physical calls.

For each date cohort, HTTP execution starts at its first unresolved ticker and
requests up to 1,000 provider records through its last unresolved ticker. Every
relevant returned observation can complete work across those logical lots.
After a page, the next request seeks to the first ticker still needed, skipping
irrelevant alphabetical gaps. All requests include `date`, including cursor
continuations. Missing labels strictly below an accepted ascending page frontier
are resolved as absent; labels beyond it remain pending. When another page exists,
the last ticker may have more records: relevant boundary fragments are carried
through the supplied cursor and combined before a final CIK decision. An empty
nonterminal page also follows its cursor. Rows, the next request, boundary fragments
and the page acknowledgement commit together in the existing execution checkpoint.

The objective is fewer physical API calls at 5 rpm. Maximum date coverage and
alphabetical seeking are deterministic strategies; they are not a claimed proof
of a global HTTP minimum. Actual page cost depends on the provider's dated ticker
population and absent labels, which are not fully described by our lineage export.

Accepted preparation can supply the new plan without replaying metadata selection
or calendar arithmetic:

```bash
python3.11 -B super_batch.py --meta-export lineage_export/manifest.json \
  --adopt-historical-plan plans/<completed-historical-plan>.json \
  --adopt-active-selection runs/<completed-active-run>/selection.json --plan-only
```

For an explicitly fresh HTTP experiment, `--fresh` clears MD5 JSON responses from
both `http_cache/` and `result_cache/`, then uses a new `runs/fresh_<timestamp>/`
checkpoint. It bypasses current-CIK carry selection and queries the complete base
plan. It preserves the export, prior plans/reports and shared rate reservation.
Optional `--baseline-active <results.json>` and `--baseline-historical <results.json>`
copy completed observations into that run before cache clearing. They are used only
for comparison, never to complete new lookup work. Comparison output distinguishes
equal dates from changed or previously unspecified dates; a CIK difference across
different dates is not automatically an error.

Resume a selected fresh run with `--resume-run runs/fresh_<timestamp>` and the same
`--meta-export`. Do not pass `--fresh` when resuming. Each stopped or completed run
publishes results, a summary and its available baseline comparison. Existing
historical-only and single-batch experiment commands are described below.

## Repeatable metadata-driven historical execution

```bash
python3.11 -B batch.py --meta-export lineage_export/manifest.json --plan-only
python3.11 -B batch.py --meta-export lineage_export/manifest.json
```

`--meta-export` accepts a completed enriched metadata export's `manifest.json` or
its adjacent `securities.jsonl.gz`. Inputs must remain within `/data/alpaca`.
Protocols 1–4 are accepted. The planner consumes the published label ranges and
asset snapshots; protocol 4's optional missing-session annotations do not change
those inputs or turn the scheduled-session buffer into a reconstruction of prints.
This runner handles historical ticker ranges; the completed active lookup remains
separate. On a new export it derives the latest stored session from the metadata,
selects historical ranges once, and computes their buffered session windows using
the pinned calendar described below. It excludes only the qualifying current
active/tradable ranges ending on that latest session, retaining their earlier names.

The same export and batch size produce the same dates, sorted ticker membership,
canonical requests and MD5 filenames. Cache contents, prior trials, current time
and execution progress do not affect this plan. `--batch-size` defaults to 400 and
accepts 1 through 400. Batch limits count selected distinct tickers, not all records
returned by the provider's inclusive alphabetical range filter.

`plans/` contains a single atomically installed plan handoff for each export/configuration
selector. Reusing it checks its schema and source binding, without reopening the
metadata gzip, calendar, source store or recomputing accepted window decisions.
The source manifest's catalogue generation, scope and extension selection bind
the plan. Export files are immutable producer outputs; editing their bodies in
place is unsupported. A changed export selector selects a new plan.

Completed experimental windows and historical observations can be carried forward:

```bash
python3.11 -B batch.py --meta-export lineage_export/manifest.json \
  --adopt-plan lists/historical_buffered_400 \
  --import-report runs/historical_10_20261128T215025.022913Z.json
```

`--adopt-plan` is a one-time transition from the completed buffered planner below.
It carries both scheduled and previously reused windows, without repeating metadata
classification or session arithmetic. Grouping includes every window, independently
of completed observations. `--import-report` can repeat for applicable completed
historical trial reports; import acknowledgements prevent rereading them on restart.

Execution runs at **5 requests per minute**. It follows canonicalized Massive
pagination URLs only while selected results remain unresolved, and rejects other
hosts, endpoints and cursor cycles. A positive observation for an extra returned
ticker also completes matching planned ranges whose eligible window includes the
actual query date. Each observation retains that date, request and provider evidence;
it is not a claim about every date in a range. Separate public identities remain
separate records even when they share a label. Missing tickers are completed only
when pagination has ended; missing or conflicting CIKs retain explicit dispositions.

There are three durable boundaries:

- `http_cache/<md5>.json` retains completed raw HTTP responses.
- `result_cache/<md5>.json` retains each response's interpreted observations and
  pagination decision. Reuse skips raw-response reads and parsing.
- `runs/meta_<plan_id>/state.sqlite3` commits range observations, page progress and
  import acknowledgements together. The same command resumes this state after an
  interruption; completed requests, interpretations and range decisions stay completed.

Each run publishes `results.json` and `summary.json` beside its database. Results
retain original identity/range scope and actual observations. The summary separates
completed ranges, available CIKs, misses, ambiguity and failures. Completed runs
return their saved summary without HTTP, response parsing or output rewriting.
An interruption before raw-response installation may require repeating that unfinished
request. If a response or interpretation has already published, recovery consumes it.
Output publication can recover from committed run state without repeating HTTP.

Authorization errors, exhausted transient retries, incompatible saved boundaries
and invalid response/pagination data stop execution with completed work preserved.
Exit status is 0 for completion, 1 for failure and 130 for interruption. A successful
HTTP lookup without a CIK is still completed work. The runner never changes the
production lineage, prices or main CLI.

## Feed from the existing CLI export

```bash
../alpaca-cli-eod export metadata --store /data/alpaca/data_pricing --output lineage_export
python3.11 -B lookup.py feed --count 100
python3.11 -B lookup.py run --feed feed_100.json --rpm 10
```

The exporter requires a new output directory. `feed` accepts `--manifest` and
`--output` to select another completed export and a new feed file. All trial files
stay in this directory. Existing feeds are never overwritten.

The completed metadata export selects the records. The feed builder reads its
named gzip JSON Lines file once, consumes published `ticker_ranges`, and chooses
the last observed session of the latest range for each public ID. It sorts by
ticker, date and ID, then takes 100 identities. Reused tickers retain distinct IDs
and dates; consequently 100 identities need not mean 100 unique ticker strings.
Every selected row also retains its full published ticker ranges.

This CLI export covers all **online published histories**, including historical
and inactive securities whose histories remain online. It does not cover every
unresolved or offline identity. The source manifest records that scope. The lookup
system never opens the production store, prices or lineage receipts. Returned CIKs
are provider observations about SEC registrants, not new security assignments.
The initial one-date sample does not establish a CIK for every earlier ticker range.

## Active ticker batch

```bash
python3.11 -B lookup.py active-feed --through 2026-11-27 --count 100
python3.11 -B lookup.py batch --feed feed_active_100.json
```

`active-feed` consumes the completed metadata export once. It selects identities
whose coverage and matching ticker range end on `--through`, with latest matching
Alpaca asset snapshots reporting `status: active` and `tradable: true`. Conflicting
latest snapshots do not qualify. The session and status observation time are
recorded separately; this is the export's observed status, not a fresh Alpaca check.
It takes the first 100 distinct tickers alphabetically and preserves every matching
public ID, including multiple identities sharing a label.

`batch` requests the inclusive range between the smallest and largest selected
ticker from Massive's [All Tickers endpoint](https://massive.com/docs/rest/stocks/tickers/all-tickers).
That endpoint documents single-ticker and range filters, with up to 1,000 records
per page. The request uses `active=true`, `market=stocks`, alphabetical ordering,
and a 1,000-record limit. It omits both `date` and `as_of`, so Massive selects its
most recent available date. This returns a range, which can include extra tickers.
The report matches our selected labels and records missing labels, extras, CIKs,
conflicting CIK candidates and whether another page exists. It makes at most one
HTTP attempt: no retries, pagination or individual-ticker fallback.

Tickers are always sorted and deduplicated before constructing a batch request.
Query parameters have a fixed alphabetical order. Equivalent requests therefore
have the same MD5 regardless of feed order; different selections sharing the same
range reuse that range's response. The feed records the full selected list.

## Complete lists and dated batch plans

```bash
python3.11 -B prepare.py --through 2026-11-27 \
  --accepted-feed feed_active_100.json --output lists/2026-11-27
```

Preparation makes no HTTP requests and does not inspect the HTTP cache. It reads
the completed export once, partitions every exported public ID, and writes:

- `active.json`: all identities meeting Active / tradable Yes / last stored
  session `--through`, with sorted distinct tickers and their selected observations.
- `remaining.json`: every other identity, preserving its latest labels, coverage,
  full published ticker ranges and asset observations. Remaining does not mean
  inactive: this set can include active securities with older stored sessions,
  nontradable securities and identities lacking qualifying status evidence.
- `current_batches.json`: sorted groups of up to `--batch-size` distinct tickers
  (default 100), with undated range request strings and MD5 cache filenames.
- `dated_batches.json`: all ticker ranges outside the current selection, grouped
  by their last stored session, then batched by sorted ticker. This includes earlier
  names of currently active identities. Each plan retains its public ID, full range
  endpoints and originating identity partition.
- `summary.json`: the completion marker, source binding, counts, selected filenames
  and limitations. Consume the lists only after this file publishes.

The output directory must be new. Interrupted output without `summary.json` is not
a completed preparation; choose a new output directory for a later attempt.
An optional `--accepted-feed` carries an applicable completed active selection
without repeating its snapshot selection. Its export path, catalogue generation
and session must match. Other labels on the same public ID remain independent
work. Using the same batch size preserves the initial 100-ticker request/cache key.

Dated requests use Massive's `date=YYYY-MM-DD` and `active=true`. Current Alpaca
status is not evidence of status on that earlier date. These are unexecuted query
plans; empty matches do not prove inactivity. One CIK observation at a range's
endpoint does not establish the CIK throughout that range. Shared labels retain
all public identities, including explicit ambiguity, without assigning ownership.

Counts describe first-page requests only. Provider range membership can exceed
the selected ticker count and require pagination. Existing cache hits reduce HTTP
work when executed; preparation does not count them. The plans do not resolve
provider spelling differences or missing CIK fields. Preparation itself starts no HTTP work.

## Buffered historical batches

```bash
python3.11 -B historical_plan.py --preparation lists/2026-11-27 \
  --completed-report runs/historical_10_20261128T215025.022913Z.json \
  --batch-size 400 --output lists/historical_buffered_400
```

This offline planner consumes the completed preparation's historical membership
and the repository's pinned US market calendar JSON. It reads no source export,
price payloads or lineage receipts and imports no internal repository modules.
Session counts mean scheduled exchange sessions, including early-close days;
weekends and exchange holidays do not count. It does not reconstruct a security's
individual trading prints or halts.

For a range containing at least seven sessions, eligible dates start at its fourth
session and end at its fourth-last session. Shorter ranges use the middle session,
choosing the later one for an even count. One-session ranges use that session;
two-session ranges use their end session. No range is dropped for being short.

The planner orders eligible windows by their end date and chooses dates shared by
overlapping windows. It sorts distinct tickers at each chosen date and splits them
into groups of at most 400; a one-ticker batch is valid. Every member retains its
public ID, original range, buffered window and date-selection rule. Multiple
identities sharing a ticker remain separate records in a shared request.
The query date is inside every member's eligible window. Requests retain canonical
parameter ordering and MD5 filenames. Their first pages can contain extra provider
tickers and may need pagination; the date-grouping strategy does not promise a
globally minimal HTTP request count.

Optional completed historical reports carry their interpreted results when the
export binding, identity/range and date apply to the new window. A completed
no-match or missing-CIK result also remains completed work. Absent labels on a
partial page do not establish a completed absence. No cached HTTP payload is
reparsed and no HTTP request is made during planning.

The new output directory contains `batches.json`, `reused.json` and a final
`summary.json` completion marker. Together the planned and reused records cover
every input range. Existing output is preserved. An interrupted directory lacking
the completion marker is not a completed plan.

## Known-ticker access experiment

```bash
python3.11 -B lookup.py known --date 2026-11-27
python3.11 -B lookup.py run --feed feed_known_20.json --rpm 10
python3.11 -B lookup.py probe --date 2026-11-27
```

The fixed test list contains AAPL, GOOG, DELL, MSFT, AMZN, META, NVDA, TSLA, JPM, V,
WMT, XOM, DIS, NFLX, ORCL, IBM, INTC, AMD, CSCO and KO, sorted alphabetically. These labels only select
test requests. They supply no ownership facts or special inference rules.

`probe` requests one historical AAPL quote. Massive documents quotes as available
on Stocks Advanced and Business plans, but not Basic, Starter or Developer.
Successful quote access therefore demonstrates that entitlement; denial alone
does not prove that every paid subscription expired. Reference access or absence
of rate errors alone cannot identify the billing plan.

## Cache and rate behavior

The exact UTF-8 string `GET /v3/reference/tickers/BBBY?date=2023-05-02` is hashed
with MD5 to select `http_cache/<32 lowercase hex digits>.json`. The origin is fixed
to `https://api.massive.com` and recorded in each entry. Query order and dates are
part of the key. MD5 is a filename index, not a security check; the stored request
and origin must match before a cached response is accepted.

Entries contain schema version, request, HTTP status, UTC retrieval time, selected
response headers and the complete response body as text. HTTP 2xx and terminal
4xx (including 404) are completed and cached. 401/403 authorization or plan errors,
408/425/429 and all 5xx are not cached. Redirects are not followed or cached.
Transport failures and incomplete body reads are not cached. A completed 200 with
an absent CIK or malformed JSON remains a completed HTTP response and produces no
CIK. CIKs are emitted only for a matching ticker and a valid numeric CIK string.

Each completed response is atomically installed before proceeding. A rerun reads
its cache entry, needs no API key for that entry and makes no HTTP call. There is
no automatic expiry or refresh. Use a different explicit date for a fresh dated
observation. Incompatible cache data stops rather than silently spending another
request. A missing cache entry permits a new request. Interruption before cache installation may leave that request
unfinished; only installed entries are completed handoffs.

One nonblocking process lock serializes all live runs and probes. Requests are
spaced just over six seconds apart at 10/minute. A 429 persists a fallback to
5/minute, observes Retry-After (at least 65 seconds), and retries. Other transient
failures receive bounded backoff. There are at most three attempts per request;
401/403 or exhausted throttling stops the batch. Completed peers survive. Rate
reservations and throttling state survive restart under `state/`. Cached requests
consume no slots. Runtime feeds, caches, state and reports under `runs/` are ignored
by Git. Reports distinguish HTTP completion, CIK availability and incomplete work.

The runtime and cache/feed schemas start at 1; [change_log.json](change_log.json)
owns runtime changes (array position is the version).

## Checks and references

```bash
python3.11 -B -W error::ResourceWarning -m unittest discover -s . -p 'test_*.py' -v
../bloodhound_app/.venv/bin/python -B -W error::ResourceWarning \
  -m unittest discover -s . -p 'test_parquet_enrich.py' -v
../bloodhound_app/.venv/bin/python -B -W error::ResourceWarning \
  -m unittest discover -s . -p 'test_parquet_filter.py' -v
ruff check .
ruff format --check .
```

Tests cover cached success and absence across restart, forbidden repeat reads and
requests, MD5 keys, date separation, rate spacing, 429 cooldown and persistent
fallback, noncached failures, redirects, CIK interpretation and reused ticker IDs.

- [Existing CLI export contract](../docs/exports.md#security-metadata-companion)
- [Repository trust-boundary review](../docs/trust-boundary-handoff.html)
- [Massive ticker details](https://massive.com/docs/rest/stocks/tickers/ticker-overview)
- [Massive quote access](https://massive.com/docs/rest/stocks/trades-quotes/quotes)
- [Massive request limits](https://massive.com/knowledge-base/article/what-is-the-request-limit-for-massives-restful-apis)
