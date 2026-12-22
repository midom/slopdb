# Wiki render lookups

The driver previously opened a clustered cursor for simple SELECTs even when
the ordinary executor's tuple planner selected a bounded secondary index.
Each miss could read the whole table. The cursor now uses the tuple plan,
including covering payloads, and uses point reads for complete primary keys.
It advances a range iterator on the next call so callers that close after
one result do no extra iteration. Small clustered key lists use byte-bounded
MultiGet batches.

## Archived wiki database

The baseline is SlopDB `1675d32`. Both builds used Go 1.26.10 on the same
Linux arm64 host and an offline copy with 7,064 content mappings. Each case
used one `database/sql` connection and 32 measured calls after three warmups.
The replay shuffled the plain and DISTINCT cases with a fixed seed and
verified every hit and miss. Timings include ad hoc parameter binding,
execution and row consumption.

| Plain SELECT | Baseline median | Baseline p95 | Updated median | Updated p95 |
| --- | ---: | ---: | ---: | ---: |
| Content revision miss | 120.554 ms | 128.415 ms | 0.047 ms | 0.101 ms |
| Content revision hit | 1.731 ms | 2.247 ms | 0.052 ms | 0.126 ms |
| Composite page miss | 10.394 ms | 11.161 ms | 0.075 ms | 0.343 ms |
| Composite page hit | 0.474 ms | 1.039 ms | 0.078 ms | 0.297 ms |
| Clustered text miss | 0.492 ms | 0.782 ms | 0.036 ms | 0.049 ms |
| Clustered text hit | 0.694 ms | 1.231 ms | 0.072 ms | 0.285 ms |

In a separate counter-only baseline build, the content misses issued 24,811
physical data-block reads, decompressed 24,746 blocks and decoded about
1.21 GB across the 32 calls. The updated warm misses issued no
physical data-block reads or decompressions. The baseline DISTINCT content
miss was 0.082 ms median. SQL work counters record one range seek, zero
index entries and zero base rows for the warmed point miss. A matching
non-covering lookup visits one index entry and fetches one base row. A
covering hit visits one entry and fetches zero base rows. Early close does
zero iterator advances, while consuming the matching cursor to EOF performs
one. The archived hit timings use the same revision on each call.

Run the permanent operation-count regression with
`go test ./sql -run 'Test(RenderLookupCursorWork|CacheLikeDeleteUsesClusteredBounds)$'`.
It tracks the selected cursor access, index visits, base reads, encoded bytes
offered to the decoder and range movement. `SHOW LSM STATUS` exposes physical
decompression counts in `read.decompressed_data_blocks`.

## Synthetic size and covering-index checks

Synthetic databases used the same key layout, deterministic titles and a
mixture of empty, 4 KiB and 256 KiB values. The loader compacted each database
and the benchmark reopened it. Content-hit samples varied the bound revision
using the same random seed on both builds.

| Content rows | Miss median before / after | Miss p95 before / after | Random hit median before / after |
| ---: | ---: | ---: | ---: |
| 1,000 | 1.114 / 0.040 ms | 1.579 / 0.068 ms | 0.759 / 0.045 ms |
| 10,000 | 12.196 / 0.039 ms | 12.892 / 0.364 ms | 6.142 / 0.084 ms |
| 100,000 | 141.834 / 0.042 ms | 148.345 / 0.209 ms | 68.117 / 0.079 ms |

Adding `content_rev_text(content_rev, content_text_id)` to a copy of the
10,000-row fixture kept the original unique constraint and reduced the
profiled SELECT from one base point lookup to zero. The same 4,096-row
insert, with WAL enabled and fsync disabled, wrote 9.25 MB of WAL payload
without the index and 9.70 MB with it. Compacted SSTables grew from 1.25 MB
to 1.48 MB. The insert took 12.86 s and 20.83 s respectively in this single
pair of runs.

## Cache prefix bounds

For byte-ordered clustered TEXT keys in the native and PostgreSQL
expression modes, the planner derives a safe prefix from the LIKE token
stream and retains the original LIKE predicate. Native case-insensitive
matching expands ASCII case variants up to 64, then shortens the bound.
The common `parser:render:` and `parser:hints:` patterns can therefore share
the broader folded `parser:` range. Normalizing collations, MySQL matching,
and OR branches with no safe bound use the ordinary access path. A raw
binary range over canonical lowercase keys can use a longer prefix while
the default LIKE predicate also matches uppercase variants.

A 32,000-row cache fixture had 2,000 parser entries and 30,000 unrelated
entries. The work counts come from equivalent profiled SELECTs. The elapsed
times are warm medians from nine prepared DELETEs, each rolled back after
checking the affected row count.

| Predicate | Matched | Rows examined before / after | DELETE median before / after |
| --- | ---: | ---: | ---: |
| Page prefix LIKE | 10 | 32,000 / 2,000 | 80.41 / 5.44 ms |
| Expired render or hints LIKE | 2,000 | 32,000 / 2,000 | 113.68 / 16.91 ms |
| Canonical page prefix byte range | 10 | 10 / 10 | 0.057 / 0.053 ms |

The canonical range used inclusive `parser:render:123:` and exclusive
`parser:render:123;` bounds on the bytewise key.

## Downstream HTTP replay

Both binaries came from the same downstream application checkout with
Go 1.26.10. Only the SlopDB module replacement differed. Each case started
a fresh server with `GOGC=400` and an identical database copy with the
benchmark article's stored HTML and render variants cleared. The bypass
builds skipped both metadata scans in disposable source copies. The larger database added 10,000 unrelated
pages and content mappings to the archive, giving 17,061 pages and 17,064
mappings so the application's high-ID guards selected the indexed path.

| Case | Cold before / after | Warm before / after |
| --- | ---: | ---: |
| Normal reader, hints cleared | 9.77 / 9.52 s | 73 / 15 ms |
| Normal reader, saved hints | 9.64 / 9.47 s | 83 / 15 ms |
| Metadata scans bypassed, hints cleared | 18.88 / 9.31 s | 72 / 14 ms |
| Metadata scans bypassed, saved hints | 12.19 / 9.30 s | 75 / 10 ms |
| Larger database, hints cleared | 24.02 / 9.37 s | 111 / 26 ms |

Each cell represents one request per build. All responses were HTTP 200
with 1,124,005 bytes. The complete HTML matched in every pair after sorting
only the COinS citation metadata fields in the `Z3988` title attributes.
All responses had 2,895 red links and 16 existing error spans, with no
Lua or script error markers. The downstream store, wiki and parser test
suites passed against both builds, including dependency tracking, edit
invalidation and Lua citation rendering.
