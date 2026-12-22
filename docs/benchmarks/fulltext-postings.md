# Full-text posting search and field ranking

## Wiki search SQL replay

The baseline is SlopDB `0433b97`. Both builds used Go 1.27.5 on the same
Linux arm64 host and the same offline wiki database copy after its collation
upgrade. This archived snapshot contains 1,172 pages. The handoff's live
snapshot contained 7,061 pages. The 45-file SSTable, MANIFEST and OPTIONS
inventory fingerprint is
`87321c0309cdff36589730ca8d68effedd8857c17ef12767a9804e3a8ec0b341`.
The fingerprint hashes sorted file names followed by their SHA-256 digests.

The replay used the application's prepared projection and primary-key join
with a bound limit of 50. The ranked forms projected the compatibility TF-IDF score
and used page ID as the final tie-breaker. Each fresh observation used a
separate process with preparation outside timing. Each warm median used four
executions after the first execution of that statement on the same connection.

| Prepared search | Baseline fresh | Postings fresh | Baseline warm median | Postings warm median |
| --- | ---: | ---: | ---: | ---: |
| `obama` | 1,638.889 ms | 1.917 ms | 1,591.045 ms | 0.788 ms |
| `obama biden` | 1,833.407 ms | 1.542 ms | 1,785.555 ms | 0.846 ms |
| `obama biden`, score alias | 3,599.331 ms | 6.909 ms | 3,529.756 ms | 4.933 ms |
| `obama biden`, direct MATCH sort key | Process still running at the 18 s cutoff | 6.682 ms | — | 4.818 ms |

Both unranked queries returned the same 50 rows in this replay. The ranked
page IDs matched the baseline in order. The largest score difference was
`1.42e-14` on the 50-row result. The optimized alias and direct sort forms
returned identical values.

| Profile counter | `obama` baseline → postings | `obama biden` baseline → postings | Ranked score alias baseline → postings |
| --- | ---: | ---: | ---: |
| Reported bytes read | 41,359,068 → 12,359 | 45,414,374 → 14,799 | 45,414,374 → 145,602 |
| Base row point lookups | 788 → 50 | 834 → 50 | 834 → 467 |
| Document marker entries read by the new path | 0 | 0 | 1,172 |
| Posting range entries read by the new path | 51 | 72 | 588 |
| Document body reads and analyzer calls on the new path | 0 | 0 | 0 |

The ranked path evaluated 417 candidate scores and probed 417 page IDs for
eligibility. It retained a 50-row top-K window and fetched the projected page
data for those 50 winners. In the ranked alias profile, the corpus scan took
3.75 ms inclusive, posting range operations 4.93 ms, score evaluation 0.36 ms,
and top-K insertion and output 1.65 ms. Profiled operator times include
instrumentation and nested work. The elapsed medians above used ordinary
prepared execution.

## Opt-in field-aware ranking

The [judged fixture](../../db/testdata/fulltext_relevance.json) contains 13
synthetic wiki documents. It includes redirects, an unrelated long article
with repeated names, individual biographies and articles about both
people. The judgments use grades 0–3. Run the same judgments against the
compatibility TF-IDF and both BM25F configurations with
`go test ./db -run '^TestFulltextJudgedRanking$' -count=1 -v`.

| Search | TF-IDF nDCG@10 | BM25F `[3,1]`, b=.75 | BM25F `[5,1]`, b=.25 | Exact-title rank, TF-IDF / default / weighted |
| --- | ---: | ---: | ---: | --- |
| `obama` | .661 | .660 | .660 | 3 / 4 / 4 |
| `biden` | .645 | .644 | .648 | 3 / 4 / 4 |
| `obama biden` | .762 | .764 | .763 | — |
| `barack obama` | .745 | .997 | .997 | 2 / 1 / 1 |
| `joe biden` | .732 | .969 | .998 | 2 / 1 / 1 |

Median warm SQL times on this fixture were 0.191 ms for TF-IDF, 0.245 ms for
default BM25F and 0.221 ms for weighted BM25F. Each median used 55 queries in
one process after a five-query warmup. Both field configurations put the
full-name article first. The single-name queries favored short redirects and
the unrelated repeated-name archive still ranked first for the two-name
query. These judgments cover a small illustrative corpus. The default index
ranking remains TF-IDF.
