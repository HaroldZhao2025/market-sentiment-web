# Pages publication capacity and company data delivery

The December 13 production run 49184898704 built successfully but failed the Pages
capacity check: 2,470,313,630 bytes before whitespace compaction and 2,309,002,985
after. A Pages site cannot exceed 1 GB. Full company news, history and earnings
were also embedded into thousands of static HTML and Next.js flight payloads.

The static ticker and earnings routes now render a small shell with the same
symbol URL and company identity. The browser loads the same published artifacts,
merges news with the existing deduplication helper, preserves observation masks,
and displays explicit loading/error states. No model or scoring changes.

The Pages export contains deterministic gzip copies of complete company news,
history and earnings JSON. The publisher verifies decompression is byte-identical
before removing only the duplicate uncompressed *export* copies. The repository
retains every source JSON file. Core ticker snapshots and aggregate index JSON
remain plain JSON, and event archive shards and their manifest remain byte-identical.
The source snapshot is pinned to the commit used during the build.

## Public contract migration

- Discover the current immutable source commit and full plain JSON URL templates
  in `/agent-manifest.json` (schema 4).
- The three bulky per-company Pages paths now end in `.json.gz` and contain gzip
  bytes. The manifest also supplies `url_template` for immutable plain JSON on
  raw.githubusercontent.com. Data and Agent interface pages link to those URLs.
- Other published data paths, company/earnings page URLs, index values, event
  hashes and research semantics are unchanged.
- Browsers without gzip decompression can use the pinned plain JSON URL.

Frontend CI builds and measures the actual export, not merely a tiny fixture.
The production workflow reports total and per-directory sizes and still fails
closed above 1 GB. A green CI build is not proof of a successful Pages sync:
verify production artifact size, deployment and representative live company
pages, JSON and event shard hashes after merging.
