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

## Automatic storage tiering (schema 5)

Every existing scheduled production build and frontend CI run packs the complete
company data with deterministic gzip and checks exact decompression. Pages is a
replaceable delivery cache; the immutable public Git snapshot is the source of truth.
If the export exceeds the 700 MB operating target, the publisher evicts complete
duplicate data groups (largest first) only after comparing every exported file
with its checked-out source byte-for-byte. For the event archive it additionally
checks every shard's SHA-256 and byte count against the unmodified archive manifest.
Source files are never deleted by this process.

The agent manifest records remote-only groups and uses immutable JSON URLs when
a local gzip path has been evicted. The browser fetches local gzip first and
falls back on 404 to the pinned source URL (cacheable, never moving main);
HTTP 5xx and corrupt payloads remain explicit errors. The event archive resource
exposes its canonical immutable manifest URL; resolve shard names relative to
that URL. A local archive path exists only when all its shards are present.
Direct clients should discover endpoints from the current agent manifest, not
assume that a particular legacy Pages data URL will always exist.

The 1 GB hard limit remains a fail-closed guard for essential site assets; no
source evidence is pruned and no incomplete artifact is deployed. This controls
Pages growth, not Git object history growth or GitHub raw/CDN rate limits.
Independent database repositories or an object store would require separate
provisioning and credentials; no such dependencies are introduced here.

## Native post-deployment verification

The deploy job now requires the exact source snapshot in the real public manifest,
checks seven HTML routes, compares nine representative company artifacts with the
pinned source, and verifies one actual event archive shard SHA-256. The check
retries boundedly for CDN propagation; real failures remain visible in Actions.
No external monitoring service or ChatGPT task is required for these checks.
