// Browser-safe delivery of full company artifacts. The static pages do not
// serialize large company datasets into both HTML and Next.js flight payloads.
import { dataUrl } from "./paths";

const snapshot = process.env.NEXT_PUBLIC_DATA_SNAPSHOT || "";
const RAW_ROOT = /^[a-f0-9]{40}$/i.test(snapshot)
  ? "https://raw.githubusercontent.com/HaroldZhao2025/market-sentiment-web/" + snapshot + "/apps/web/public"
  : "";
const PACKED = /^v5\/(?:news|history|earnings)\/[^/]+\.json$/;

export function canonicalCompanyDataHref(path: string): string {
  const relative = path.replace(/^\/data\//, "");
  return RAW_ROOT && PACKED.test(relative)
    ? RAW_ROOT + "/data/" + relative
    : dataUrl(relative);
}

export async function decodePackedJson<T>(response: Response): Promise<T> {
  const bytes = new Uint8Array(await response.arrayBuffer());
  // A host may transparently apply HTTP Content-Encoding; accept either
  // gzip bytes or a decoded JSON response, but never an HTML error page.
  if (bytes[0] === 0x1f && bytes[1] === 0x8b) {
    if (typeof DecompressionStream === "undefined") {
      throw new Error("This browser does not support gzip decompression");
    }
    const decoded = new Blob([bytes]).stream().pipeThrough(new DecompressionStream("gzip"));
    return await new Response(decoded).json() as T;
  }
  return JSON.parse(new TextDecoder().decode(bytes)) as T;
}

export async function fetchCompanyJson<T = any>(relative: string, signal?: AbortSignal): Promise<T | null> {
  const options = { signal, cache: "no-cache" as const };
  const url = dataUrl(relative);
  if (PACKED.test(relative) && typeof DecompressionStream !== "undefined") {
    const packed = await fetch(url + ".gz", options);
    if (packed.ok) return decodePackedJson<T>(packed);
    if (packed.status !== 404) throw new Error("Company data request failed: " + packed.status);
  }
  // A missing local gzip can mean the capacity manager moved its group
  // to the exact published source snapshot. A pinned URL is immutable and
  // can use the browser cache; never fall back to a moving branch or mask 5xx.
  // Without a production snapshot, dev/CI still uses its local plain JSON.
  const remote = PACKED.test(relative) && !!RAW_ROOT;
  const plainUrl = remote ? RAW_ROOT + "/data/" + relative : url;
  const plain = await fetch(plainUrl, remote ? { signal, cache: "force-cache" } : options);
  if (plain.status === 404) return null;
  if (!plain.ok) throw new Error("Company data request failed: " + plain.status);
  return await plain.json() as T;
}
