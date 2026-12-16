/**
 * Item thumbnails for the local delivery SIGN PDF (3-person jobs).
 *
 * PDFKit only embeds JPEG/PNG, so every image is fetched, size-capped, and
 * re-encoded to a small JPEG with sharp (handles webp / avif / gif / png / jpeg).
 * Anything that fails (bad URL, timeout, too big, undecodable) resolves to
 * `null` — callers omit that thumbnail silently. Nothing here ever throws.
 */

import dns from "node:dns/promises";
import net from "node:net";
import sharp from "sharp";
import { absoluteHttpsImageUrl } from "./listingTitleDisplay.js";

export const SIGN_PDF_IMAGE_TIMEOUT_MS = 4500;
export const SIGN_PDF_IMAGE_MAX_BYTES = 8 * 1024 * 1024;
const MAX_REDIRECTS = 4;
/** Source pixels kept for the PDF (thumbs print at ≤130pt; 2x for crisp print). */
const THUMB_PX = 360;

function isPrivateIPv4(ip) {
  const p = ip.split(".").map(Number);
  if (p.length !== 4 || p.some((n) => !Number.isInteger(n))) return true;
  const [a, b] = p;
  return (
    a === 0 ||
    a === 10 ||
    a === 127 ||
    (a === 169 && b === 254) ||
    (a === 172 && b >= 16 && b <= 31) ||
    (a === 192 && b === 168) ||
    (a === 100 && b >= 64 && b <= 127) ||
    a >= 224
  );
}

function isPrivateAddress(ip) {
  const v = net.isIP(ip);
  if (v === 4) return isPrivateIPv4(ip);
  if (v === 6) {
    const s = ip.toLowerCase();
    if (s === "::" || s === "::1") return true;
    if (s.startsWith("fc") || s.startsWith("fd") || s.startsWith("fe80")) return true;
    const mapped = s.match(/^::ffff:(\d+\.\d+\.\d+\.\d+)$/);
    return mapped ? isPrivateIPv4(mapped[1]) : false;
  }
  return true;
}

/** https only; no localhost / private literal hosts; DNS must not resolve private. */
async function assertPublicHttpsUrl(urlStr, { checkDns }) {
  const u = new URL(urlStr);
  if (u.protocol !== "https:") throw new Error("not https");
  const host = u.hostname.replace(/^\[|\]$/g, "").toLowerCase();
  if (!host || host === "localhost" || host.endsWith(".localhost") || host.endsWith(".local")) {
    throw new Error("blocked host");
  }
  if (net.isIP(host)) {
    if (isPrivateAddress(host)) throw new Error("blocked host");
    return u;
  }
  if (checkDns) {
    const addrs = await dns.lookup(host, { all: true });
    if (!addrs.length || addrs.some((a) => isPrivateAddress(a.address))) {
      throw new Error("blocked host");
    }
  }
  return u;
}

async function readCapped(res, maxBytes) {
  const declared = Number(res.headers?.get?.("content-length"));
  if (Number.isFinite(declared) && declared > maxBytes) throw new Error("too large");
  if (!res.body || typeof res.body.getReader !== "function") {
    const ab = Buffer.from(await res.arrayBuffer());
    if (ab.length > maxBytes) throw new Error("too large");
    return ab;
  }
  const reader = res.body.getReader();
  const chunks = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.length;
    if (total > maxBytes) {
      try {
        await reader.cancel();
      } catch {
        /* ignore */
      }
      throw new Error("too large");
    }
    chunks.push(Buffer.from(value));
  }
  return Buffer.concat(chunks);
}

/**
 * Fetch one image and return a PDFKit-safe JPEG buffer, or null.
 * @param {string} rawUrl
 * @param {{ fetchImpl?: typeof fetch, timeoutMs?: number, maxBytes?: number, signal?: AbortSignal }} [opts]
 * @returns {Promise<Buffer|null>}
 */
export async function fetchSignPdfThumbJpeg(rawUrl, opts = {}) {
  const url = absoluteHttpsImageUrl(rawUrl);
  if (!url) return null;
  const injected = typeof opts.fetchImpl === "function";
  const fetchImpl = injected ? opts.fetchImpl : fetch;
  const timeoutMs = opts.timeoutMs ?? SIGN_PDF_IMAGE_TIMEOUT_MS;
  const maxBytes = opts.maxBytes ?? SIGN_PDF_IMAGE_MAX_BYTES;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    let current = url;
    let res = null;
    for (let hop = 0; hop <= MAX_REDIRECTS; hop++) {
      await assertPublicHttpsUrl(current, { checkDns: !injected });
      res = await fetchImpl(current, {
        redirect: "manual",
        signal: controller.signal,
        headers: { Accept: "image/jpeg,image/png,image/webp,image/avif,image/*;q=0.8" },
      });
      if (res.status >= 300 && res.status < 400) {
        const loc = res.headers?.get?.("location");
        if (!loc || hop === MAX_REDIRECTS) return null;
        current = new URL(loc, current).toString();
        continue;
      }
      break;
    }
    if (!res || !res.ok) return null;
    const raw = await readCapped(res, maxBytes);
    if (!raw.length) return null;
    const jpeg = await sharp(raw, { failOn: "none", limitInputPixels: 80_000_000 })
      .rotate()
      .resize(THUMB_PX, THUMB_PX, { fit: "inside", withoutEnlargement: true })
      .flatten({ background: "#ffffff" })
      .jpeg({ quality: 82 })
      .toBuffer();
    return jpeg.length ? jpeg : null;
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Load thumbnails for the given items in parallel under one overall deadline.
 * Returns only the items that produced an image (order preserved).
 * @param {Array<object>} items rows that carry `image_url`
 * @param {{ fetchImpl?: typeof fetch, timeoutMs?: number }} [opts]
 * @returns {Promise<Array<{ item: object, jpeg: Buffer }>>}
 */
export async function loadSignPdfThumbs(items, opts = {}) {
  const timeoutMs = opts.timeoutMs ?? SIGN_PDF_IMAGE_TIMEOUT_MS;
  const list = (Array.isArray(items) ? items : []).filter((it) =>
    absoluteHttpsImageUrl(it?.image_url)
  );
  if (!list.length) return [];
  const work = Promise.all(
    list.map(async (item) => ({
      item,
      jpeg: await fetchSignPdfThumbJpeg(item.image_url, opts),
    }))
  );
  let deadlineTimer;
  const deadline = new Promise((resolve) => {
    deadlineTimer = setTimeout(() => resolve(null), timeoutMs + 1500);
  });
  try {
    const done = await Promise.race([work, deadline]);
    return (done || []).filter((r) => r.jpeg);
  } catch {
    return [];
  } finally {
    clearTimeout(deadlineTimer);
  }
}
