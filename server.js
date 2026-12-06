import express from "express";
import axios from "axios";
import crypto from "crypto";
import dotenv from "dotenv";
import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import twilio from "twilio";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
import {
  isMissingFieldsEmailGroupConfigured,
  isResendConfigured,
  getMissingFieldsEmailGroupRecipients,
  parseRecipients,
  sendInternalNotification,
  sendInternalNotificationWithAttachments,
  sendMissingFieldsEmailGroupNotification,
} from "./emailService.js";
import { buildWrongSiteEmail } from "./lib/wrongSiteEmail.js";
import { CATEGORY_KEYWORDS } from "./categoryKeywords.js";
import { CATEGORY_KEYWORDS_FURNITURE, CATEGORY_KEYWORDS_FURNITURE_WEAK } from "./categoryKeywordsFurniture.js";
import { detectBrandFromProduct } from "./brand.js";
import { detectBrandFromProductFurniture } from "./brandFurniture.js";
import {
  classifyWithLLM,
  productLooksLikeBookFilmOrMedia,
  productLooksLikeFineArtWallDecor,
  productLooksLikeFootwearLuxury,
  productLooksLikeFurnitureCaseGoods,
  productLooksLikeFurnitureHomeBox,
  productLooksLikeFurnitureHomeGlassware,
  productLooksLikeLightingFixture,
  productIsWearableJewelryPendant,
  mirroredCaseGoodsVersusBagWearableConflict,
  verticalHardSignalAmbiguity,
} from "./llmVerticalClassifier.js";
import { classifyCategoryWithLLM } from "./llmCategoryClassifier.js";
import {
  createConsignmentCorsMiddleware,
  isAllowedConsignmentOrigin,
} from "./lib/consignmentCors.js";
import { parseSetCountFromTitle, parseDimsFromTitle, parseDimsFromDescription } from "./lib/freightPalletize.js";
import {
  stripNoLongerAvailableSuffix,
  listingLooksSold,
  absoluteHttpsImageUrl,
} from "./lib/listingTitleDisplay.js";
import {
  extractListingLookupQuery,
  listingSkuSkipsTitleFallback,
  normalizeListingSkuKey,
  pickListingSkuMatch,
  shopifySkuSearchQueries,
  storedListingSkuMatchRank,
} from "./lib/listingLookupQuery.js";
import {
  chooseCmsItemForShopifyProduct,
  readCmsShopifyProductId,
} from "./lib/cmsIdentity.js";
import {
  LISTING_SKU_STORE_FILENAME,
  createListingSkuStore,
  listingFromStoredSkuRecord,
} from "./lib/listingSkuStore.js";
import consignmentRouter from "./routes/consignmentSubmission.js";
import freightQuoteRouter from "./routes/freightQuote.js";
import { recoverStaleConsignmentIntakes } from "./lib/consignmentIntakeRecovery.js";
import { registerSocialCaptionRoute } from "./socialCaption.js";
import {
  productLooksLikeFurnitureTrap,
  productLooksLikeFurnitureHomeTrunk,
  productLooksLikeHomeDecorTray,
  productTitleLooksLikeWearableJewelry,
  hasStrongLuxurySignalsInTitle,
} from "./vertical.js";
import { isBeltProduct, productLooksLikeHolidayHomeDecor as holidayHomeDecorFromText } from "./beltProduct.js";
import {
  ECOMMERCE_TAG_PREFIX,
  ECOMMERCE_VERTICAL_TAG_FURNITURE,
  ECOMMERCE_VERTICAL_TAG_LUXURY,
  ecommerceTagsAuthorizeVerticalChange,
  getEcommerceClassificationFromTags,
  getEcommerceVerticalOverrideFromTags,
  isEcommerceVerticalOnlyTag,
  productHasLuxuryEcommerceTag,
} from "./ecommerceTags.js";
import {
  ensureIntakeImagesForFullName,
  ensureShopifyProductHasIntakeImages,
  formatShopifyDimsLine,
  handleIntakeImagesReorder,
  handleIntakeListingUpdate,
  handleIntakePhotoAdded,
  intakeShopifyImagesConfigured,
  intakeShopifyImagesEnabled,
  markIntakeShopifyProductUnlinked,
  mergeQueuedSyncOptions,
  mirrorShopifyProductToIntake,
  mirrorShopifyProductToIntakeCoalesced,
  ownWriteSyncSkipsGalleryCheck,
  intakeImagesReadyForChannelSync,
  setGalleryRetryHandler,
  planManualShopifyLink,
  fetchShopifyProductsByExactTitle,
  resolveStampImageCount,
  publishShopifyProductIfDraft,
  shopifyListingPublishStatus,
  shopifyStatusUnlinks,
  SHOPIFY_WEBHOOK_COALESCE_CEILING_MS,
  stripListingDimJunk,
  skuRemoteImageUrls,
  skuFieldDataWithReadyImages,
  shopifyCdnImageIsReady,
} from "./lib/shopifyIntakeImages.js";
import { runWithShopifyPriority } from "./lib/shopifyThrottle.js";

dotenv.config();

/* ======================================================
   DUPLICATE PLACEMENT — Email alert (Resend)
   Env: RESEND_API_KEY, FROM_EMAIL, INTERNAL_NOTIFY_EMAIL (comma-separated)
   Legacy Gmail (no longer used for send): GMAIL_SMTP_USER, GMAIL_SMTP_PASSWORD, REPORT_EMAIL_TO
====================================================== */
/** @param {Set<string>} [duplicateEmailSentFor] - Per-run dedupe: only one email per shopifyProductId per run. We also persist sent IDs so we never send again for the same item unless a significant change happens. */
async function sendDuplicatePlacementEmail(conflictLog, duplicateEmailSentFor) {
  const {
    productTitle,
    shopifyProductId,
    previousVertical,
    detectedVertical,
    webflowItemIdRemoved,
    webflowIdArchived,
    force,
  } = conflictLog;
  const removedId = webflowItemIdRemoved || webflowIdArchived;
  const id = String(shopifyProductId ?? "");
  if (!force && duplicateEmailSentFor && duplicateEmailSentFor.has(id)) {
    webflowLog("info", { event: "duplicate_placement.email_skipped", reason: "already_sent_this_run", shopifyProductId: id });
    return;
  }
  const sentPreviously = loadDuplicatePlacementSentIds();
  if (!force && sentPreviously.has(id)) {
    webflowLog("info", { event: "duplicate_placement.email_skipped", reason: "already_sent_previous_run", shopifyProductId: id });
    return;
  }
  if (!isResendConfigured()) {
    webflowLog("warn", {
      event: "duplicate_placement.email_skipped",
      reason: "missing_env",
      INTERNAL_NOTIFY_EMAIL: !!process.env.INTERNAL_NOTIFY_EMAIL,
      FROM_EMAIL: !!process.env.FROM_EMAIL,
      RESEND_API_KEY: !!process.env.RESEND_API_KEY,
    });
    return;
  }
  const recipients = parseRecipients(process.env.INTERNAL_NOTIFY_EMAIL);
  const email = buildWrongSiteEmail({
    productTitle,
    shopifyProductId,
    previousVertical,
    detectedVertical,
    removedId,
  });

  try {
    if (email.attachments?.length) {
      await sendInternalNotificationWithAttachments({
        subject: email.subject,
        text: email.text,
        html: email.html,
        attachments: email.attachments,
      });
    } else {
      await sendInternalNotification({
        subject: email.subject,
        text: email.text,
        html: email.html,
      });
    }
    webflowLog("info", {
      event: "duplicate_placement.email_sent",
      to: recipients,
      shopifyProductId,
      hasTaxonomyImage: Boolean(email.attachments?.length),
    });
    if (duplicateEmailSentFor) duplicateEmailSentFor.add(id);
    saveDuplicatePlacementSentId(id);
  } catch (err) {
    webflowLog("error", { event: "duplicate_placement.email_failed", shopifyProductId, message: err.message });
  }
}

function shopifyWriteFailureEmailText(err) {
  const status = err?.response?.status;
  const url = err?.config?.url;
  const method = String(err?.config?.method || "").toUpperCase();
  let responseBody = err?.response?.data;
  if (typeof responseBody !== "string") {
    try {
      responseBody = JSON.stringify(responseBody);
    } catch {
      responseBody = String(responseBody ?? "");
    }
  }
  return {
    status: status ?? null,
    url: url || null,
    method: method || null,
    message: String(err?.message || "Unknown error"),
    responseBody: String(responseBody || "").slice(0, 4000),
  };
}

/** Email when Shopify write retries are exhausted; same Resend setup as duplicate-placement alerts. */
async function sendShopifyWriteFailureEmail(detail, perRunDedupeSet) {
  const productId = String(detail?.shopifyProductId ?? "");
  const op = String(detail?.op ?? "shopify_write");
  const dedupeKey = `${productId}:${op}`;
  if (perRunDedupeSet?.has(dedupeKey)) return;

  if (!isResendConfigured()) {
    webflowLog("warn", { event: "shopify_write.email_skipped", reason: "missing_env", shopifyProductId: productId || null, op });
    return;
  }

  const recipients = parseRecipients(process.env.INTERNAL_NOTIFY_EMAIL);
  const body = [
    "Shopify write failed after automatic retries.",
    "",
    `Operation: ${op}`,
    `Shopify product ID: ${productId || "n/a"}`,
    detail?.productTitle ? `Product title: ${detail.productTitle}` : "",
    detail?.vertical ? `Vertical: ${detail.vertical}` : "",
    detail?.attempts ? `Attempts: ${detail.attempts}` : "",
    detail?.status != null ? `HTTP status: ${detail.status}` : "",
    detail?.method ? `HTTP method: ${detail.method}` : "",
    detail?.url ? `URL: ${detail.url}` : "",
    "",
    "Error message:",
    detail?.message || "(none)",
    "",
    "Response body (truncated):",
    detail?.responseBody || "(none)",
    "",
    "This product continued through sync, but Shopify write did not complete.",
    "- Lost & Found Webflow Sync",
  ]
    .filter(Boolean)
    .join("\n");

  try {
    await sendInternalNotification({
      subject: `[Backend / Webflow sync] Shopify write failed after retries - ${productId || "unknown product"}`,
      text: body,
    });
    if (perRunDedupeSet) perRunDedupeSet.add(dedupeKey);
    webflowLog("info", { event: "shopify_write.email_sent", shopifyProductId: productId || null, op, to: recipients });
  } catch (err) {
    webflowLog("error", { event: "shopify_write.email_failed", shopifyProductId: productId || null, op, message: err.message });
  }
}

/* ======================================================
   [WEBFLOW] CENTRALIZED LOGGING — Single-line JSON, timestamp, optional requestId/elapsedMs
   LOG_LEVEL: "error" | "warn" | "info" — defaults to "info". "error" cuts most I/O to speed up frequent syncs.
====================================================== */
const LOG_LEVEL = (process.env.LOG_LEVEL || "info").toLowerCase();
const LOG_ERROR = LOG_LEVEL === "error" || LOG_LEVEL === "warn" || LOG_LEVEL === "info";
const LOG_WARN = LOG_LEVEL === "warn" || LOG_LEVEL === "info";
const LOG_INFO = LOG_LEVEL === "info";
const LOG_REQUESTS = LOG_INFO; // skip per-request logs unless info
// Default strict: do not touch Webflow when Shopify snapshot is unchanged.
const WEBFLOW_STRICT_NOOP_UPDATES = process.env.WEBFLOW_STRICT_NOOP_UPDATES !== "false";

let syncRequestId = null;
let syncStartTime = null;

/** Background sync-all job state (for cron / long runs — HTTP returns 202 immediately). */
const syncAllJobState = {
  running: false,
  jobId: null,
  startedAt: null,
  finishedAt: null,
  result: null,
  error: null,
};
let googleMerchantAccessTokenCache = { token: null, expiresAtMs: 0 };
const googleListingUrlValidationCache = new Map();
const GOOGLE_LISTING_URL_CACHE_OK_TTL_MS = Math.max(
  30_000,
  parseInt(process.env.GOOGLE_LISTING_URL_CACHE_OK_TTL_MS || "600000", 10) || 600000
);
const GOOGLE_LISTING_URL_CACHE_FAIL_TTL_MS = Math.max(
  5_000,
  parseInt(process.env.GOOGLE_LISTING_URL_CACHE_FAIL_TTL_MS || "30000", 10) || 30000
);

function googleMerchantEnabled() {
  const v = String(process.env.GOOGLE_MERCHANT_ENABLED || "").trim().toLowerCase();
  // Explicit off always wins.
  if (v === "0" || v === "false" || v === "no" || v === "off") return false;
  if (v === "1" || v === "true" || v === "yes" || v === "on") return true;
  // If the flag is unset/empty but credentials exist, treat as enabled so deploys
  // don't silently stop pushing to Google.
  const merchantId = String(process.env.GOOGLE_MERCHANT_ID || "").trim();
  const rawJson =
    process.env.GOOGLE_MERCHANT_SERVICE_ACCOUNT_JSON ||
    process.env.GOOGLE_SERVICE_ACCOUNT_JSON ||
    "";
  let hasJsonCreds = false;
  if (rawJson && String(rawJson).trim()) {
    try {
      const svc = JSON.parse(rawJson);
      hasJsonCreds = !!(svc?.client_email && svc?.private_key);
    } catch {
      hasJsonCreds = false;
    }
  }
  const clientEmail = String(
    process.env.GOOGLE_MERCHANT_SERVICE_ACCOUNT_EMAIL ||
      process.env.GOOGLE_SERVICE_ACCOUNT_EMAIL ||
      ""
  ).trim();
  const privateKey = String(
    process.env.GOOGLE_MERCHANT_SERVICE_ACCOUNT_PRIVATE_KEY ||
      process.env.GOOGLE_SERVICE_ACCOUNT_PRIVATE_KEY ||
      ""
  ).trim();
  return !!(merchantId && (hasJsonCreds || (clientEmail && privateKey)));
}

function getGoogleMerchantConfig() {
  const merchantId = String(process.env.GOOGLE_MERCHANT_ID || "").trim();
  const rawJson =
    process.env.GOOGLE_MERCHANT_SERVICE_ACCOUNT_JSON ||
    process.env.GOOGLE_SERVICE_ACCOUNT_JSON ||
    "";
  let svc = null;
  if (rawJson && rawJson.trim()) {
    try {
      svc = JSON.parse(rawJson);
    } catch {
      svc = null;
    }
  }
  const clientEmail = String(
    process.env.GOOGLE_MERCHANT_SERVICE_ACCOUNT_EMAIL ||
      process.env.GOOGLE_SERVICE_ACCOUNT_EMAIL ||
      svc?.client_email ||
      ""
  ).trim();
  const privateKeyRaw =
    process.env.GOOGLE_MERCHANT_SERVICE_ACCOUNT_PRIVATE_KEY ||
    process.env.GOOGLE_SERVICE_ACCOUNT_PRIVATE_KEY ||
    svc?.private_key ||
    "";
  const privateKey = String(privateKeyRaw || "").replace(/\\n/g, "\n").trim();
  const dataSourceRaw = String(process.env.GOOGLE_MERCHANT_DATA_SOURCE || "").trim();
  let dataSource = "";
  if (dataSourceRaw) {
    if (dataSourceRaw.startsWith("accounts/")) {
      dataSource = dataSourceRaw;
    } else if (merchantId) {
      dataSource = `accounts/${merchantId}/dataSources/${dataSourceRaw}`;
    } else {
      dataSource = dataSourceRaw;
    }
  }
  // "merchant" (default) = Merchant API products/v1; "content" = legacy Content API v2.1 rollback.
  const apiMode =
    String(process.env.GOOGLE_MERCHANT_API || "merchant").trim().toLowerCase() === "content"
      ? "content"
      : "merchant";
  return { merchantId, clientEmail, privateKey, dataSource, apiMode };
}

function toBase64Url(jsonObj) {
  return Buffer.from(JSON.stringify(jsonObj), "utf8")
    .toString("base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/g, "");
}

async function getGoogleMerchantAccessToken() {
  const cfg = getGoogleMerchantConfig();
  if (!cfg.merchantId || !cfg.clientEmail || !cfg.privateKey) return null;
  const now = Date.now();
  if (
    googleMerchantAccessTokenCache.token &&
    googleMerchantAccessTokenCache.expiresAtMs > now + 60 * 1000
  ) {
    return googleMerchantAccessTokenCache.token;
  }
  const iat = Math.floor(now / 1000);
  const exp = iat + 3600;
  const header = { alg: "RS256", typ: "JWT" };
  const claims = {
    iss: cfg.clientEmail,
    scope: "https://www.googleapis.com/auth/content",
    aud: "https://oauth2.googleapis.com/token",
    iat,
    exp,
  };
  const signingInput = `${toBase64Url(header)}.${toBase64Url(claims)}`;
  const signer = crypto.createSign("RSA-SHA256");
  signer.update(signingInput);
  signer.end();
  const signature = signer
    .sign(cfg.privateKey, "base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/g, "");
  const assertion = `${signingInput}.${signature}`;
  const body = new URLSearchParams({
    grant_type: "urn:ietf:params:oauth:grant-type:jwt-bearer",
    assertion,
  }).toString();
  const resp = await axios.post("https://oauth2.googleapis.com/token", body, {
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    timeout: 30000,
  });
  const accessToken = resp.data?.access_token;
  const expiresIn = Number(resp.data?.expires_in || 3600);
  if (!accessToken) return null;
  googleMerchantAccessTokenCache = {
    token: accessToken,
    expiresAtMs: Date.now() + Math.max(300, expiresIn - 60) * 1000,
  };
  return accessToken;
}

function webflowLog(level, payload) {
  if (level === "error" && !LOG_ERROR) return;
  if (level === "warn" && !LOG_WARN) return;
  if (level === "info" && !LOG_INFO) return;
  const base = {
    ts: new Date().toISOString(),
    level,
    ...(syncRequestId != null && { requestId: syncRequestId }),
    ...(syncStartTime != null && { elapsedMs: Date.now() - syncStartTime }),
    ...(typeof payload === "object" && payload !== null ? payload : { message: String(payload) }),
  };
  const msg = JSON.stringify(base);
  if (level === "warn") console.warn(msg);
  else if (level === "error") console.error(msg);
  else console.log(msg);
}

function webflowRequestLog(method, url, body) {
  if (!LOG_REQUESTS) return;
  // avoid logging full request body — it can be huge and slows down sync
  webflowLog("info", { event: "request", method, url });
}

function webflowFailureLog(method, url, status, responseBody, requestBody) {
  if (!LOG_ERROR) return;
  const truncate = (o, max = 500) => {
    if (o == null) return null;
    const s = typeof o === "string" ? o : JSON.stringify(o);
    return s.length <= max ? s : s.slice(0, max) + "...";
  };
  webflowLog("error", {
    event: "failure",
    method,
    url,
    status,
    responseBody: truncate(responseBody),
    requestBody: truncate(requestBody),
  });
}

// Axios interceptors: only for api.webflow.com
const WEBFLOW_ORIGIN = "https://api.webflow.com";
const WEBFLOW_MIN_DELAY_MS = Math.max(500, parseInt(process.env.WEBFLOW_MIN_DELAY_MS || "1000", 10)); // ~60 req/min; use 600 for CMS (120/min)
const WEBFLOW_429_MAX_RETRIES = Math.min(5, Math.max(1, parseInt(process.env.WEBFLOW_429_MAX_RETRIES || "3", 10)));

let lastWebflowRequestTime = 0;
/** Serialize spacing so concurrent syncs cannot bypass WEBFLOW_MIN_DELAY_MS. */
let webflowRequestChain = Promise.resolve();

axios.interceptors.request.use(async (config) => {
  if (!config.url || !String(config.url).startsWith(WEBFLOW_ORIGIN)) return config;
  const waitTurn = webflowRequestChain.then(async () => {
    const now = Date.now();
    const elapsed = now - lastWebflowRequestTime;
    if (elapsed < WEBFLOW_MIN_DELAY_MS) {
      await new Promise((r) => setTimeout(r, WEBFLOW_MIN_DELAY_MS - elapsed));
    }
    lastWebflowRequestTime = Date.now();
  });
  webflowRequestChain = waitTurn.catch(() => {});
  await waitTurn;
  if (LOG_REQUESTS) {
    webflowRequestLog(config.method?.toUpperCase() ?? "GET", config.url, config.data);
  }
  return config;
});
axios.interceptors.response.use(
  (response) => response,
  async (err) => {
    const config = err.config;
    const url = config?.url;
    if (!url || !String(url).startsWith(WEBFLOW_ORIGIN)) return Promise.reject(err);

    const status = err.response?.status;
    const retryCount = config.__webflowRetryCount ?? 0;

    if (status === 429 && retryCount < WEBFLOW_429_MAX_RETRIES) {
      const retryAfter = err.response?.headers?.["retry-after"];
      const waitSec = retryAfter != null ? parseInt(String(retryAfter), 10) : 60;
      const waitMs = Math.min(120000, Math.max(5000, (Number.isNaN(waitSec) ? 60 : waitSec) * 1000));
      webflowLog("warn", {
        event: "webflow.429_retry",
        url: config.url,
        retryCount: retryCount + 1,
        maxRetries: WEBFLOW_429_MAX_RETRIES,
        waitMs,
        retryAfter: retryAfter ?? "default 60s",
      });
      await new Promise((r) => setTimeout(r, waitMs));
      config.__webflowRetryCount = retryCount + 1;
      return axios(config);
    }

    webflowFailureLog(
      config?.method?.toUpperCase() ?? "?",
      url,
      status,
      err.response?.data,
      config?.data
    );
    return Promise.reject(err);
  }
);

/* ======================================================
   DUAL-PIPELINE: WEBFLOW ENV CONFIG
   Luxury = existing. Furniture = new env vars.
====================================================== */
function resaleEnv(primary, legacy) {
  const v = process.env[primary];
  if (v != null && String(v).trim() !== "") return String(v).trim();
  if (legacy) {
    const alt = process.env[legacy];
    if (alt != null && String(alt).trim() !== "") return String(alt).trim();
  }
  return undefined;
}

function getWebflowConfig(vertical) {
  if (vertical === "furniture") {
    return {
      collectionId: resaleEnv("RESALE_Products_Collection_ID", "WEBFLOW_RESALE_COLLECTION_ID"),
      skuCollectionId: resaleEnv("RESALE_SKUs_Collection_ID", "WEBFLOW_RESALE_SKUS_COLLECTION_ID"),
      token: resaleEnv("RESALE_TOKEN", "WEBFLOW_RESALE_TOKEN"),
      siteId: resaleEnv("RESALE_WEBFLOW_SITE_ID", "WEBFLOW_RESALE_SITE_ID"),
    };
  }
  return {
    collectionId: process.env.WEBFLOW_COLLECTION_ID,
    skuCollectionId: null,
    token: process.env.WEBFLOW_TOKEN,
    siteId: null,
  };
}

/** Webflow Ecommerce [Products] rejects POST /collections/.../items (403). Use /sites/.../products when resale siteId is set. */
function furnitureUsesEcommerceApi(config) {
  if (process.env.FURNITURE_USE_ECOMMERCE_API === "0") return false;
  return !!(config?.siteId && config?.token);
}

function furnitureUsesCmsProducts(config) {
  return !!(config?.collectionId && config?.token) && !furnitureUsesEcommerceApi(config);
}

function cmsItemIndexForConfig(config) {
  const lux = getWebflowConfig("luxury");
  const furn = getWebflowConfig("furniture");
  if (config?.collectionId && lux?.collectionId && String(config.collectionId) === String(lux.collectionId)) {
    return luxuryItemIndex;
  }
  if (config?.collectionId && furn?.collectionId && String(config.collectionId) === String(furn.collectionId)) {
    return furnitureProductIndex;
  }
  return null;
}

function indexedItemsForShopifyId(index, shopifyProductId) {
  const id = String(shopifyProductId || "").trim();
  if (!index || !id) return [];
  const all = index.byShopifyIdAll?.get(id);
  if (Array.isArray(all) && all.length) return all.filter((item) => item?.id);
  const one = index.byShopifyId?.get(id);
  return one?.id ? [one] : [];
}

/** Keep every CMS row for a Shopify product id. One id still resolves to one survivor. */
function rememberIndexedShopifyProduct(index, shopifyProductId, item, preferredName = null) {
  const id = String(shopifyProductId || "").trim();
  if (!index?.byShopifyId || !id || !item?.id) return;
  if (!index.byShopifyIdAll) index.byShopifyIdAll = new Map();
  const list = index.byShopifyIdAll.get(id) || [];
  const at = list.findIndex((row) => row?.id === item.id);
  if (at >= 0) list[at] = item;
  else list.push(item);
  index.byShopifyIdAll.set(id, list);
  const choice = chooseCmsItemForShopifyProduct(list, id, { preferredName });
  if (choice.item) index.byShopifyId.set(id, choice.item);
}

function forgetIndexedShopifyProduct(index, shopifyProductId, webflowItemId) {
  const id = String(shopifyProductId || "").trim();
  if (!index || !id) return;
  const list = (index.byShopifyIdAll?.get(id) || []).filter((row) => row?.id && row.id !== webflowItemId);
  if (index.byShopifyIdAll) {
    if (list.length) index.byShopifyIdAll.set(id, list);
    else index.byShopifyIdAll.delete(id);
  }
  if (!list.length) {
    index.byShopifyId?.delete(id);
    return;
  }
  const choice = chooseCmsItemForShopifyProduct(list, id);
  if (choice.item) index.byShopifyId.set(id, choice.item);
}

function registerCmsItemInRunIndex(config, item) {
  const idx = cmsItemIndexForConfig(config);
  if (!item?.id || !idx) return;
  const fd = item.fieldData || {};
  const wfId = fd["shopify-product-id"] ? String(fd["shopify-product-id"]) : null;
  const wfUrl = fd["shopify-url"] ? String(fd["shopify-url"]).trim() : null;
  const wfSlug = (fd.slug || fd["shopify-slug-2"]) ? String(fd.slug || fd["shopify-slug-2"]).trim() : null;
  if (wfId) rememberIndexedShopifyProduct(idx, wfId, item, fd.name);
  if (wfUrl && idx.byUrl) idx.byUrl.set(wfUrl, item);
  if (wfSlug) idx.bySlug.set(wfSlug, item);
  const nameKey = normalizeProductNameForIndex(fd.name);
  if (nameKey && idx.byName) idx.byName.set(nameKey, item);
}

/** Keep warm furniture ecommerce index in sync after creates (avoids duplicate create races). */
function registerFurnitureEcommerceProductInIndex(product, skus = []) {
  if (!product?.id || !furnitureProductIndex?.byShopifyId) return;
  const fd = product.fieldData || {};
  const entry = { ...product, skus: Array.isArray(skus) ? skus : [] };
  const wfId = fd["shopify-product-id"] ? String(fd["shopify-product-id"]) : null;
  const wfSlug = (fd.slug || fd["shopify-slug-2"]) ? String(fd.slug || fd["shopify-slug-2"]).trim() : null;
  if (wfId) rememberIndexedShopifyProduct(furnitureProductIndex, wfId, entry, fd.name ?? product.name);
  if (wfSlug && furnitureProductIndex.bySlug) furnitureProductIndex.bySlug.set(wfSlug, entry);
  const nameKey = normalizeProductNameForIndex(fd.name ?? product.name);
  if (nameKey && furnitureProductIndex.byName && !furnitureProductIndex.byName.has(nameKey)) {
    furnitureProductIndex.byName.set(nameKey, entry);
  }
  if (!furnitureProductIndex.bySku) furnitureProductIndex.bySku = new Map();
  rememberCatalogSkus(furnitureProductIndex.bySku, entry);
}

async function findExistingFurnitureItem(shopifyProductId, shopifyUrl, slug, config, productNameForFallback = null, options = {}) {
  if (furnitureUsesEcommerceApi(config)) {
    return findExistingWebflowEcommerceProduct(shopifyProductId, slug, config, productNameForFallback, options);
  }
  if (!furnitureUsesCmsProducts(config)) return null;
  return findExistingWebflowItem(shopifyProductId, shopifyUrl, slug, config, options);
}

async function removeFurnitureWebflowItem(config, itemId) {
  if (!config?.token || !itemId) return;
  if (furnitureUsesEcommerceApi(config)) {
    await deleteWebflowEcommerceProduct(config.siteId, itemId, config.token);
    return;
  }
  if (config.collectionId) {
    await deleteWebflowCollectionItem(config.collectionId, itemId, config.token);
  }
}

function cmsIdentitySummary(item) {
  const fd = item?.fieldData || {};
  const skuPrice = webflowSkuMoneyFieldToCents(item?.skus?.[0]?.fieldData?.price);
  return {
    id: item?.id || null,
    name: fd.name || item?.name || "",
    slug: String(fd.slug || fd["shopify-slug-2"] || "").trim(),
    shopifyProductId: readCmsShopifyProductId(item),
    priceCents: skuPrice,
    createdOn: item?.createdOn || null,
    lastPublished: item?.lastPublished || null,
    isArchived: item?.isArchived === true,
  };
}

/**
 * Read every CMS/ecommerce row for one Shopify product id.
 * Delete extras only after a live GET confirms that same id. Never deletes a different product.
 */
async function collapseDuplicateItemsForShopifyProduct({
  config,
  vertical,
  shopifyProductId,
  preferredName = null,
  forceScan = false,
  dryRun = true,
  shopifyPrice = null,
  slug = null,
} = {}) {
  const want = String(shopifyProductId || "").trim();
  if (!want || !config?.token) {
    return { kept: null, removed: [], items: [] };
  }
  const index = vertical === "luxury" ? luxuryItemIndex : furnitureProductIndex;
  let rows = indexedItemsForShopifyId(index, want);
  if (forceScan) {
    if (vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
      const scanned = await scanEcommerceCatalogForShopifyProductId(config, want, slug || null);
      rows = scanned.matches || [];
      for (const sibling of scanned.slugSiblings || []) {
        if (sibling?.id && !rows.some((row) => row.id === sibling.id)) rows.push(sibling);
      }
    } else if (config.collectionId) {
      await scanCmsCollectionForShopifyProductId(config, want);
      rows = indexedItemsForShopifyId(cmsItemIndexForConfig(config), want);
    }
  }
  const confirmed = [];
  const skipped = [];
  const seen = new Set();
  for (const row of rows) {
    if (!row?.id || seen.has(row.id)) continue;
    seen.add(row.id);
    let live = null;
    if (vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
      live = await getWebflowEcommerceProductById(config.siteId, row.id, config.token);
    } else {
      live = await getWebflowItemById(row.id, config);
    }
    if (!live) continue;
    if (readCmsShopifyProductId(live) === want) confirmed.push(live);
    else skipped.push(cmsIdentitySummary(live));
  }
  const choice = chooseCmsItemForShopifyProduct(confirmed, want, { preferredName });
  const removed = [];
  if (!dryRun && choice.item && choice.extras.length) {
    for (const extra of choice.extras) {
      if (!extra?.id || extra.id === choice.item.id) continue;
      if (readCmsShopifyProductId(extra) !== want) continue;
      if (vertical === "furniture") await removeFurnitureWebflowItem(config, extra.id);
      else if (config.collectionId) await deleteWebflowCollectionItem(config.collectionId, extra.id, config.token);
      forgetIndexedShopifyProduct(index, want, extra.id);
      removed.push(extra.id);
      webflowLog("info", {
        event: "cms_identity.removed_duplicate",
        shopifyProductId: want,
        kept: choice.item.id,
        removed: extra.id,
        vertical,
      });
    }
  }
  let priceAligned = false;
  const dollars = parseFloat(shopifyPrice);
  const wantCents = Number.isFinite(dollars) ? Math.round(dollars * 100) : null;
  if (!dryRun && choice.item && wantCents != null && vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
    const have = webflowSkuMoneyFieldToCents(choice.item.skus?.[0]?.fieldData?.price);
    const sku = choice.item.skus?.[0];
    if (sku?.id && have != null && have !== wantCents) {
      const fd = sanitizeSkuNumericFields({
        ...(sku.fieldData || {}),
        price: { value: wantCents, unit: "USD" },
      });
      await axios.patch(
        `https://api.webflow.com/v2/sites/${config.siteId}/products/${choice.item.id}/skus/${sku.id}`,
        { sku: { fieldData: fd } },
        {
          headers: { Authorization: `Bearer ${config.token}`, "Content-Type": "application/json" },
        }
      );
      priceAligned = true;
      webflowLog("info", {
        event: "cms_identity.price_aligned_to_shopify",
        shopifyProductId: want,
        kept: choice.item.id,
        fromCents: have,
        toCents: wantCents,
      });
    }
  }
  return {
    kept: choice.item?.id || null,
    removed,
    priceAligned,
    items: confirmed.map(cmsIdentitySummary),
    skipped,
  };
}

const app = express();

app.use(createConsignmentCorsMiddleware());

app.use("/brand", express.static(path.join(__dirname, "public", "brand"), {
  maxAge: "7d",
  fallthrough: true,
}));

// Freight calculator Webflow embeds (HTML/CSS hosted here to stay under Webflow char limits).
app.use(
  "/embeds",
  (req, res, next) => {
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Access-Control-Allow-Methods", "GET, OPTIONS");
    res.setHeader("Cross-Origin-Resource-Policy", "cross-origin");
    if (req.method === "OPTIONS") return res.sendStatus(204);
    next();
  },
  express.static(path.join(__dirname, "public", "embeds"), {
    maxAge: "5m",
    fallthrough: true,
  })
);

app.use("/api", consignmentRouter);
app.use("/api", freightQuoteRouter);
app.use(
  express.json({
    limit: "15mb",
    verify: (req, res, buf) => {
      req.rawBody = buf;
    },
  })
);

/**
 * When SHOPIFY_WEBHOOK_SECRET is set (Custom app → API secret key), enforces Shopify HMAC.
 * If unset, requests are accepted and a warn is logged — fine for first-time wiring; set the secret for production.
 */
function verifyShopifyHmac(req, res, next) {
  const secret = process.env.SHOPIFY_WEBHOOK_SECRET?.trim();
  if (!secret) {
    webflowLog("warn", {
      event: "shopify.webhook.hmac_skipped",
      path: req.path,
      message: "Set SHOPIFY_WEBHOOK_SECRET to enforce verification",
    });
    return next();
  }
  const hmacHeader = req.get("X-Shopify-Hmac-Sha256");
  const raw = req.rawBody;
  if (!raw || !Buffer.isBuffer(raw)) {
    webflowLog("error", { event: "shopify.webhook.bad_body", path: req.path });
    return res.status(400).send("Bad request");
  }
  if (!hmacHeader) {
    return res.status(401).send("Unauthorized");
  }
  const digest = crypto.createHmac("sha256", secret).update(raw).digest("base64");
  const a = Buffer.from(digest, "utf8");
  const b = Buffer.from(String(hmacHeader), "utf8");
  if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) {
    webflowLog("warn", { event: "shopify.webhook.hmac_invalid", path: req.path });
    return res.status(401).send("Unauthorized");
  }
  next();
}

/* ======================================================
   SHOPIFY ORDER WEBHOOK — Twilio SMS to all 3 team numbers
   Env: TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN, TWILIO_PHONE
====================================================== */
const twilioClient =
  process.env.TWILIO_ACCOUNT_SID && process.env.TWILIO_AUTH_TOKEN
    ? twilio(process.env.TWILIO_ACCOUNT_SID, process.env.TWILIO_AUTH_TOKEN)
    : null;

const teamNumbers = ["+14807727004", "+14802098133", "+14807726962"];

app.post("/shopify/order", async (req, res) => {
  res.status(200).send("Webhook received");

  const order = req.body;
  if (!order || typeof order !== "object") return;

  // From Shopify Order webhook payload (see https://shopify.dev/docs/api/admin-rest/latest/resources/order)
  const orderName = order.name ?? "";
  const totalPrice = order.total_price ?? "";
  const contactEmail = order.email ?? order.contact_email ?? order.customer?.email ?? "";
  const firstName = order.customer?.first_name ?? order.shipping_address?.first_name ?? "";
  const lastName = order.customer?.last_name ?? order.shipping_address?.last_name ?? "";
  const lineItems = order.line_items ?? [];
  const firstItem = lineItems[0];
  const firstItemTitle = firstItem?.title ?? "(no item)";
  const firstItemSku = firstItem?.sku ?? "";
  const itemLine = firstItemSku ? `${firstItemTitle} (SKU: ${firstItemSku})` : firstItemTitle;
  const moreItems = lineItems.length > 1 ? ` +${lineItems.length - 1} more — see email` : "";
  const shippingAddr = order.shipping_address;
  const shippingLine = shippingAddr
    ? [shippingAddr.address1, shippingAddr.city, shippingAddr.province_code || shippingAddr.province, shippingAddr.zip].filter(Boolean).join(", ")
    : "";
  const sourceName = order.source_name ?? "";

  const message = [
    "NEW ONLINE ORDER",
    "",
    `Order: ${orderName}`,
    `Items: ${itemLine}${moreItems}`,
    `Customer: ${[firstName, lastName].filter(Boolean).join(" ").trim() || "(see email)"}`,
    `Email: ${contactEmail || "—"}`,
    shippingLine ? `Ship to: ${shippingLine}` : "",
    `Total: $${totalPrice}`,
    sourceName ? `Channel: ${sourceName}` : "",
    "",
    "Review Shopify and the Flow email for full details (shipping type, pickup vs ship, etc.). Confirm requirements and process ASAP.",
    "",
    "Validate customer ID and legitimacy before releasing. Do not ship or release until validation is complete. Questions: Jill 480-209-8133",
  ]
    .filter(Boolean)
    .join("\n");

  // Online sale should trigger immediate product re-sync (inventory/sold state + Google availability),
  // not only rely on later POS/inventory sweeps.
  const orderedProductIds = [...new Set(
    lineItems
      .map((li) => (li?.product_id != null ? String(li.product_id).trim() : ""))
      .filter(Boolean)
  )];
  for (const pid of orderedProductIds) {
    scheduleDebouncedProductWebhookSync(pid, "/shopify/order");
  }
  webflowLog("info", {
    event: "shopify.order.trigger_product_sync",
    orderName: orderName || null,
    products: orderedProductIds.length,
  });

  if (!twilioClient || !process.env.TWILIO_PHONE) {
    console.warn("Twilio not configured; order SMS not sent.", { orderName });
    return;
  }

  for (const number of teamNumbers) {
    try {
      await twilioClient.messages.create({
        body: message,
        from: process.env.TWILIO_PHONE,
        to: number,
      });
    } catch (err) {
      console.error(`Twilio SMS failed to ${number}:`, err.message);
    }
  }
});

/* ======================================================
   SHOPIFY PRODUCT WEBHOOKS — creation / update → full syncSingleProduct path (same as sync-all per SKU)
   HTTP 200 first (Shopify timeout); work continues in background.
   Debounce: Shopify sends products/create and products/update back-to-back for new SKUs; one wait collapses them
   into a single sync so we do not run two full passes (major cause of duplicate Webflow rows).
   WEBHOOK_PRODUCT_DEBOUNCE_MS: default 3500; set 0 to disable debounce.
====================================================== */
const WEBHOOK_PRODUCT_DEBOUNCE_MS = (() => {
  const raw = parseInt(process.env.WEBHOOK_PRODUCT_DEBOUNCE_MS || "2500", 10);
  const n = Number.isFinite(raw) ? raw : 2500;
  if (n <= 0) return 0;
  return Math.min(SHOPIFY_WEBHOOK_COALESCE_CEILING_MS, n);
})();
const productWebhookDebounceTimers = new Map();
/** One in-flight webhook sync per product; newer events collapse into a single follow-up. */
const productWebhookInflight = new Map(); // id -> Promise
const productWebhookPending = new Map(); // id -> { path, options }
/** Skip full webhook sync briefly after /set-categories (metafield write would otherwise re-trigger heavy sync). */
const categoryOnlyWebhookSuppress = new Map();
const CATEGORY_ONLY_WEBHOOK_SUPPRESS_MS = Math.max(
  30_000,
  parseInt(process.env.CATEGORY_ONLY_WEBHOOK_SUPPRESS_MS || "120000", 10) || 120_000
);
/** After Intake listing-update / reorder writes Shopify, suppress echo webhooks briefly. */
const INTAKE_WRITE_WEBHOOK_SUPPRESS_MS = Math.max(
  5_000,
  parseInt(process.env.INTAKE_WRITE_WEBHOOK_SUPPRESS_MS || "20000", 10) || 20_000
);
/** Quiet period after the last gallery/reorder/photo-added before one exact Shopify write (1–3s). */
const INTAKE_GALLERY_SETTLE_MS = (() => {
  const raw = parseInt(process.env.INTAKE_GALLERY_SETTLE_MS || "2000", 10);
  const n = Number.isFinite(raw) ? raw : 2000;
  return Math.min(3000, Math.max(1000, n));
})();
/** After gallery writes finish, short pause before Webflow/Google final align. */
const INTAKE_GALLERY_FINAL_ALIGN_MS = (() => {
  const raw = parseInt(process.env.INTAKE_GALLERY_FINAL_ALIGN_MS || "1200", 10);
  const n = Number.isFinite(raw) ? raw : 1200;
  return Math.min(3000, Math.max(400, n));
})();
/** Brief echo suppress during our gallery PUT — never block follow-up webhook alignment. */
const GALLERY_ECHO_WEBHOOK_SUPPRESS_MS = (() => {
  const raw = parseInt(process.env.GALLERY_ECHO_WEBHOOK_SUPPRESS_MS || "2000", 10);
  const n = Number.isFinite(raw) ? raw : 2000;
  return Math.min(3000, Math.max(800, n));
})();
const WEBHOOK_DEFER_MAX_MS = 3500;
const intakeGallerySettleTimers = new Map();
const intakeGallerySettleInflight = new Map();
const intakeGallerySettlePending = new Map();
const intakeGalleryFinalAlignTimers = new Map();
/** Webhooks deferred during echo suppress or gallery in-flight — always run, never dropped. */
const productWebhookDeferredTimers = new Map();

function suppressGalleryEchoWebhook(shopifyProductId) {
  suppressWebhookSyncForProduct(shopifyProductId, GALLERY_ECHO_WEBHOOK_SUPPRESS_MS);
}

function webhookSuppressRemainingMs(shopifyProductId) {
  const id = String(shopifyProductId ?? "").trim();
  const exp = categoryOnlyWebhookSuppress.get(id);
  if (!exp) return 0;
  return Math.max(0, exp - Date.now());
}

function intakeGalleryBusyForProduct(productId) {
  const id = String(productId || "").trim();
  if (!id) return false;
  return (
    intakeGallerySettleInflight.has(id) ||
    intakeGallerySettleTimers.has(id) ||
    intakeGalleryFinalAlignTimers.has(id)
  );
}

function scheduleDeferredWebhookProductSync(shopifyProductId, triggerPath, waitMs, reason) {
  const id = String(shopifyProductId ?? "").trim();
  if (!id) return;
  const wait = Math.max(300, Math.min(WEBHOOK_DEFER_MAX_MS, Number(waitMs) || 1500));
  const prev = productWebhookDeferredTimers.get(id);
  if (prev?.timer) clearTimeout(prev.timer);
  const pathBase = String(triggerPath || "/webhook/products/update");
  const timer = setTimeout(() => {
    productWebhookDeferredTimers.delete(id);
    webflowLog("info", {
      event: "shopify.webhook.sync_deferred_run",
      shopifyProductId: id,
      reason: reason || "deferred",
      waitMs: wait,
    });
    void runWebhookSingleProductSyncCoalesced(id, `${pathBase}+deferred_align`);
  }, wait);
  productWebhookDeferredTimers.set(id, { timer, path: pathBase, reason });
  webflowLog("info", {
    event: "shopify.webhook.sync_deferred",
    shopifyProductId: id,
    path: pathBase,
    reason: reason || "deferred",
    waitMs: wait,
  });
}

function cancelDeferredWebhookProductSync(shopifyProductId) {
  const id = String(shopifyProductId ?? "").trim();
  const row = productWebhookDeferredTimers.get(id);
  if (row?.timer) clearTimeout(row.timer);
  productWebhookDeferredTimers.delete(id);
}

function gallerySettleKey(job = {}) {
  const productId = String(job.shopifyProductId || "").trim();
  if (productId) return productId;
  const intakeItemId = String(job.intakeItemId || "").trim();
  return intakeItemId ? `item:${intakeItemId}` : "";
}

function mergeGallerySettleJob(prev, next) {
  const base = prev && typeof prev === "object" ? prev : {};
  const incoming = next && typeof next === "object" ? next : {};
  const reorderOnly = incoming.reorderOnly === true || base.reorderOnly === true;
  const paths = [...new Set([...(Array.isArray(base.paths) ? base.paths : []), incoming.path].filter(Boolean))];
  return {
    intakeItemId: incoming.intakeItemId || base.intakeItemId || null,
    shopifyProductId: String(incoming.shopifyProductId || base.shopifyProductId || "").trim() || null,
    name: incoming.name || base.name || null,
    imageUrls:
      Array.isArray(incoming.imageUrls) && incoming.imageUrls.length
        ? incoming.imageUrls
        : base.imageUrls || null,
    imageIdentities:
      Array.isArray(incoming.imageIdentities) && incoming.imageIdentities.length
        ? incoming.imageIdentities
        : base.imageIdentities || null,
    reorderOnly,
    exactGallery: reorderOnly ? false : incoming.exactGallery !== false && base.exactGallery !== false,
    syncAfter: incoming.syncAfter !== false && base.syncAfter !== false,
    paths,
  };
}

function scheduleIntakeGallerySettle(job, triggerPath) {
  const key = gallerySettleKey(job);
  if (!key) return { scheduled: false, coalesced: false };
  const prev = intakeGallerySettleTimers.get(key);
  const merged = mergeGallerySettleJob(prev?.job, { ...job, path: triggerPath });
  if (prev?.timer) clearTimeout(prev.timer);
  const timer = setTimeout(() => {
    intakeGallerySettleTimers.delete(key);
    void runIntakeGallerySettleCoalesced(key, merged);
  }, INTAKE_GALLERY_SETTLE_MS);
  intakeGallerySettleTimers.set(key, { timer, job: merged });
  webflowLog("info", {
    event: "intake_images.gallery_settle.scheduled",
    key,
    waitMs: INTAKE_GALLERY_SETTLE_MS,
    shopifyProductId: merged.shopifyProductId || null,
    intakeItemId: merged.intakeItemId || null,
    coalesced: Boolean(prev),
    path: triggerPath,
  });
  return { scheduled: true, coalesced: Boolean(prev) };
}

async function runIntakeGallerySettleCoalesced(key, job) {
  let productId = String(job.shopifyProductId || "").trim();
  if (intakeGallerySettleInflight.has(key)) {
    intakeGallerySettlePending.set(
      key,
      mergeGallerySettleJob(intakeGallerySettlePending.get(key), job)
    );
    webflowLog("info", {
      event: "intake_images.gallery_settle.coalesced",
      key,
      reason: "in_flight",
    });
    return intakeGallerySettleInflight.get(key);
  }
  const run = (async () => {
    try {
      if (productId) suppressGalleryEchoWebhook(productId);
      const result = await handleIntakeImagesReorder(
        {
          intakeItemId: job.intakeItemId,
          shopifyProductId: productId || null,
          name: job.name,
          imageUrls: job.imageUrls,
          imageIdentities: job.imageIdentities,
          reorderOnly: job.reorderOnly === true,
          exactGallery: job.reorderOnly ? false : job.exactGallery !== false,
          rebuildFromCurrent: true,
        },
        { log: (level, data) => webflowLog(level, data) }
      );
      productId = String(result?.shopifyProductId || productId || "").trim();
      if (productId) {
        suppressGalleryEchoWebhook(productId);
        scheduleIntakeGalleryFinalAlign(productId, { ...job, shopifyProductId: productId }, result);
      }
      webflowLog(result?.retry ? "warn" : "info", {
        event: result?.retry
          ? "intake_images.gallery_settle.pending"
          : "intake_images.gallery_settle.done",
        key,
        shopifyProductId: productId || null,
        intakeItemId: job.intakeItemId || null,
        status: result?.status || null,
        deleted: result?.deleted ?? null,
        uploaded: result?.uploaded ?? null,
        moved: result?.moved ?? null,
      });
      return result;
    } finally {
      intakeGallerySettleInflight.delete(key);
      const pending = intakeGallerySettlePending.get(key);
      if (pending != null) {
        intakeGallerySettlePending.delete(key);
        setTimeout(() => {
          void runIntakeGallerySettleCoalesced(key, pending);
        }, Math.min(INTAKE_GALLERY_SETTLE_MS, 1500));
      }
    }
  })();
  intakeGallerySettleInflight.set(key, run);
  return run;
}

function scheduleIntakeGalleryFinalAlign(productId, job, galleryResult = {}) {
  if (job?.syncAfter === false) return;
  const id = String(productId || "").trim();
  if (!id) return;
  const prev = intakeGalleryFinalAlignTimers.get(id);
  if (prev?.timer) clearTimeout(prev.timer);
  const delay = galleryResult?.retry
    ? Math.max(INTAKE_GALLERY_SETTLE_MS, INTAKE_GALLERY_FINAL_ALIGN_MS)
    : INTAKE_GALLERY_FINAL_ALIGN_MS;
  const timer = setTimeout(() => {
    intakeGalleryFinalAlignTimers.delete(id);
    void runIntakeGalleryFinalAlign(id, job);
  }, delay);
  intakeGalleryFinalAlignTimers.set(id, { timer, job });
  webflowLog("info", {
    event: "intake_images.gallery_final_align.scheduled",
    shopifyProductId: id,
    waitMs: delay,
    galleryRetry: Boolean(galleryResult?.retry),
  });
}

async function runIntakeGalleryFinalAlign(productId, job) {
  const id = String(productId || "").trim();
  if (!id) return;
  const log = (level, data) => webflowLog(level, data);
  webflowLog("info", {
    event: "intake_images.gallery_final_align.start",
    shopifyProductId: id,
    intakeItemId: job?.intakeItemId || null,
  });
  const verify = await handleIntakeImagesReorder(
    {
      intakeItemId: job?.intakeItemId || null,
      shopifyProductId: id,
      name: job?.name || null,
      exactGallery: true,
      reorderOnly: false,
      rebuildFromCurrent: true,
    },
    { log }
  );
  if (verify?.retry) {
    scheduleIntakeGalleryFinalAlign(id, job, verify);
    return;
  }
  const ready = intakeImagesReadyForChannelSync({ ...verify, shopifyProductId: id });
  if (!ready) {
    webflowLog("warn", {
      event: "intake_images.gallery_final_align.deferred",
      shopifyProductId: id,
      status: verify?.status || null,
      deleted: verify?.deleted ?? null,
    });
    return;
  }
  suppressGalleryEchoWebhook(id);
  cancelDeferredWebhookProductSync(id);
  const paths = Array.isArray(job?.paths) && job.paths.length ? [...new Set(job.paths)] : [];
  const pathLabel =
    paths.length > 0 ? `${paths.join("+")}+final_align` : "/intake-images/gallery-settle+final_align";
  try {
    await runWebhookSingleProductSyncCoalesced(id, pathLabel, {
      skipIntakeImageGate: ownWriteSyncSkipsGalleryCheck("gallery_reorder", verify),
    });
    webflowLog("info", {
      event: "intake_images.gallery_final_align.done",
      shopifyProductId: id,
      path: pathLabel,
      deleted: verify?.deleted ?? 0,
      uploaded: verify?.uploaded ?? 0,
    });
  } catch (err) {
    webflowLog("warn", {
      event: "intake_images.gallery_final_align.failed",
      shopifyProductId: id,
      message: err?.message || String(err),
    });
  }
}

setGalleryRetryHandler((retryJob) => {
  scheduleIntakeGallerySettle(
    {
      intakeItemId: retryJob.intakeItemId,
      shopifyProductId: retryJob.shopifyProductId,
      exactGallery: true,
      reorderOnly: false,
      syncAfter: true,
    },
    "/intake-images/gallery-retry"
  );
});

function suppressWebhookSyncForProduct(shopifyProductId, ms = CATEGORY_ONLY_WEBHOOK_SUPPRESS_MS) {
  const id = String(shopifyProductId ?? "").trim();
  if (!id) return;
  const until = Date.now() + ms;
  const prev = categoryOnlyWebhookSuppress.get(id) || 0;
  categoryOnlyWebhookSuppress.set(id, Math.max(prev, until));
}

function isWebhookSyncSuppressed(shopifyProductId) {
  const id = String(shopifyProductId ?? "").trim();
  const exp = categoryOnlyWebhookSuppress.get(id);
  if (!exp) return false;
  if (Date.now() > exp) {
    categoryOnlyWebhookSuppress.delete(id);
    return false;
  }
  return true;
}

function scheduleDebouncedProductWebhookSync(shopifyProductId, triggerPath) {
  const id = String(shopifyProductId ?? "").trim();
  if (!id) return;
  if (WEBHOOK_PRODUCT_DEBOUNCE_MS <= 0) {
    void runWebhookSingleProductSyncCoalesced(id, triggerPath);
    return;
  }
  const prev = productWebhookDebounceTimers.get(id);
  if (prev?.timer) clearTimeout(prev.timer);
  const paths = prev?.paths ? [...prev.paths, triggerPath] : [triggerPath];
  const timer = setTimeout(() => {
    productWebhookDebounceTimers.delete(id);
    const uniquePaths = [...new Set(paths)];
    const pathLabel = uniquePaths.length > 1 ? uniquePaths.join("+") : uniquePaths[0];
    webflowLog("info", {
      event: "shopify.webhook.product_debounced",
      shopifyProductId: id,
      paths: uniquePaths,
      waitMs: WEBHOOK_PRODUCT_DEBOUNCE_MS,
    });
    void runWebhookSingleProductSyncCoalesced(id, pathLabel);
  }, WEBHOOK_PRODUCT_DEBOUNCE_MS);
  productWebhookDebounceTimers.set(id, { timer, paths });
}

async function runWebhookSingleProductSyncCoalesced(shopifyProductId, triggerPath, options = {}) {
  const id = String(shopifyProductId ?? "").trim();
  if (!id) return;
  if (productWebhookInflight.has(id)) {
    const queued = productWebhookPending.get(id);
    productWebhookPending.set(id, {
      path: triggerPath,
      options: mergeQueuedSyncOptions(queued?.options, options),
    });
    webflowLog("info", {
      event: "shopify.webhook.product_coalesced",
      shopifyProductId: id,
      path: triggerPath,
      reason: "in_flight",
    });
    return productWebhookInflight.get(id);
  }
  const run = (async () => {
    try {
      await runWebhookSingleProductSync(id, triggerPath, options);
    } finally {
      productWebhookInflight.delete(id);
      const pending = productWebhookPending.get(id);
      if (pending != null) {
        productWebhookPending.delete(id);
        // Short settle then one follow-up sync with latest product state.
        setTimeout(() => {
          void runWebhookSingleProductSyncCoalesced(id, pending.path, pending.options);
        }, Math.min(WEBHOOK_PRODUCT_DEBOUNCE_MS || 1500, 1500));
      }
    }
  })();
  productWebhookInflight.set(id, run);
  return run;
}

function scheduleProductWebhookSync(req, res) {
  res.status(200).send("ok");
  const id = req.body?.id != null ? String(req.body.id) : null;
  const topic = req.get("X-Shopify-Topic") ?? "";
  const shop = req.get("X-Shopify-Shop-Domain") ?? "";
  if (!id) {
    webflowLog("warn", {
      event: "shopify.webhook.product",
      path: req.path,
      topic,
      shop,
      reason: "missing_product_id",
    });
    return;
  }
  webflowLog("info", {
    event: "shopify.webhook.product",
    path: req.path,
    topic,
    shop,
    shopifyProductId: id,
    productTitle: req.body?.title != null ? String(req.body.title).slice(0, 200) : null,
  });
  // Intake learns the new dims, price, title, or a gone product in this pass.
  // Mid-run webhooks coalesce into one pending flag; when the run finishes we
  // re-read Shopify fresh (not the starting webhook payload) and re-apply if
  // anything we mirror changed. The Webflow sync still waits for the debounce.
  const product = req.body?.id != null ? req.body : req.body?.product;
  if (product?.id && intakeShopifyImagesConfigured()) {
    const log = (level, data) => webflowLog(level, data);
    const write = shopifyStatusUnlinks(product.status)
      ? markIntakeShopifyProductUnlinked(product, { log, reason: String(product.status || "unpublished") })
      : mirrorShopifyProductToIntakeCoalesced(product, {
          log,
          loadShopifyProduct: fetchShopifyProductById,
        });
    void Promise.resolve(write).catch((err) => {
      webflowLog("warn", {
        event: "shopify.webhook.intake_immediate_failed",
        shopifyProductId: id,
        message: err?.message || String(err),
      });
    });
  }
  scheduleDebouncedProductWebhookSync(id, req.path);
}

app.post("/webhook/products", verifyShopifyHmac, scheduleProductWebhookSync);
app.post("/webhook/products/update", verifyShopifyHmac, scheduleProductWebhookSync);

/* ======================================================
   PATHS / CACHE SETUP
====================================================== */
// Persist across deploys (e.g. mount a volume at DATA_DIR) so we don't re-call the LLM for every product after a new build.
const DATA_DIR = process.env.DATA_DIR || "./data";
const listingSkuStore = createListingSkuStore({
  filePath: path.join(DATA_DIR, LISTING_SKU_STORE_FILENAME),
  onError: (err, event) => {
    webflowLog("warn", { event, message: err?.message || String(err) });
  },
});
const CACHE_FILE = `${DATA_DIR}/lastSync.json`;
const DUPLICATE_EMAIL_SENT_FILE = `${DATA_DIR}/duplicate_placement_emails_sent.json`;
const WEIGHT_MISSING_EMAIL_SENT_FILE = `${DATA_DIR}/weight_missing_emails_sent.json`;
const GOOGLE_GUARD_EMAIL_SENT_FILE = `${DATA_DIR}/google_guard_emails_sent.json`;
/** Frozen Google list price + last synced selling price (for salePrice on markdowns > $5). */
const GOOGLE_MERCHANT_PRICE_STATE_FILE = `${DATA_DIR}/google_merchant_price_state.json`;
const SKU_IMAGE_FAIL_EMAIL_LAST_FILE = `${DATA_DIR}/sku_image_fail_email_last.json`;
const SKU_IMAGE_IMPORT_BLOCKED_FILE = `${DATA_DIR}/sku_image_import_blocked.json`;
const WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS = 5;
const WEBFLOW_SKU_IMAGE_BACKOFF_MS = 5000;
/** One-time sold backfill marker (delete file to re-run archive for on/before cutoff). */
const SOLD_BACKFILL_DONE_FILE =
  process.env.SOLD_BACKFILL_DONE_FILE || `${DATA_DIR}/sold_retention_backfill_2026-04-02.done`;

/** Parsed furniture dimensions we alert on when any value is missing (variant, tags, metafields). */
const FURNITURE_DIMENSION_ALERT_KEYS = ["width", "height", "length", "weight"];
/** When true (default), missing-fields emails only on new listings — not sync-all backlog. Set false for a one-time sweep. Requires allowMissingFieldsAlert on the sync call. */
const MISSING_FIELDS_EMAIL_NEW_ONLY = process.env.MISSING_FIELDS_EMAIL_NEW_ONLY !== "false";

function ensureDataDir() {
  if (!fs.existsSync(DATA_DIR)) {
    fs.mkdirSync(DATA_DIR, { recursive: true });
  }
}

/** IDs we've already sent a duplicate-placement email for (across runs). If they don't fix it, we won't email again unless a significant change happens. */
function loadDuplicatePlacementSentIds() {
  try {
    if (!fs.existsSync(DUPLICATE_EMAIL_SENT_FILE)) return new Set();
    const raw = fs.readFileSync(DUPLICATE_EMAIL_SENT_FILE, "utf8");
    const arr = JSON.parse(raw);
    return new Set(Array.isArray(arr) ? arr : []);
  } catch (err) {
    return new Set();
  }
}

function saveDuplicatePlacementSentId(id) {
  try {
    ensureDataDir();
    const set = loadDuplicatePlacementSentIds();
    set.add(String(id));
    fs.writeFileSync(DUPLICATE_EMAIL_SENT_FILE, JSON.stringify([...set], null, 2), "utf8");
  } catch (err) {
    webflowLog("error", { event: "duplicate_placement_sent.save_failed", message: err.message });
  }
}

function loadWeightMissingEmailSentIds() {
  try {
    if (!fs.existsSync(WEIGHT_MISSING_EMAIL_SENT_FILE)) return new Set();
    const raw = fs.readFileSync(WEIGHT_MISSING_EMAIL_SENT_FILE, "utf8");
    const arr = JSON.parse(raw);
    return new Set(Array.isArray(arr) ? arr : []);
  } catch {
    return new Set();
  }
}

function saveWeightMissingEmailSentIds(set) {
  try {
    ensureDataDir();
    fs.writeFileSync(WEIGHT_MISSING_EMAIL_SENT_FILE, JSON.stringify([...set], null, 2), "utf8");
  } catch (err) {
    webflowLog("error", { event: "weight_missing_sent.save_failed", message: err.message });
  }
}

function pruneDimensionsAlertSentForProduct(set, shopifyProductId) {
  const pid = String(shopifyProductId || "").trim();
  if (!pid) return;
  const prefix = `${pid}|`;
  for (const k of [...set]) {
    if (k === pid || k.startsWith(prefix)) set.delete(k);
  }
}

function clearWeightMissingEmailSentId(shopifyProductId) {
  const set = loadWeightMissingEmailSentIds();
  const before = set.size;
  pruneDimensionsAlertSentForProduct(set, shopifyProductId);
  if (set.size !== before) saveWeightMissingEmailSentIds(set);
}

function dimensionsAlertDedupeKey(shopifyProductId, missingKeys) {
  const sorted = [...(missingKeys || [])].sort().join(",");
  return `${String(shopifyProductId)}|${sorted}`;
}

/** New listing = not in sync cache and not already in the Webflow run index. Automated sync paths pass skipMissingFieldsAlert. */
function shouldEmailMissingFieldsForProduct(shopifyProductId, cacheEntry, vertical, options = {}) {
  if (options.skipMissingFieldsAlert === true) return false;
  if (options.allowMissingFieldsAlert !== true) return false;
  if (!MISSING_FIELDS_EMAIL_NEW_ONLY) return true;
  if (cacheEntry?.webflowId) return false;
  const id = String(shopifyProductId || "").trim();
  if (!id) return false;
  if (vertical === "furniture") {
    return !furnitureProductIndex?.byShopifyId?.has(id);
  }
  return !luxuryItemIndex?.byShopifyId?.has(id);
}

function loadGoogleGuardEmailSentIds() {
  try {
    if (!fs.existsSync(GOOGLE_GUARD_EMAIL_SENT_FILE)) return new Set();
    const raw = fs.readFileSync(GOOGLE_GUARD_EMAIL_SENT_FILE, "utf8");
    const arr = JSON.parse(raw);
    return new Set(Array.isArray(arr) ? arr : []);
  } catch {
    return new Set();
  }
}

function saveGoogleGuardEmailSentIds(set) {
  try {
    ensureDataDir();
    fs.writeFileSync(GOOGLE_GUARD_EMAIL_SENT_FILE, JSON.stringify([...set], null, 2), "utf8");
  } catch (err) {
    webflowLog("error", { event: "google_guard_sent.save_failed", message: err.message });
  }
}

function googleGuardIssueKey(shopifyProductId, issue) {
  return `${String(shopifyProductId || "").trim()}:${String(issue || "").trim()}`;
}

let googleMerchantPriceStateCache = null;
let googleMerchantPriceStateDirty = false;
let googleMerchantPriceStateSaveTimer = null;

function loadGoogleMerchantPriceStateMap() {
  if (googleMerchantPriceStateCache) return googleMerchantPriceStateCache;
  try {
    if (!fs.existsSync(GOOGLE_MERCHANT_PRICE_STATE_FILE)) {
      googleMerchantPriceStateCache = {};
      return googleMerchantPriceStateCache;
    }
    const raw = fs.readFileSync(GOOGLE_MERCHANT_PRICE_STATE_FILE, "utf8");
    const parsed = JSON.parse(raw);
    googleMerchantPriceStateCache =
      parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    googleMerchantPriceStateCache = {};
  }
  return googleMerchantPriceStateCache;
}

function saveGoogleMerchantPriceStateMap(map) {
  try {
    ensureDataDir();
    googleMerchantPriceStateCache = map && typeof map === "object" ? map : {};
    fs.writeFileSync(
      GOOGLE_MERCHANT_PRICE_STATE_FILE,
      JSON.stringify(googleMerchantPriceStateCache, null, 2),
      "utf8"
    );
    googleMerchantPriceStateDirty = false;
  } catch (err) {
    webflowLog("error", { event: "google_merchant.price_state_save_failed", message: err.message });
  }
}

function flushGoogleMerchantPriceState() {
  if (googleMerchantPriceStateSaveTimer) {
    clearTimeout(googleMerchantPriceStateSaveTimer);
    googleMerchantPriceStateSaveTimer = null;
  }
  if (!googleMerchantPriceStateDirty || !googleMerchantPriceStateCache) return;
  saveGoogleMerchantPriceStateMap(googleMerchantPriceStateCache);
}

function scheduleGoogleMerchantPriceStateSave() {
  if (googleMerchantPriceStateSaveTimer) return;
  googleMerchantPriceStateSaveTimer = setTimeout(() => {
    googleMerchantPriceStateSaveTimer = null;
    flushGoogleMerchantPriceState();
  }, 1000);
}

function getGoogleMerchantPriceState(shopifyProductId) {
  const pid = String(shopifyProductId || "").trim();
  if (!pid) return null;
  const map = loadGoogleMerchantPriceStateMap();
  const row = map[pid];
  return row && typeof row === "object" ? row : null;
}

function setGoogleMerchantPriceState(shopifyProductId, state) {
  const pid = String(shopifyProductId || "").trim();
  if (!pid) return;
  const map = loadGoogleMerchantPriceStateMap();
  if (!state || typeof state !== "object") {
    if (map[pid]) {
      delete map[pid];
      googleMerchantPriceStateDirty = true;
      scheduleGoogleMerchantPriceStateSave();
    }
    return;
  }
  const next = {};
  if (state.listPriceCents != null && Number.isFinite(Number(state.listPriceCents))) {
    next.listPriceCents = Math.round(Number(state.listPriceCents));
  }
  if (state.lastPriceCents != null && Number.isFinite(Number(state.lastPriceCents))) {
    next.lastPriceCents = Math.round(Number(state.lastPriceCents));
  }
  if (state.salePriceCents != null && Number.isFinite(Number(state.salePriceCents))) {
    next.salePriceCents = Math.round(Number(state.salePriceCents));
  }
  if (state.highWaterCents != null && Number.isFinite(Number(state.highWaterCents))) {
    next.highWaterCents = Math.round(Number(state.highWaterCents));
  }
  const prev = map[pid];
  if (
    prev &&
    prev.listPriceCents === next.listPriceCents &&
    prev.lastPriceCents === next.lastPriceCents &&
    prev.salePriceCents === next.salePriceCents &&
    prev.highWaterCents === next.highWaterCents
  ) {
    return;
  }
  next.updatedAt = new Date().toISOString();
  map[pid] = next;
  googleMerchantPriceStateDirty = true;
  scheduleGoogleMerchantPriceStateSave();
}

/** Cache mirror of Google sale-price state (survives typical cache row rewrites via cacheSyncMeta). */
function googleMerchantPriceCacheFields(cacheEntry, shopifyProductId = null) {
  const fromState = getGoogleMerchantPriceState(shopifyProductId || cacheEntry?.shopifyProductId);
  const list =
    fromState?.listPriceCents ??
    cacheEntry?.googleListPriceCents ??
    null;
  const last =
    fromState?.lastPriceCents ??
    cacheEntry?.googleLastPriceCents ??
    null;
  const sale =
    fromState?.salePriceCents ??
    cacheEntry?.googleSalePriceCents ??
    null;
  const out = {};
  if (list != null) out.googleListPriceCents = list;
  if (last != null) out.googleLastPriceCents = last;
  if (sale != null) out.googleSalePriceCents = sale;
  return out;
}

function clearGoogleGuardEmailSentIds(shopifyProductId) {
  const pid = String(shopifyProductId || "").trim();
  if (!pid) return;
  const set = loadGoogleGuardEmailSentIds();
  let changed = false;
  for (const key of [...set]) {
    if (key.startsWith(`${pid}:`)) {
      set.delete(key);
      changed = true;
    }
  }
  if (changed) saveGoogleGuardEmailSentIds(set);
}

/** One email per product per missing-dimension set; uses same Resend setup as duplicate-placement alerts. */
async function sendMissingDimensionsAlertEmail(product, dimensions, verticalLabel, missingKeys) {
  const shopifyProductId = String(product?.id ?? "");
  if (!shopifyProductId) return;
  const missing = Array.isArray(missingKeys) && missingKeys.length
    ? missingKeys
    : getMissingFurnitureDimensionKeys(dimensions);
  if (!missing.length) return;

  const sent = loadWeightMissingEmailSentIds();
  const dedupeKey = dimensionsAlertDedupeKey(shopifyProductId, missing);
  if (sent.has(dedupeKey) || sent.has(shopifyProductId)) return;

  if (!isMissingFieldsEmailGroupConfigured()) {
    webflowLog("warn", {
      event: "dimensions_missing.email_skipped",
      reason: "missing_env",
      shopifyProductId,
      missing,
      MISSING_FIELDS_EMAIL_GROUP: !!process.env.MISSING_FIELDS_EMAIL_GROUP,
      RESEND_API_KEY: !!process.env.RESEND_API_KEY,
      FROM_EMAIL: !!process.env.FROM_EMAIL,
    });
    return;
  }
  const recipients = getMissingFieldsEmailGroupRecipients();

  const store = process.env.SHOPIFY_STORE || "";
  const adminUrl = store ? `https://admin.shopify.com/store/${store}/products/${shopifyProductId}` : "";
  const title = product?.title || "(no title)";
  const dims = dimensions || {};
  const missingHuman = formatMissingDimensionsHuman(missing);
  const listingNote = dimensionsValidateNotePlainText(missing);
  const parsedLines = FURNITURE_DIMENSION_ALERT_KEYS.map((k) => {
    const present = isFurnitureDimensionPresent(dims, k);
    const label = k === "length" ? "length (depth)" : k;
    return present ? `${label}: ${dims[k]}` : `${label}: missing`;
  });

  const body = [
    "Missing fields on a Furniture & Home listing.",
    "",
    `Product: ${title}`,
    `Missing: ${missingHuman}`,
    "",
    "Please fix in SimpleConsign:",
    SIMPLECONSIGN_URL,
    "",
    adminUrl ? `Shopify (reference): ${adminUrl}` : "",
    "",
    "Parsed today:",
    ...parsedLines.map((line) => `  ${line}`),
    "",
    listingNote
      ? `Until fixed, this note is appended on the listing description:\n${listingNote}`
      : "",
  ]
    .filter(Boolean)
    .join("\n");

  const subjectMissing =
    missing.length === 1 ? missing[0] : missing.join(", ");

  try {
    await sendMissingFieldsEmailGroupNotification({
      subject: `[Webflow Sync] Missing fields (${subjectMissing}) - ${title.slice(0, 45)}${title.length > 45 ? "…" : ""}`,
      text: body,
    });
    pruneDimensionsAlertSentForProduct(sent, shopifyProductId);
    sent.add(dedupeKey);
    saveWeightMissingEmailSentIds(sent);
    webflowLog("info", {
      event: "dimensions_missing.email_sent",
      shopifyProductId,
      missing,
      to: recipients,
    });
  } catch (err) {
    webflowLog("error", {
      event: "dimensions_missing.email_failed",
      shopifyProductId,
      missing,
      message: err.message,
    });
  }
}

async function sendGoogleFeedDataIssueEmail({
  product,
  issue,
  listingUrl = "",
  canonicalSlug = "",
  shippingWeight = null,
  reason = "google_sync_guard",
}) {
  if (!isResendConfigured()) {
    webflowLog("warn", { event: "google_merchant.guard_email_skipped", issue, reason: "missing_env" });
    return;
  }
  const recipients = parseRecipients(process.env.INTERNAL_NOTIFY_EMAIL);
  const shopifyProductId = String(product?.id || "").trim();
  const issueKey = googleGuardIssueKey(shopifyProductId, issue);
  const sent = loadGoogleGuardEmailSentIds();
  if (shopifyProductId && sent.has(issueKey)) {
    webflowLog("info", {
      event: "google_merchant.guard_email_skipped",
      issue,
      shopifyProductId,
      reason: "already_sent_for_issue",
    });
    return;
  }
  const title = String(product?.title || "(no title)");
  const store = process.env.SHOPIFY_STORE || "";
  const adminUrl = store && shopifyProductId
    ? `https://admin.shopify.com/store/${store}/products/${shopifyProductId}`
    : "";
  const body = [
    "Google Merchant sync skipped this product because a feed guardrail failed.",
    "",
    "What failed",
    `- Issue: ${issue}`,
    `- Reason: ${reason}`,
    "",
    "Product",
    `- Title: ${title}`,
    `- Shopify product ID: ${shopifyProductId || "(unknown)"}`,
    canonicalSlug ? `- Canonical slug: ${canonicalSlug}` : "",
    listingUrl ? `- Listing URL: ${listingUrl}` : "",
    shippingWeight ? `- Shipping weight: ${shippingWeight.value || "?"} ${shippingWeight.unit || ""}`.trim() : "- Shipping weight: (missing)",
    adminUrl ? `- Traxia admin: ${adminUrl}` : "",
    "",
    "Action required",
    "- Fix this in Traxia (Shopify source of truth), not in Webflow.",
    "- After saving in Traxia, run sync again.",
    "",
    "Note: This alert sends once per product+issue and will re-alert only after a successful sync clears the issue state.",
    "",
    "- Lost & Found Webflow Sync",
  ]
    .filter(Boolean)
    .join("\n");
  try {
    await sendInternalNotification({
      subject: `[Webflow Sync] Google guard: ${issue} - ${title.slice(0, 60)}${title.length > 60 ? "…" : ""}`,
      text: body,
    });
    if (shopifyProductId) {
      sent.add(issueKey);
      saveGoogleGuardEmailSentIds(sent);
    }
    webflowLog("info", { event: "google_merchant.guard_email_sent", issue, shopifyProductId: shopifyProductId || null, to: recipients });
  } catch (err) {
    webflowLog("error", { event: "google_merchant.guard_email_failed", issue, message: err.message });
  }
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function loadSkuImageFailEmailLast() {
  try {
    ensureDataDir();
    if (!fs.existsSync(SKU_IMAGE_FAIL_EMAIL_LAST_FILE)) return {};
    return JSON.parse(fs.readFileSync(SKU_IMAGE_FAIL_EMAIL_LAST_FILE, "utf8"));
  } catch {
    return {};
  }
}

function saveSkuImageFailEmailLast(map) {
  try {
    ensureDataDir();
    fs.writeFileSync(SKU_IMAGE_FAIL_EMAIL_LAST_FILE, JSON.stringify(map, null, 2), "utf8");
  } catch (err) {
    webflowLog("error", { event: "sku_image_fail_email_last.save_failed", message: err.message });
  }
}

function skuImageFailEmailKey(siteId, productId) {
  return `${siteId || "?"}:${productId || "?"}`;
}

function loadSkuImageImportBlocked() {
  try {
    ensureDataDir();
    if (!fs.existsSync(SKU_IMAGE_IMPORT_BLOCKED_FILE)) return {};
    return JSON.parse(fs.readFileSync(SKU_IMAGE_IMPORT_BLOCKED_FILE, "utf8"));
  } catch {
    return {};
  }
}

function saveSkuImageImportBlocked(map) {
  try {
    ensureDataDir();
    fs.writeFileSync(SKU_IMAGE_IMPORT_BLOCKED_FILE, JSON.stringify(map, null, 2), "utf8");
  } catch (err) {
    webflowLog("error", { event: "sku_image_import_blocked.save_failed", message: err.message });
  }
}

function isSkuImageImportBlocked(siteId, productId) {
  const key = skuImageFailEmailKey(siteId, productId);
  return Boolean(loadSkuImageImportBlocked()[key]);
}

function recordSkuImageImportBlocked(siteId, productId, meta = {}) {
  const key = skuImageFailEmailKey(siteId, productId);
  const map = loadSkuImageImportBlocked();
  map[key] = { blockedAt: new Date().toISOString(), ...meta };
  saveSkuImageImportBlocked(map);
  webflowLog("info", {
    event: "sku_image_import.blocked",
    siteId,
    productId,
    ...meta,
  });
}

/** After remote import fails, alert at most once per product (sync continues without images). */
async function sendSkuImageImportFailureEmail({ siteId, productId, skuId, op, productTitle, attempts, lastError, dedupeKey }) {
  const key = dedupeKey || skuImageFailEmailKey(siteId, productId);
  const lastMap = loadSkuImageFailEmailLast();
  if (lastMap[key] != null) {
    webflowLog("info", {
      event: "sku_image_import.email_skipped",
      reason: "already_emailed_once",
      key,
      productId,
    });
    return;
  }

  if (String(productTitle || "").includes(NO_LONGER_AVAILABLE_SUFFIX)) {
    webflowLog("info", {
      event: "sku_image_import.email_skipped",
      reason: "sold_title_suffix",
      productId,
    });
    return;
  }

  if (!isResendConfigured()) {
    webflowLog("warn", {
      event: "sku_image_import.email_skipped",
      reason: "missing_env",
      INTERNAL_NOTIFY_EMAIL: !!process.env.INTERNAL_NOTIFY_EMAIL,
    });
    return;
  }

  const recipients = parseRecipients(process.env.INTERNAL_NOTIFY_EMAIL);
  const msg = webflowApiErrorText(lastError).slice(0, 2000);
  const status = lastError?.response?.status;
  const body = [
    "Webflow could not attach SKU images after multiple automatic retries.",
    "",
    `Operation: ${op || "unknown"}`,
    `Attempts with images: ${attempts} (max ${WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS})`,
    `Site ID: ${siteId || "n/a"}`,
    `Webflow product ID: ${productId || "n/a"}`,
    skuId ? `SKU ID: ${skuId}` : "",
    productTitle ? `Title (if known): ${productTitle}` : "",
    status != null ? `Last HTTP status: ${status}` : "",
    "",
    "Last error (truncated):",
    msg || "(no message)",
    "",
    "The sync continued by saving price/text without main-image / more-images / download-files for this update so the product is not stuck.",
    "You can re-upload images in Webflow or fix the source URLs in Shopify and run sync again.",
    "",
    "- Lost & Found Webflow Sync",
  ]
    .filter(Boolean)
    .join("\n");

  try {
    await sendInternalNotification({
      subject: `[Webflow Sync] SKU images failed after ${attempts} tries - ${(productTitle || productId || "product").toString().slice(0, 55)}`,
      text: body,
    });
    lastMap[key] = Date.now();
    saveSkuImageFailEmailLast(lastMap);
    webflowLog("info", { event: "sku_image_import.email_sent", to: recipients, productId, siteId });
  } catch (err) {
    webflowLog("error", { event: "sku_image_import.email_failed", productId, message: err.message });
  }
}

/** A just-uploaded Shopify file often 404s on the CDN for a moment. */
async function shopifyCdnImagesReady(urls) {
  const ready = [];
  for (const url of urls || []) {
    try {
      const res = await axios.head(url, {
        timeout: 8000,
        maxRedirects: 3,
        validateStatus: () => true,
      });
      if (shopifyCdnImageIsReady(res.status)) ready.push(url);
    } catch (_err) {
      /* not on the CDN yet */
    }
  }
  return ready;
}

function webflowRetryDelayMs(err, attemptIndex) {
  const ra = err?.response?.headers;
  const raw = ra?.["retry-after"] ?? ra?.["Retry-After"];
  if (raw != null) {
    const sec = parseInt(String(raw).trim(), 10);
    if (Number.isFinite(sec) && sec > 0) return Math.min(sec * 1000, 120_000);
  }
  return Math.min(WEBFLOW_SKU_IMAGE_BACKOFF_MS * attemptIndex, 30_000);
}

/** Retry same payload: remote asset import errors, rate limits, short gateway blips. */
function isWebflowSkuImagePayloadRetryableError(err) {
  if (isPermanentWebflowRemoteAssetImportError(err)) return false;
  if (isWebflowRemoteAssetImportError(err)) return true;
  const s = err?.response?.status;
  return s === 429 || s === 502 || s === 503;
}

/** Load cache from disk. Must persist across deploys so we only call LLM for new products or when name/description change. */
function loadCache() {
  try {
    ensureDataDir();
    if (!fs.existsSync(CACHE_FILE)) return {};
    const raw = fs.readFileSync(CACHE_FILE, "utf8");
    return JSON.parse(raw);
  } catch (err) {
    webflowLog("error", { event: "cache.load_failed", message: err.message });
    return {};
  }
}

function saveCache(cache) {
  try {
    ensureDataDir();
    fs.writeFileSync(CACHE_FILE, JSON.stringify(cache, null, 2), "utf8");
  } catch (err) {
    webflowLog("error", { event: "cache.save_failed", message: err.message });
  }
}

/**
 * Normalize old cache entries (legacy hash-only or without vertical)
 */
function getCacheEntry(cache, idStr) {
  const entry = cache[idStr];
  if (!entry) return null;

  if (typeof entry === "object" && entry !== null && !Array.isArray(entry)) {
    if (entry.hash) {
      return { ...entry, vertical: entry.vertical ?? "luxury" };
    }
    // Partial rows (e.g. webflowId/contentHash without hash) must not collapse to webflowId:null — that forced cold-path CMS scans every run.
    if (entry.webflowId != null || entry.contentHash != null || entry.vertical != null) {
      return { ...entry, vertical: entry.vertical ?? "luxury" };
    }
  }

  return { hash: entry, webflowId: null, lastQty: null, vertical: "luxury" };
}

/* ======================================================
   WEBFLOW DIRECT LOOKUP (parameterized by collection)
   CMS only. For ecommerce (Furniture) use getWebflowEcommerceProductById.
====================================================== */
async function getWebflowItemById(itemId, config) {
  if (!itemId || !config?.collectionId || !config?.token) return null;
  try {
    const url = `https://api.webflow.com/v2/collections/${config.collectionId}/items/${itemId}`;
    const response = await axios.get(url, {
      headers: {
        Authorization: `Bearer ${config.token}`,
        accept: "application/json",
      },
    });
    return response.data;
  } catch (err) {
    if (err.response?.status === 404) {
      console.warn(`⚠️ Webflow item ${itemId} not found by ID.`);
      return null;
    }
    console.error("⚠️ getWebflowItemById error:", err.toString());
    return null;
  }
}

/* ======================================================
   WEBFLOW ECOMMERCE API (Furniture — uses site_id, not collection_id)
   Required: ecommerce:write scope. Products collection is ecommerce.
====================================================== */
async function getWebflowEcommerceProductById(siteId, productId, token) {
  if (!siteId || !productId || !token) return null;
  try {
    const url = `https://api.webflow.com/v2/sites/${siteId}/products/${productId}`;
    const response = await axios.get(url, {
      headers: { Authorization: `Bearer ${token}`, accept: "application/json" },
    });
    const data = response.data;
    // API returns { product, skus }; normalize so caller always has .id and .skus
    const product = data.product ?? data;
    const skus = data.skus ?? product.skus ?? [];
    return { ...product, id: product.id ?? productId, skus };
  } catch (err) {
    if (err.response?.status === 404) return null;
    webflowLog("error", { event: "getWebflowEcommerceProductById.error", siteId, productId, message: err.message, responseData: err.response?.data });
    return null;
  }
}

/** Warm index: Furniture ecommerce products. Shared across webhooks with TTL. */
let furnitureProductIndex = null;
let furnitureProductIndexLoadedAt = 0;
let furnitureProductIndexInflight = null;

/**
 * Find furniture ecommerce product by Shopify ID / slug / name.
 * When the warm index is complete, miss = not found (no full catalog live scan).
 * Pass { forceLiveScan: true } only for rare recovery paths (e.g. duplicate-slug create).
 */
async function findExistingWebflowEcommerceProduct(shopifyProductId, slug, config, productNameForFallback = null, options = {}) {
  if (!config?.siteId || !config?.token) return null;
  const slugNorm = slug ? String(slug).trim() : null;
  const forceLiveScan = options?.forceLiveScan === true;
  const ensureLive = async (entry, source) => {
    if (!entry?.id) return null;
    const live = await getWebflowEcommerceProductById(config.siteId, entry.id, config.token);
    if (live) return entry;
    if (furnitureProductIndex) {
      try {
        const fd = entry.fieldData || {};
        const byIdKey = fd["shopify-product-id"] ? String(fd["shopify-product-id"]) : null;
        const bySlugKey = (fd["slug"] || fd["shopify-slug-2"])
          ? String(fd["slug"] || fd["shopify-slug-2"]).trim()
          : null;
        if (byIdKey) forgetIndexedShopifyProduct(furnitureProductIndex, byIdKey, entry.id);
        if (bySlugKey && furnitureProductIndex.bySlug?.get(bySlugKey)?.id === entry.id) {
          furnitureProductIndex.bySlug.delete(bySlugKey);
        }
        const nm = normalizeProductNameForIndex(fd.name ?? entry.name ?? "");
        if (nm) furnitureProductIndex.byName?.delete(nm);
      } catch {}
    }
    webflowLog("warn", {
      event: "furniture_find.index_stale_entry",
      source,
      shopifyProductId,
      staleWebflowId: entry.id,
      message: "Indexed furniture entry was missing live; purged stale index mapping",
    });
    return null;
  };

  const wantId = String(shopifyProductId || "").trim();
  const scanByShopifyId = options?.scanByShopifyId === true;
  const slugRowIsThisProduct = (entry) => {
    const stored = readCmsShopifyProductId(entry);
    if (!stored || !wantId) return true;
    return stored === wantId;
  };

  if (furnitureProductIndex) {
    if (wantId) {
      const indexed = indexedItemsForShopifyId(furnitureProductIndex, wantId);
      const choice = chooseCmsItemForShopifyProduct(indexed, wantId, {
        preferredName: productNameForFallback,
      });
      const ordered = [choice.item, ...choice.extras].filter(Boolean);
      for (const candidate of ordered) {
        const live = await ensureLive(candidate, "byShopifyId");
        if (live) return live;
      }
    }
    if (slugNorm) {
      const bySlug = furnitureProductIndex.bySlug?.get(slugNorm);
      if (bySlug && slugRowIsThisProduct(bySlug)) {
        const live = await ensureLive(bySlug, "bySlug");
        if (live) return live;
      }
    }
    if (productNameForFallback && furnitureProductIndex.byName) {
      const nameKey = normalizeProductNameForIndex(productNameForFallback);
      const byName = furnitureProductIndex.byName.get(nameKey);
      if (byName && slugRowIsThisProduct(byName)) {
        const live = await ensureLive(byName, "byName");
        if (live) {
          webflowLog("info", { event: "furniture_find_by_name", shopifyProductId, webflowId: byName.id, name: productNameForFallback });
          return live;
        }
      }
    }
    if (furnitureProductIndex.complete && !forceLiveScan && !scanByShopifyId) {
      webflowLog("info", {
        event: "furniture_find.index_miss_confirmed",
        shopifyProductId,
        message: "Warm index fully loaded; skipping live products API scan",
      });
      return null;
    }
    webflowLog("info", {
      event: "furniture_find.index_miss_live_scan",
      shopifyProductId,
      forceLiveScan,
      scanByShopifyId,
      message: scanByShopifyId
        ? "Shopify product id miss; scanning catalog before any slug create"
        : forceLiveScan
          ? "Forced live scan (recovery path)"
          : "Index incomplete/missing; paginating Webflow products API",
    });
  }

  const scanned = await scanEcommerceCatalogForShopifyProductId(config, wantId, slugNorm);
  if (scanned.matches?.length) {
    for (const row of scanned.matches) registerFurnitureEcommerceProductInIndex(row, row.skus || []);
    const choice = chooseCmsItemForShopifyProduct(scanned.matches, wantId, {
      preferredName: productNameForFallback,
    });
    if (choice.item) return choice.item;
  }
  if (scanned.slugHit) {
    registerFurnitureEcommerceProductInIndex(scanned.slugHit, scanned.slugHit.skus || []);
    return scanned.slugHit;
  }
  return null;
}

/**
 * Paginate furniture ecommerce products once.
 * Shopify product id matches are collected even when the slug spelling differs.
 * A slug hit is kept only when that row has no different Shopify product id.
 */
async function scanEcommerceCatalogForShopifyProductId(config, shopifyProductId, slugNorm = null) {
  const want = String(shopifyProductId || "").trim();
  const slug = slugNorm ? String(slugNorm).trim() : "";
  if (!config?.siteId || !config?.token || (!want && !slug)) {
    return { matches: [], slugHit: null, slugSiblings: [] };
  }
  const matches = [];
  const slugSiblings = [];
  const others = [];
  let slugHit = null;
  let offset = 0;
  const limit = 100;
  while (true) {
    const url = `https://api.webflow.com/v2/sites/${config.siteId}/products?limit=${limit}&offset=${offset}`;
    let response;
    try {
      response = await axios.get(url, {
        headers: { Authorization: `Bearer ${config.token}`, accept: "application/json" },
      });
    } catch (err) {
      webflowLog("error", {
        event: "ecommerce_list.error",
        siteId: config.siteId,
        shopifyProductId: want || null,
        message: err.message,
        responseData: err.response?.data,
      });
      return { matches, slugHit, slugSiblings };
    }
    const raw = response.data?.products ?? response.data?.items ?? [];
    const listItems = Array.isArray(raw) ? raw : [];
    for (const listItem of listItems) {
      const product = listItem.product ?? listItem;
      const skus = listItem.skus ?? product.skus ?? [];
      const entry = { ...product, skus };
      const storedId = readCmsShopifyProductId(entry);
      const wfSlug = String(entry.fieldData?.slug || entry.fieldData?.["shopify-slug-2"] || "").trim();
      if (want && storedId === want) {
        matches.push(entry);
        continue;
      }
      if (wfSlug) others.push(entry);
      if (slug && wfSlug && (wfSlug === slug || wfSlug.startsWith(`${slug}-`))) {
        slugSiblings.push(entry);
      }
      if (!slugHit && slug && wfSlug === slug) {
        const slugOk = !storedId || !want || storedId === want;
        if (slugOk) slugHit = entry;
      }
    }
    if (listItems.length < limit) break;
    offset += limit;
  }
  const bases = new Set(
    matches
      .map((entry) => String(entry.fieldData?.slug || entry.fieldData?.["shopify-slug-2"] || "").trim())
      .filter(Boolean)
  );
  if (slug) bases.add(slug);
  const siblingIds = new Set(slugSiblings.map((entry) => entry.id));
  for (const entry of others) {
    const wfSlug = String(entry.fieldData?.slug || entry.fieldData?.["shopify-slug-2"] || "").trim();
    if (!wfSlug || siblingIds.has(entry.id)) continue;
    for (const base of bases) {
      if (wfSlug === base || wfSlug.startsWith(`${base}-`)) {
        slugSiblings.push(entry);
        siblingIds.add(entry.id);
        break;
      }
    }
  }
  return { matches, slugHit, slugSiblings };
}

const WEBFLOW_ITEM_REF_REGEX = /^[a-f0-9]{24}$/i;

async function createWebflowEcommerceProduct(siteId, productFieldData, skuFieldData, token) {
  const url = `https://api.webflow.com/v2/sites/${siteId}/products`;
  const productData = sanitizeCategoryForWebflow({ ...productFieldData });
  const skuData = sanitizeCategoryForWebflow({ ...skuFieldData });
  const headers = { Authorization: `Bearer ${token}`, "Content-Type": "application/json" };
  const productTitle = productFieldData?.name || productFieldData?.["name"] || "";
  const post = (skuFd) => {
    const payload = {
      product: { fieldData: productData },
      sku: { fieldData: sanitizeSkuNumericFields(sanitizeCategoryForWebflow({ ...skuFd })) },
      publishStatus: "staging",
    };
    return axios.post(url, payload, { headers });
  };

  if (!skuFieldDataHasRemoteAssetFields(skuData)) {
    const response = await post(skuData);
    return response.data;
  }

  let lastErr = null;
  for (let attempt = 1; attempt <= WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS; attempt++) {
    try {
      const response = await post(skuData);
      return response.data;
    } catch (err) {
      lastErr = err;
      const retryable = isWebflowSkuImagePayloadRetryableError(err);
      if (retryable && attempt < WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS) {
        const waitMs = webflowRetryDelayMs(err, attempt);
        webflowLog("warn", {
          event: "create.ecommerce.image_retry",
          siteId,
          attempt,
          waitMs,
          status: err.response?.status,
          message: (err.response?.data?.message || err.message || "").slice(0, 400),
        });
        await sleep(waitMs);
        continue;
      }
      if (retryable && attempt === WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS) break;
      throw err;
    }
  }

  const slugForDedupe = productData?.slug || productData?.["slug"] || String(productTitle || "unknown").slice(0, 80);
  await sendSkuImageImportFailureEmail({
    siteId,
    productId: "(create)",
    skuId: null,
    op: "POST /products (create with SKU images)",
    productTitle,
    attempts: WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS,
    lastError: lastErr,
    dedupeKey: `${siteId}:create:${slugForDedupe}`,
  });
  webflowLog("warn", {
    event: "create.ecommerce.remote_import_fallback_without_sku_images",
    siteId,
    message: lastErr?.response?.data?.message || lastErr?.message,
  });
  recordSkuImageImportBlocked(siteId, `create:${slugForDedupe}`, {
    op: "POST /products",
    productTitle,
    permanent: isPermanentWebflowRemoteAssetImportError(lastErr),
  });
  const response = await post(stripRemoteImageFieldsFromSkuFieldData(skuData));
  return response.data;
}

function sanitizeCategoryForWebflow(fieldData) {
  if (!fieldData || typeof fieldData !== "object") return fieldData;
  const out = { ...fieldData };
  const cat = out.category;
  const validRef = typeof cat === "string" && WEBFLOW_ITEM_REF_REGEX.test(cat);
  if ("category" in out && !validRef) {
    delete out.category;
  }
  return out;
}

/** Webflow rejects null for sku.fieldData.weight (and other dimension numbers); omit invalid values. */
function sanitizeSkuNumericFields(fieldData) {
  if (!fieldData || typeof fieldData !== "object") return fieldData;
  const out = { ...fieldData };
  for (const key of ["weight", "width", "height", "length"]) {
    const v = out[key];
    if (v === null || v === undefined || (typeof v === "number" && Number.isNaN(v))) {
      delete out[key];
    }
  }
  return out;
}

/** Compare CDN image refs without query-string churn (same asset, different ?v=). */
function skuMainImageUrlForCompare(imgField) {
  if (imgField == null || typeof imgField !== "object") return null;
  const raw = imgField.url;
  if (raw == null || typeof raw !== "string") return null;
  const n = normalizeShopifyImageSrcForHash(raw);
  return n || null;
}

/** True when merged SKU fieldData would not change Webflow (skip PATCH → no unpublished churn). */
function skuFieldDataEffectivelyEqual(desired, existing) {
  if (!desired || typeof desired !== "object") desired = {};
  if (!existing || typeof existing !== "object") existing = {};
  const compareSlug = getFurnitureSkuCompareAtSlug();

  const pDes = webflowSkuMoneyFieldToCents(desired.price);
  const pEx = webflowSkuMoneyFieldToCents(existing.price);
  if (pDes !== pEx) return false;

  const cDes = webflowSkuMoneyFieldToCents(desired[compareSlug]);
  const cEx = webflowSkuMoneyFieldToCents(existing[compareSlug]);
  if (cDes !== cEx) return false;

  for (const dim of ["weight", "width", "height", "length"]) {
    const dn = desired[dim];
    const en = existing[dim];
    if (dn == null && en == null) continue;
    if (dn == null || en == null) return false;
    const a = Number(dn);
    const b = Number(en);
    if (!Number.isFinite(a) || !Number.isFinite(b)) return false;
    if (Math.abs(a - b) > 1e-6) return false;
  }

  if (skuMainImageUrlForCompare(desired["main-image"]) !== skuMainImageUrlForCompare(existing["main-image"])) {
    return false;
  }

  const moreUrls = (fd) => {
    const mi = fd["more-images"];
    if (mi == null) return [];
    if (!Array.isArray(mi)) return [];
    const urls = mi.map(skuMainImageUrlForCompare).filter(Boolean);
    return [...new Set(urls)].sort((x, y) => x.localeCompare(y, undefined, { sensitivity: "base" }));
  };
  const md = moreUrls(desired);
  const me = moreUrls(existing);
  if (md.length !== me.length) return false;
  for (let i = 0; i < md.length; i++) if (md[i] !== me[i]) return false;

  return true;
}

/** SKU fields that make Webflow fetch remote URLs (Shopify CDN often fails their importer). */
const WEBFLOW_SKU_REMOTE_ASSET_KEYS = ["main-image", "more-images", "download-files"];

function stripRemoteImageFieldsFromSkuFieldData(fieldData) {
  if (!fieldData || typeof fieldData !== "object") return fieldData;
  const out = { ...fieldData };
  for (const k of WEBFLOW_SKU_REMOTE_ASSET_KEYS) {
    delete out[k];
  }
  return out;
}

function skuFieldDataHasRemoteAssetFields(fieldData) {
  if (!fieldData || typeof fieldData !== "object") return false;
  return WEBFLOW_SKU_REMOTE_ASSET_KEYS.some((k) => fieldData[k] != null);
}

function webflowApiErrorText(err) {
  const d = err?.response?.data;
  if (d == null) return String(err?.message || "");
  if (typeof d === "string") return d;
  if (typeof d.message === "string") return d.message;
  try {
    return JSON.stringify(d);
  } catch {
    return String(d);
  }
}

/** Webflow returns 400 when their servers cannot pull a remote image into assets. */
function isWebflowRemoteAssetImportError(err) {
  const status = err.response?.status;
  if (status !== 400 && status !== 422) return false;
  const msg = webflowApiErrorText(err).toLowerCase();
  return (
    msg.includes("remote file failed") ||
    msg.includes("failed to import") ||
    msg.includes("remote asset") ||
    msg.includes("failed to fetch") ||
    msg.includes("cdn.shopify.com")
  );
}

/** Shopify CDN returned HTML or wrong type — retrying will not help. */
function isPermanentWebflowRemoteAssetImportError(err) {
  if (!isWebflowRemoteAssetImportError(err)) return false;
  const msg = webflowApiErrorText(err).toLowerCase();
  return (
    msg.includes("text/html") ||
    msg.includes("unsupported file type") ||
    msg.includes("invalid content-type") ||
    msg.includes("invalid content type")
  );
}

function isWebflowDuplicateSlugError(err) {
  const status = err?.response?.status;
  if (status !== 400 && status !== 409 && status !== 422) return false;
  const details = err?.response?.data?.details;
  if (Array.isArray(details)) {
    if (
      details.some(
        (d) =>
          d?.param === "slug" &&
          /unique value is already in database/i.test(String(d?.description || ""))
      )
    ) {
      return true;
    }
    if (
      details.some((d) => {
        const param = String(d?.param || "").toLowerCase();
        const desc = String(d?.description || "").toLowerCase();
        return param.includes("slug") && (desc.includes("unique") || desc.includes("already") || desc.includes("duplicate"));
      })
    ) {
      return true;
    }
  }
  const msg = webflowApiErrorText(err).toLowerCase();
  return (
    msg.includes("unique value is already in database") ||
    (msg.includes("slug") && (msg.includes("unique") || msg.includes("already") || msg.includes("duplicate")))
  );
}

async function updateWebflowEcommerceProduct(siteId, productId, fieldData, token, _existingProduct = null) {
  const url = `https://api.webflow.com/v2/sites/${siteId}/products/${productId}`;
  let data = sanitizeCategoryForWebflow({ ...fieldData });
  // Always load current product before PATCH: list/index payloads can omit isArchived, and a body without
  // isArchived can clear archive / disturb publish state when Webflow merges the update.
  webflowLog("info", { event: "product.patch.prefetch", productId, reason: "authoritative sku + isArchived" });
  const current = await getWebflowEcommerceProductById(siteId, productId, token);
  const currentProductFieldData =
    current?.fieldData && typeof current.fieldData === "object" ? current.fieldData : {};
  if (fieldDataEffectivelyEqual(data, currentProductFieldData)) {
    webflowLog("info", {
      event: "product.patch.skipped_unchanged",
      productId,
      message: "No product field changes detected; skipping Webflow PATCH",
    });
    return;
  }
  let skuFieldData = current?.skus?.[0]?.fieldData;
  if (skuFieldData == null || typeof skuFieldData !== "object") {
    webflowLog("info", { event: "product.patch.sku_empty_after_prefetch", productId });
    skuFieldData = {};
  }
  skuFieldData = sanitizeSkuNumericFields(sanitizeCategoryForWebflow({ ...skuFieldData }));
  const preserveArchived = current?.isArchived === true;
  const soldListing = isFurnitureSoldOrMarkingSold({
    webflowProduct: current,
    patchFieldData: data,
  });
  const body = {
    product: { fieldData: data, ...(preserveArchived ? { isArchived: true } : {}) },
    sku: { fieldData: skuFieldData },
  };
  body.product.fieldData = sanitizeCategoryForWebflow(body.product.fieldData);
  body.sku.fieldData = sanitizeSkuNumericFields(sanitizeCategoryForWebflow(body.sku.fieldData));
  const productTitle = data?.name || data?.["name"] || "";
  webflowLog("info", {
    event: "product.patch.calling",
    method: "PATCH",
    url,
    productId,
    bodyKeys: ["product", "sku"],
    preserveArchived,
  });
  const patchHeaders = { Authorization: `Bearer ${token}`, "Content-Type": "application/json" };
  const skuPrepared = body.sku.fieldData;
  const patchCombined = (skuFd) =>
    axios.patch(
      url,
      {
        product: body.product,
        sku: { fieldData: sanitizeSkuNumericFields(sanitizeCategoryForWebflow({ ...skuFd })) },
      },
      { headers: patchHeaders }
    );

  if (!skuFieldDataHasRemoteAssetFields(skuPrepared)) {
    await patchCombined(skuPrepared);
    return;
  }

  if (soldListing) {
    webflowLog("info", {
      event: "product.patch.skip_sku_images_sold",
      productId,
      preserveArchived,
      message: "Sold/archived listing; updating product fields without remote SKU image import",
    });
    await patchCombined(stripRemoteImageFieldsFromSkuFieldData({ ...skuPrepared }));
    return;
  }

  let lastErr = null;
  for (let attempt = 1; attempt <= WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS; attempt++) {
    try {
      await patchCombined(skuPrepared);
      return;
    } catch (err) {
      lastErr = err;
      const retryable = isWebflowSkuImagePayloadRetryableError(err);
      if (retryable && attempt < WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS) {
        const waitMs = webflowRetryDelayMs(err, attempt);
        webflowLog("warn", {
          event: "product.patch.image_retry",
          productId,
          attempt,
          waitMs,
          status: err.response?.status,
          message: (err.response?.data?.message || err.message || "").slice(0, 400),
        });
        await sleep(waitMs);
        continue;
      }
      if (retryable && attempt === WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS) break;
      throw err;
    }
  }

  const defaultSkuId = current?.skus?.[0]?.id;
  await sendSkuImageImportFailureEmail({
    siteId,
    productId,
    skuId: defaultSkuId,
    op: "PATCH /products/{id} (combined product + SKU)",
    productTitle,
    attempts: WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS,
    lastError: lastErr,
  });
  webflowLog("warn", {
    event: "product.patch.remote_import_fallback_without_sku_images",
    productId,
    message: lastErr?.response?.data?.message || lastErr?.message,
  });
  recordSkuImageImportBlocked(siteId, productId, {
    op: "PATCH /products",
    productTitle,
    permanent: isPermanentWebflowRemoteAssetImportError(lastErr),
  });
  const strippedSku = stripRemoteImageFieldsFromSkuFieldData({ ...skuPrepared });
  await patchCombined(strippedSku);
}

async function updateWebflowEcommerceSku(siteId, productId, skuId, fieldData, token, context = {}) {
  if (!siteId || !productId || !skuId || !token) {
    webflowLog("warn", { event: "sku.patch.skipped", reason: "missing_params", siteId: !!siteId, productId: !!productId, skuId: !!skuId, token: !!token });
    return;
  }
  if (fieldData == null || typeof fieldData !== "object") {
    webflowLog("warn", { event: "sku.patch.skipped", reason: "invalid_fieldData", productId, skuId });
    return;
  }
  if (
    context.soldExempt ||
    isFurnitureSoldOrMarkingSold({
      webflowProduct: context.webflowProduct,
      webflowBeforeMark: context.webflowBeforeMark,
      shopifyProduct: context.shopifyProduct,
      qty: context.qty,
      previousQty: context.previousQty,
    })
  ) {
    webflowLog("info", {
      event: "sku.patch.skipped",
      reason: "sold_or_marking_sold",
      productId,
      skuId,
    });
    return;
  }
  const url = `https://api.webflow.com/v2/sites/${siteId}/products/${productId}/skus/${skuId}`;
  const fullFd = sanitizeSkuNumericFields({ ...fieldData });
  const patchHeaders = { Authorization: `Bearer ${token}`, "Content-Type": "application/json" };
  webflowLog("info", { event: "sku.patch.calling", method: "PATCH", url, productId, skuId, bodyKeys: ["sku"] });

  if (isSkuImageImportBlocked(siteId, productId) && skuFieldDataHasRemoteAssetFields(fullFd)) {
    webflowLog("info", {
      event: "sku.patch.skip_images_blocked",
      productId,
      skuId,
      message: "Prior remote image import failed; syncing price/dimensions only",
    });
    const strippedBlocked = sanitizeSkuNumericFields(stripRemoteImageFieldsFromSkuFieldData({ ...fullFd }));
    await axios.patch(url, { sku: { fieldData: strippedBlocked } }, { headers: patchHeaders });
    return;
  }

  if (!skuFieldDataHasRemoteAssetFields(fullFd)) {
    await axios.patch(url, { sku: { fieldData: fullFd } }, { headers: patchHeaders });
    return;
  }

  let lastErr = null;
  let imageFd = fullFd;
  for (let attempt = 1; attempt <= WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS; attempt++) {
    try {
      if (attempt > 1 && context.shopifyProduct?.id) {
        const fresh = await fetchShopifyProductById(context.shopifyProduct.id);
        const freshUrls = (fresh?.images || []).map((img) => img?.src).filter(Boolean);
        if (freshUrls.length) imageFd = skuFieldDataWithReadyImages(fullFd, null, freshUrls);
      }
      const urls = skuRemoteImageUrls(imageFd);
      let ready = await shopifyCdnImagesReady(urls);
      if (ready.length < urls.length) {
        await sleep(2000);
        ready = await shopifyCdnImagesReady(urls);
      }
      // A file that just landed on Shopify 404s for a moment. Wait and re-read
      // the product before sending that URL to Webflow. On the last try, send
      // only the URLs that answered so a 400 does not fail the whole SKU.
      if (ready.length < urls.length && attempt < WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS) {
        webflowLog("info", {
          event: "sku.patch.image_not_ready",
          productId,
          skuId,
          attempt,
          waiting: urls.length - ready.length,
        });
        continue;
      }
      const payloadFd = skuFieldDataWithReadyImages(imageFd, ready);
      await axios.patch(url, { sku: { fieldData: payloadFd } }, { headers: patchHeaders });
      return;
    } catch (err) {
      lastErr = err;
      const retryable = isWebflowSkuImagePayloadRetryableError(err);
      if (retryable && attempt < WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS) {
        const waitMs = webflowRetryDelayMs(err, attempt);
        webflowLog("warn", {
          event: "sku.patch.image_retry",
          productId,
          skuId,
          attempt,
          waitMs,
          status: err.response?.status,
          message: (err.response?.data?.message || err.message || "").slice(0, 400),
        });
        await sleep(waitMs);
        continue;
      }
      if (retryable && attempt === WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS) break;
      throw err;
    }
  }

  await sendSkuImageImportFailureEmail({
    siteId,
    productId,
    skuId,
    op: "PATCH /products/{id}/skus/{skuId}",
    productTitle: fieldData?.name || fieldData?.["name"] || "",
    attempts: WEBFLOW_SKU_IMAGE_MAX_ATTEMPTS,
    lastError: lastErr,
  });
  webflowLog("warn", {
    event: "sku.patch.remote_import_fallback_without_images",
    productId,
    skuId,
    message: lastErr?.response?.data?.message || lastErr?.message,
  });
  recordSkuImageImportBlocked(siteId, productId, {
    op: "PATCH /products/{id}/skus/{skuId}",
    productTitle: fieldData?.name || fieldData?.["name"] || "",
    permanent: isPermanentWebflowRemoteAssetImportError(lastErr),
  });
  const stripped = sanitizeSkuNumericFields(stripRemoteImageFieldsFromSkuFieldData({ ...fullFd }));
  await axios.patch(url, { sku: { fieldData: stripped } }, { headers: patchHeaders });
}

/** Sync default SKU for ecommerce product (price, images, weight, dimensions). */
async function syncFurnitureEcommerceSku(product, webflowProductId, config, context = {}) {
  webflowLog("info", { event: "syncFurnitureEcommerceSku.entry", shopifyProductId: product?.id, webflowProductId, hasSiteId: !!config?.siteId, hasToken: !!config?.token });
  if (!config?.siteId || !config?.token) {
    webflowLog("warn", { event: "syncFurnitureEcommerceSku.skipped", reason: "missing_config", webflowProductId });
    return;
  }
  const full = await getWebflowEcommerceProductById(config.siteId, webflowProductId, config.token);
  if (full?.isArchived === true) {
    webflowLog("info", { event: "syncFurnitureEcommerceSku.skipped", reason: "product_archived", webflowProductId });
    return;
  }
  const skuContext = {
    qty: context.qty,
    previousQty: context.previousQty,
    webflowBeforeMark: context.webflowBeforeMark,
  };
  if (furnitureSkuImageSyncShouldSkip(full, product, skuContext)) {
    const soldReason = furnitureSoldOrMarkingSoldReason({
      webflowProduct: full,
      shopifyProduct: product,
      qty: skuContext.qty,
      previousQty: skuContext.previousQty,
      webflowBeforeMark: skuContext.webflowBeforeMark,
    });
    webflowLog("info", {
      event: "syncFurnitureEcommerceSku.skipped",
      reason: "sold_or_marking_sold",
      soldReason,
      webflowProductId,
      shopifyProductId: product?.id,
      shopifyStatus: product?.status || null,
      shopifyQty: skuContext.qty ?? getPrimaryVariantInventoryQuantity(product),
      imageCount: Array.isArray(product?.images) ? product.images.filter((i) => i?.src).length : 0,
    });
    return;
  }
  const skus = full?.skus ?? [];
  const defaultSku = skus[0];
  if (!defaultSku?.id) {
    webflowLog("warn", { event: "syncFurnitureEcommerceSku.skipped", reason: "no_default_sku", webflowProductId, skusCount: skus.length });
    return;
  }
  const price = product.variants?.[0]?.price;
  const priceCents = price != null && price !== "" ? Math.round(parseFloat(price) * 100) : null;
  const dimensions = getDimensionsFromProduct(product);
  const allImages = (product.images || []).map((img) => img.src);
  const mainImageUrl = allImages[0] || null;
  const moreImagesUrls = allImages.slice(1);

  const existingFd = defaultSku.fieldData || {};
  const previousPriceCents = webflowSkuMoneyFieldToCents(existingFd.price);
  const compareSlug = getFurnitureSkuCompareAtSlug();
  const existingCompareAtCents = webflowSkuMoneyFieldToCents(existingFd[compareSlug]);

  const fieldData = {
    price: priceCents != null ? { value: priceCents, unit: "USD" } : null,
    ...skuDimensionFields(dimensions),
    "main-image": mainImageUrl ? { url: mainImageUrl } : null,
    "more-images": moreImagesUrls.length > 0 ? moreImagesUrls.slice(0, 10).map((url) => (url ? { url } : null)).filter(Boolean) : null,
  };

  applyFurnitureSkuCompareAtField(
    fieldData,
    compareSlug,
    priceCents,
    previousPriceCents,
    existingCompareAtCents,
    {
      webflowProductId,
      shopifyProductId: product?.id,
    }
  );

  // Effective compare-at after this sync (cleared, newly set, or preserved).
  let compareAtCents = existingCompareAtCents;
  if (Object.prototype.hasOwnProperty.call(fieldData, compareSlug)) {
    compareAtCents =
      fieldData[compareSlug] == null ? null : webflowSkuMoneyFieldToCents(fieldData[compareSlug]);
  }
  const pricingHints = {
    priceCents,
    previousPriceCents,
    compareAtCents,
    existingCompareAtCents,
  };

  if (isSkuImageImportBlocked(config.siteId, webflowProductId)) {
    delete fieldData["main-image"];
    delete fieldData["more-images"];
  }

  const mergedFd = sanitizeSkuNumericFields({ ...existingFd, ...fieldData });
  if (skuFieldDataEffectivelyEqual(mergedFd, existingFd)) {
    webflowLog("info", {
      event: "syncFurnitureEcommerceSku.skipped",
      reason: "sku_field_data_unchanged",
      webflowProductId,
      shopifyProductId: product?.id,
    });
    return pricingHints;
  }

  await updateWebflowEcommerceSku(config.siteId, webflowProductId, defaultSku.id, mergedFd, config.token, {
    webflowProduct: full,
    webflowBeforeMark: context.webflowBeforeMark,
    shopifyProduct: product,
    qty: context.qty,
    previousQty: context.previousQty,
  });
  webflowLog("info", { event: "syncFurnitureEcommerceSku.exit", webflowProductId, skuId: defaultSku.id });
  return pricingHints;
}

/** Archive an ecommerce product (soft-delete) so it no longer appears in the furniture store. */
async function archiveWebflowEcommerceProduct(siteId, productId, token) {
  if (!siteId || !productId || !token) return;
  const full = await getWebflowEcommerceProductById(siteId, productId, token);
  if (!full) return;
  if (full.isArchived === true) {
    webflowLog("info", { event: "archive.ecommerce_skip_already_archived", productId });
    return;
  }
  const productFieldData = full.fieldData || {};
  const skuFieldData = full?.skus?.[0]?.fieldData ?? {};
  const url = `https://api.webflow.com/v2/sites/${siteId}/products/${productId}`;
  const body = {
    product: { fieldData: productFieldData, isArchived: true },
    sku: { fieldData: skuFieldData },
  };
  webflowLog("info", { event: "archive.ecommerce", productId, message: "Archiving mistaken furniture product" });
  await axios.patch(url, body, {
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
  });
}

/** Unarchive a furniture ecommerce product when it returns to the Furniture vertical (e.g. after FH tag). */
async function unarchiveWebflowEcommerceProduct(siteId, productId, token) {
  if (!siteId || !productId || !token) return null;
  const full = await getWebflowEcommerceProductById(siteId, productId, token);
  if (!full) return null;
  if (full.isArchived !== true) {
    webflowLog("info", { event: "unarchive.ecommerce_skip_not_archived", productId });
    return full;
  }
  const productFieldData = full.fieldData || {};
  const skuFieldData = full?.skus?.[0]?.fieldData ?? {};
  const url = `https://api.webflow.com/v2/sites/${siteId}/products/${productId}`;
  const body = {
    product: { fieldData: productFieldData, isArchived: false },
    sku: { fieldData: skuFieldData },
  };
  webflowLog("info", {
    event: "unarchive.ecommerce",
    productId,
    message: "Reactivating archived furniture listing",
  });
  await axios.patch(url, body, {
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
  });
  const refreshed = await getWebflowEcommerceProductById(siteId, productId, token);
  return refreshed || { ...full, isArchived: false };
}

function shouldReactivateArchivedFurnitureListing(qty) {
  return !shopifyQtySaysSold(qty);
}

async function reactivateArchivedFurnitureIfNeeded({
  config,
  existing,
  shopifyProductId,
  productTitle,
  qty,
}) {
  if (!existing || existing.isArchived !== true) return { existing, reactivated: false };
  if (!config?.siteId || !config?.token) return { existing, reactivated: false };
  if (!shouldReactivateArchivedFurnitureListing(qty)) return { existing, reactivated: false };
  const refreshed = await unarchiveWebflowEcommerceProduct(config.siteId, existing.id, config.token);
  webflowLog("info", {
    event: "furniture.unarchived_on_tag_return",
    shopifyProductId,
    productTitle,
    webflowId: existing.id,
    message: "Archived furniture copy reactivated — item back on Furniture with stock",
  });
  return { existing: refreshed || { ...existing, isArchived: false }, reactivated: true };
}

/**
 * Remove a Furniture ecommerce product (duplicate / wrong-vertical cleanup).
 * Tries DELETE first; on failure (405/501/network, etc.) falls back to archive (known to work on Webflow).
 * 404 on DELETE = already removed.
 */
async function deleteWebflowEcommerceProduct(siteId, productId, token) {
  if (!siteId || !productId || !token) return;
  const url = `https://api.webflow.com/v2/sites/${siteId}/products/${productId}`;
  let googleOfferId = null;
  try {
    const pre = await getWebflowEcommerceProductById(siteId, productId, token);
    const fd = pre?.fieldData || {};
    const slug = String(fd["shopify-slug-2"] || fd.slug || "").trim();
    googleOfferId = googleOfferIdFromSlugOrHandle(slug, fd["shopify-product-id"] || productId);
  } catch {
    googleOfferId = null;
  }
  try {
    await axios.delete(url, {
      headers: { Authorization: `Bearer ${token}`, accept: "application/json" },
    });
    webflowLog("info", { event: "delete.ecommerce_product", productId, message: "Furniture ecommerce product deleted" });
    if (googleOfferId) await deleteGoogleMerchantFurnitureByOfferId(googleOfferId, "webflow_delete");
  } catch (err) {
    const status = err.response?.status;
    if (status === 404) {
      // Webflow can return 404 RouteNotFound on DELETE while product still exists.
      // Verify with GET before deciding it's gone.
      const stillExists = await getWebflowEcommerceProductById(siteId, productId, token);
      if (!stillExists) {
        webflowLog("info", {
          event: "delete.ecommerce_already_gone",
          productId,
          message: "Product already deleted or missing",
        });
        if (googleOfferId) await deleteGoogleMerchantFurnitureByOfferId(googleOfferId, "webflow_delete_already_gone");
        return;
      }
      webflowLog("warn", {
        event: "delete.ecommerce_delete_404_but_exists",
        productId,
        message: "DELETE returned 404 but product still exists; falling back to archive",
      });
      await archiveWebflowEcommerceProduct(siteId, productId, token);
      if (googleOfferId) await deleteGoogleMerchantFurnitureByOfferId(googleOfferId, "webflow_archive_fallback_404");
      return;
    }
    const msg = err.response?.data?.message || err.message || String(err);
    webflowLog("warn", {
      event: "delete.ecommerce_fallback_archive",
      productId,
      status: status ?? null,
      message: msg,
    });
    await archiveWebflowEcommerceProduct(siteId, productId, token);
    if (googleOfferId) await deleteGoogleMerchantFurnitureByOfferId(googleOfferId, "webflow_archive_fallback");
  }
}

/** Delete a CMS collection item (e.g. remove from Luxury when product is actually furniture). */
async function deleteWebflowCollectionItem(collectionId, itemId, token) {
  if (!collectionId || !itemId || !token) return;
  const url = `https://api.webflow.com/v2/collections/${collectionId}/items/${itemId}`;
  webflowLog("info", { event: "delete.cms_item", collectionId, itemId, message: "Removing duplicate from other vertical" });
  await axios.delete(url, {
    headers: { Authorization: `Bearer ${token}`, accept: "application/json" },
  });
}

/* ======================================================
   SHOPIFY — AUTO PUBLISH TO CHANNELS
====================================================== */

const SHOPIFY_GRAPHQL_URL = `https://${process.env.SHOPIFY_STORE}.myshopify.com/admin/api/2024-01/graphql.json`;
const SHOPIFY_WRITE_MAX_ATTEMPTS = Math.max(5, parseInt(process.env.SHOPIFY_WRITE_MAX_ATTEMPTS || "5", 10) || 5);
const SHOPIFY_WRITE_BASE_BACKOFF_MS = Math.max(500, parseInt(process.env.SHOPIFY_WRITE_BASE_BACKOFF_MS || "2000", 10) || 2000);

function isRetryableShopifyWriteError(err) {
  const status = err?.response?.status;
  if ([429, 500, 502, 503, 504].includes(status)) return true;
  const code = String(err?.code || "").toUpperCase();
  return (
    code === "ECONNABORTED" ||
    code === "ETIMEDOUT" ||
    code === "ECONNRESET" ||
    code === "EAI_AGAIN" ||
    code === "ENOTFOUND"
  );
}

/** Product deleted or sold off Shopify — retries and failure emails are not actionable. */
function isShopifyProductGoneError(err) {
  if (err?.response?.status === 404) return true;
  const msg = String(err?.message || "").toLowerCase();
  return (
    msg.includes("does not exist") ||
    msg.includes("product not found") ||
    msg.includes("resource not found") ||
    msg.includes("not found")
  );
}

function shopifyRetryDelayMs(err, attemptIndex) {
  const headers = err?.response?.headers;
  const raw = headers?.["retry-after"] ?? headers?.["Retry-After"];
  if (raw != null) {
    const sec = parseInt(String(raw).trim(), 10);
    if (Number.isFinite(sec) && sec > 0) return Math.min(sec * 1000, 120_000);
  }
  return Math.min(SHOPIFY_WRITE_BASE_BACKOFF_MS * attemptIndex, 30_000);
}

async function postShopifyGraphqlWithRetry(body, op, meta = {}) {
  let lastErr = null;
  for (let attempt = 1; attempt <= SHOPIFY_WRITE_MAX_ATTEMPTS; attempt++) {
    try {
      return await axios.post(
        SHOPIFY_GRAPHQL_URL,
        body,
        {
          headers: {
            "X-Shopify-Access-Token": process.env.SHOPIFY_ACCESS_TOKEN,
            "Content-Type": "application/json",
          },
        }
      );
    } catch (err) {
      lastErr = err;
      const retryable = isRetryableShopifyWriteError(err);
      if (retryable && attempt < SHOPIFY_WRITE_MAX_ATTEMPTS) {
        const waitMs = shopifyRetryDelayMs(err, attempt);
        webflowLog("warn", {
          event: "shopify.graphql.retry",
          op,
          attempt,
          waitMs,
          status: err?.response?.status ?? null,
          message: (err?.message || "").slice(0, 280),
          ...meta,
        });
        await sleep(waitMs);
        continue;
      }
      err._retryAttempts = attempt;
      throw err;
    }
  }
  if (lastErr) lastErr._retryAttempts = SHOPIFY_WRITE_MAX_ATTEMPTS;
  throw lastErr || new Error(`Shopify GraphQL failed for ${op}`);
}

let cachedPublicationIds = null;

async function getPublicationIds() {
  if (cachedPublicationIds) return cachedPublicationIds;

  const query = `
    {
      publications(first: 20) {
        edges {
          node {
            id
            name
          }
        }
      }
    }
  `;

  const resp = await axios.post(
    SHOPIFY_GRAPHQL_URL,
    { query },
    {
      headers: {
        "X-Shopify-Access-Token": process.env.SHOPIFY_ACCESS_TOKEN,
        "Content-Type": "application/json",
      },
    }
  );

  const all = resp.data?.data?.publications?.edges || [];

  cachedPublicationIds = all
    .filter((e) => {
      const n = e.node.name.toLowerCase();
      return (
        n.includes("online") ||
        n.includes("instagram") ||
        n.includes("facebook") ||
        n.includes("shop") ||
        n.includes("buy button")
      );
    })
    .map((e) => e.node.id);

  return cachedPublicationIds;
}

async function publishToSalesChannels(productId) {
  const pubIds = await getPublicationIds();
  for (const publicationId of pubIds) {
    const mutation = `
      mutation {
        publishablePublish(
          id: "gid://shopify/Product/${productId}"
          input: { publicationId: "${publicationId}" }
        ) {
          userErrors { message }
        }
      }
    `;

    try {
      await axios.post(
        SHOPIFY_GRAPHQL_URL,
        { query: mutation },
        {
          headers: {
            "X-Shopify-Access-Token": process.env.SHOPIFY_ACCESS_TOKEN,
            "Content-Type": "application/json",
          },
        }
      );
    } catch (err) {
      webflowLog("error", { event: "publishing.error", message: err.message, responseData: err.response?.data });
    }
  }
}

/* ======================================================
   SHOPIFY — WRITE METAFIELDS (department, category, vertical, dimensions_status)
   Traxia ecommerce tags are the taxonomy source of truth for DECIDING taxonomy,
   but the resolved taxonomy is written to BOTH Shopify and Webflow so they match.
   Department = parent (Furniture & Home | Luxury Goods). Category = child (Living Room, Handbags, etc.).
   Furniture & Home and Luxury Goods are mutually exclusive: furniture gets furniture_and_home = category, luxury_goods = "";
   luxury gets furniture_and_home = "", luxury_goods = category. Collection rules use these.
   Override Furniture & Home metafield: FURNITURE_AND_HOME_METAFIELD_NAMESPACE, FURNITURE_AND_HOME_METAFIELD_KEY
====================================================== */
const FURNITURE_AND_HOME_NAMESPACE = (process.env.FURNITURE_AND_HOME_METAFIELD_NAMESPACE || "custom").trim() || "custom";
const FURNITURE_AND_HOME_KEY = (process.env.FURNITURE_AND_HOME_METAFIELD_KEY || "furniture_category").trim() || "furniture_category";

async function updateShopifyMetafields(productId, { department, category, vertical, dimensionsStatus }) {
  const ownerId = `gid://shopify/Product/${productId}`;
  const dept = department ?? "";
  const cat = category ?? "";
  const vert = vertical ?? "luxury";
  const isFurniture = dept === "Furniture & Home";
  // "category" metafield only accepts luxury options (Handbags, Totes, etc.). Furniture uses furniture_and_home only.
  const metafields = [
    { ownerId, key: "department", namespace: "custom", type: "single_line_text_field", value: dept },
    ...(!isFurniture ? [{ ownerId, key: "category", namespace: "custom", type: "single_line_text_field", value: cat || "Other " }] : []),
    { ownerId, key: "vertical", namespace: "custom", type: "single_line_text_field", value: vert },
    { ownerId, key: "product_type_group", namespace: "custom", type: "single_line_text_field", value: dept },
    // Furniture & Home: Living Room, Bedroom, Accessories, etc. (use env vars if your store's definition differs)
    ...(isFurniture ? [{ ownerId, key: FURNITURE_AND_HOME_KEY, namespace: FURNITURE_AND_HOME_NAMESPACE, type: "single_line_text_field", value: cat || "Accessories" }] : []),
    // luxury_goods: Handbags, Other , etc. (Luxury Goods dropdown)
    ...(!isFurniture ? [{ ownerId, key: "luxury_goods", namespace: "custom", type: "single_line_text_field", value: cat || "Other " }] : []),
  ].filter((m) => m.value != null && String(m.value).trim() !== "");
  if (dimensionsStatus != null && String(dimensionsStatus).trim() !== "") {
    metafields.push({
      ownerId,
      key: "dimensions_status",
      namespace: "custom",
      type: "single_line_text_field",
      value: dimensionsStatus,
    });
  }
  if (!metafields.length) return;

  const mutation = `
    mutation MetafieldsSet($metafields: [MetafieldsSetInput!]!) {
      metafieldsSet(metafields: $metafields) {
        metafields { key value }
        userErrors { field message }
      }
    }
  `;
  const res = await postShopifyGraphqlWithRetry(
    { query: mutation, variables: { metafields } },
    "metafieldsSet",
    { productId }
  );
  const errors = res.data?.data?.metafieldsSet?.userErrors ?? [];
  if (errors.length > 0) {
    const msg = errors.map((e) => `${e.field}: ${e.message}`).join("; ");
    webflowLog("error", {
      event: "metafields_set.user_errors",
      productId,
      userErrors: errors,
      furnitureMetafield: isFurniture ? { namespace: FURNITURE_AND_HOME_NAMESPACE, key: FURNITURE_AND_HOME_KEY, value: cat || "Accessories" } : null,
      hint: "If Furniture & Home fails: check Shopify Settings → Custom data → Products for the metafield's exact namespace and key, then set FURNITURE_AND_HOME_METAFIELD_NAMESPACE and FURNITURE_AND_HOME_METAFIELD_KEY.",
    });
    throw new Error(`Shopify metafieldsSet failed: ${msg}`);
  }
  if (!isFurniture) {
    await deleteShopifyMetafields(productId, [
      { namespace: FURNITURE_AND_HOME_NAMESPACE, key: FURNITURE_AND_HOME_KEY },
      { namespace: "custom", key: "dimensions_status" },
    ]);
  }
}

async function deleteShopifyMetafields(productId, keys) {
  const ownerId = `gid://shopify/Product/${productId}`;
  const metafields = (keys || [])
    .map(({ namespace, key }) => ({
      ownerId,
      namespace: String(namespace || "").trim(),
      key: String(key || "").trim(),
    }))
    .filter((m) => m.namespace && m.key);
  if (!metafields.length) return;
  const mutation = `
    mutation MetafieldsDelete($metafields: [MetafieldIdentifierInput!]!) {
      metafieldsDelete(metafields: $metafields) {
        deletedMetafields { key namespace }
        userErrors { field message }
      }
    }
  `;
  const res = await postShopifyGraphqlWithRetry(
    { query: mutation, variables: { metafields } },
    "metafieldsDelete",
    { productId }
  );
  const errors = res.data?.data?.metafieldsDelete?.userErrors ?? [];
  if (errors.length > 0) {
    webflowLog("warn", {
      event: "metafields_delete.user_errors",
      productId,
      userErrors: errors,
    });
  }
}

/* ======================================================
   SHOPIFY — WRITE our logic TO Shopify (vendor, productType, tags)
   Ecommerce tags (FH/LG + category letters) decide taxonomy; we WRITE the resolved
   department/category back to Shopify so Shopify matches Webflow. Tags = department + category.
   The Traxia ecommerce tags themselves (FH, LG, E COMMERCE …) are never touched —
   mergeProductTagsForSync must never strip or flip FH/LG.
====================================================== */
const SYNC_DEPARTMENT_TAGS = ["Furniture & Home", "Luxury Goods"];
/** Shorthand tags merchants or old setups use — we strip these whenever we rewrite department/category so they do not fight automation (e.g. "Luxury" vs "Luxury Goods"). */
const LEGACY_VERTICAL_SHORTHAND_TAGS = ["Luxury", "Furniture"];
const SYNC_CATEGORY_TAGS = [
  "Living Room", "Dining Room", "Office Den", "Rugs", "Art / Mirrors", "Bedroom", "Accessories", "Outdoor / Patio", "Lighting",
  "Handbags", "Totes", "Crossbody", "Wallets", "Backpacks", "Luggage", "Scarves", "Belts",
  "Necklaces", "Rings", "Bracelets", "Earrings", "Other Jewelry", "Jewelry",
  "Small Bags", "Other ", "Other",
  "Recently Sold",
];
function mergeProductTagsForSync(existingTags, department, category) {
  const existing = Array.isArray(existingTags) ? existingTags : (typeof existingTags === "string" ? existingTags.split(",").map((s) => s.trim()).filter(Boolean) : []);
  const toRemove = new Set([...SYNC_DEPARTMENT_TAGS, ...SYNC_CATEGORY_TAGS].map((t) => t.trim()).filter(Boolean));
  const shorthandRemoveLower = new Set(LEGACY_VERTICAL_SHORTHAND_TAGS.map((t) => String(t).trim().toLowerCase()).filter(Boolean));
  const kept = existing.filter((t) => {
    const s = String(t).trim();
    // Never strip Traxia FH/LG vertical locks or single category letters (R, H, B, …).
    const upper = s.toUpperCase();
    if (upper === ECOMMERCE_VERTICAL_TAG_FURNITURE || upper === ECOMMERCE_VERTICAL_TAG_LUXURY) return true;
    if (/^(NK|RG|BR|ER|OJ|[A-Z])$/i.test(s)) return true;
    if (toRemove.has(s)) return false;
    if (shorthandRemoveLower.has(s.toLowerCase())) return false;
    return true;
  });
  const toAdd = [department, category].filter((v) => v != null && String(v).trim() !== "");
  const combined = [...kept];
  for (const tag of toAdd) {
    const t = String(tag).trim();
    if (t && !combined.includes(t)) combined.push(t);
  }
  return combined;
}

async function updateShopifyVendorAndType(productId, brandValue, productType, existingTags, department, category, descriptionHtml, currentStatus) {
  const mutation = `
    mutation UpdateProduct($input: ProductInput!) {
      productUpdate(input: $input) {
        product {
          id
          vendor
          productType
          tags
          descriptionHtml
        }
        userErrors {
          field
          message
        }
      }
    }
  `;

  const input = {
    id: `gid://shopify/Product/${productId}`,
    vendor: brandValue || "Unknown",
  };
  if (productType != null && String(productType).trim() !== "") {
    input.productType = String(productType).trim();
  }
  if (department != null && category != null) {
    input.tags = mergeProductTagsForSync(existingTags ?? [], department, category);
  }
  // Only update description if explicitly provided (not null and not empty)
  if (descriptionHtml != null && String(descriptionHtml).trim() !== "") {
    input.descriptionHtml = String(descriptionHtml).trim();
  }
  // Same publish rule as listing writes: a draft product this sync touches goes Active.
  // Already-active is omitted so the echo webhook does not rewrite status.
  if (shopifyListingPublishStatus(currentStatus) === "active") {
    input.status = "ACTIVE";
  }
  const variables = { input };

  const res = await postShopifyGraphqlWithRetry(
    { query: mutation, variables },
    "productUpdate",
    { productId }
  );
  const errors = res.data?.data?.productUpdate?.userErrors ?? [];
  if (errors.length > 0) {
    const msg = errors.map((e) => `${e.field}: ${e.message}`).join("; ");
    webflowLog("error", { event: "product_update.user_errors", productId, userErrors: errors });
    throw new Error(`Shopify productUpdate failed: ${msg}`);
  }
}

/* ======================================================
   SHOPIFY — REPLACE "CONDITION" WITH "TITLE" (Furniture only)
   Replaces "Condition" option with "Title: Default Title" for Furniture & Home products.
   This satisfies Shopify's requirement for at least one option while being eBay-compatible.
====================================================== */
async function removeConditionOptionIfFurniture(product) {
  const productId = String(product.id);
  
  // Check if product has options
  if (!product.options || !Array.isArray(product.options) || product.options.length === 0) {
    webflowLog("info", { event: "condition_option.skip", shopifyProductId: productId, reason: "no_options" });
    return;
  }

  // Find "Condition" option
  const conditionOption = product.options.find(opt => 
    opt && opt.name && String(opt.name).toLowerCase() === "condition"
  );

  if (!conditionOption || !conditionOption.id) {
    webflowLog("info", { event: "condition_option.skip", shopifyProductId: productId, reason: "condition_not_found" });
    return;
  }

  // First, query the product to get the ProductOptionValue IDs
  const queryProduct = `
    query getProduct($id: ID!) {
      product(id: $id) {
        options {
          id
          name
          optionValues {
            id
            name
          }
        }
      }
    }
  `;

  let optionValueIds = [];
  try {
    const queryRes = await axios.post(
      SHOPIFY_GRAPHQL_URL,
      { 
        query: queryProduct, 
        variables: { id: `gid://shopify/Product/${productId}` } 
      },
      {
        headers: {
          "X-Shopify-Access-Token": process.env.SHOPIFY_ACCESS_TOKEN,
          "Content-Type": "application/json",
        },
      }
    );

    const productData = queryRes.data?.data?.product;
    const conditionOptionData = productData?.options?.find(opt => 
      opt.name && String(opt.name).toLowerCase() === "condition"
    );

    if (conditionOptionData?.optionValues) {
      optionValueIds = conditionOptionData.optionValues.map(ov => ov.id);
    }
  } catch (err) {
    webflowLog("error", {
      event: "condition_option.query_error",
      shopifyProductId: productId,
      message: err.message
    });
    return;
  }

  if (optionValueIds.length === 0) {
    webflowLog("warn", {
      event: "condition_option.no_values",
      shopifyProductId: productId,
      optionId: conditionOption.id
    });
    return;
  }

  // Build the optionValuesToUpdate array with actual IDs
  const optionValuesToUpdate = optionValueIds.map(id => ({
    id,
    name: "Default Title"
  }));

  // Strategy: Use productOptionUpdate to rename option and update all its values
  const mutation = `
    mutation productOptionUpdate(
      $productId: ID!,
      $option: OptionUpdateInput!,
      $optionValuesToUpdate: [OptionValueUpdateInput!]
    ) {
      productOptionUpdate(
        productId: $productId,
        option: $option,
        optionValuesToUpdate: $optionValuesToUpdate
      ) {
        product {
          id
          options {
            id
            name
            values
          }
        }
        userErrors {
          field
          message
          code
        }
      }
    }
  `;

  const variables = {
    productId: `gid://shopify/Product/${productId}`,
    option: {
      id: `gid://shopify/ProductOption/${conditionOption.id}`,
      name: "Title"
    },
    optionValuesToUpdate
  };

  try {
    const res = await axios.post(
      SHOPIFY_GRAPHQL_URL,
      { query: mutation, variables },
      {
        headers: {
          "X-Shopify-Access-Token": process.env.SHOPIFY_ACCESS_TOKEN,
          "Content-Type": "application/json",
        },
      }
    );

    const data = res.data?.data?.productOptionUpdate;
    const userErrors = data?.userErrors ?? [];

    if (userErrors.length > 0) {
      webflowLog("warn", {
        event: "condition_option.update_errors",
        shopifyProductId: productId,
        optionId: conditionOption.id,
        userErrors
      });
      return;
    }

    const updatedProduct = data?.product;
    if (updatedProduct) {
      webflowLog("info", {
        event: "condition_option.replaced_with_title",
        shopifyProductId: productId,
        oldOptionId: conditionOption.id,
        newOptions: updatedProduct.options
      });
    } else {
      webflowLog("info", {
        event: "condition_option.update_success_no_return",
        shopifyProductId: productId,
        optionId: conditionOption.id,
        message: "Update likely succeeded but Shopify didn't return product data"
      });
    }
  } catch (err) {
    // Log but don't throw - don't fail the entire sync for this
    webflowLog("error", {
      event: "condition_option.update_error",
      shopifyProductId: productId,
      optionId: conditionOption.id,
      message: err.message,
      status: err.response?.status,
      responseData: err.response?.data
    });
  }
}

/* ======================================================
   HASH FOR CHANGE DETECTION
   Includes dimensions (variant + metafields + tag lines) so dimension changes still invalidate the fast path.
   body_html is normalized (collapse whitespace) so Shopify formatting drift doesn't cause false "changed".
   taxonomyVersion: bump this when category/vertical logic changes so all items resync once (27 = jewelry exempt from oversize-dimension furniture rule; opera/long necklaces stay Luxury).
   Image URLs strip query strings (CDN signature / width params often rotate without a real asset change).
   Price and dimensions are normalized so "199.0" vs "199.00" or float noise doesn't churn the cache.
====================================================== */
function normalizeHtmlForHash(html) {
  if (html == null || typeof html !== "string") return html;
  return html.replace(/\s+/g, " ").trim();
}

/** Shopify CDN URLs often gain/lose ?v= / width= params between requests — same asset, different string. */
function normalizeShopifyImageSrcForHash(src) {
  if (src == null || typeof src !== "string") return "";
  const s = src.trim();
  if (!s) return "";
  const q = s.indexOf("?");
  return (q >= 0 ? s.slice(0, q) : s).trim();
}

/** Variant price string vs number parity so hash matches across Shopify payloads. */
function normalizePriceForHash(raw) {
  if (raw == null || raw === "") return null;
  const n = Number(String(raw).replace(/[^0-9.-]/g, ""));
  if (!Number.isFinite(n)) return String(raw).trim();
  return Math.round(n * 100) / 100;
}

/** Limit float jitter from metafields/tag parsing (79.999 vs 80). */
function normalizeDimsForHash(dims) {
  if (!dims || typeof dims !== "object") return { weight: null, width: null, height: null, length: null };
  const r = (x) => {
    if (x == null || x === "") return null;
    const n = Number(x);
    if (!Number.isFinite(n)) return null;
    return Math.round(n * 1000) / 1000;
  };
  return {
    width: r(dims.width),
    height: r(dims.height),
    length: r(dims.length),
    weight: r(dims.weight),
  };
}

/** Shopify often sends inventory as number or string; null = unknown / not tracked on variant. */
function normalizeInventoryQty(raw) {
  if (raw == null || raw === "") return null;
  const n = Number(raw);
  return Number.isNaN(n) ? null : n;
}

/** First variant only (same as rest of sync). Used for sold detection and shopifyHash. */
function getPrimaryVariantInventoryQuantity(product) {
  return normalizeInventoryQty(product?.variants?.[0]?.inventory_quantity);
}

/** Tags sorted/deduped so reordering tags does not churn hashes; used for classification skip logic. */
function tagsFingerprintForHash(product) {
  const raw = getProductTagsArray(product).map((x) => String(x).trim()).filter(Boolean);
  return [...new Set(raw)].sort((a, b) => a.localeCompare(b, undefined, { sensitivity: "base" })).join("\x1e");
}

function shopifyHash(product) {
  const dimensions = normalizeDimsForHash(getDimensionsFromProduct(product));
  const jewelryReclassVersion = isJewelryProduct(product?.title || "", product?.body_html || "", product) ? 2 : 0;
  // Sort image URLs so Shopify API order changes do not invalidate the hash every sync (was causing full Webflow passes).
  const imagesStable = (product.images || [])
    .map((i) => normalizeShopifyImageSrcForHash(i?.src))
    .filter(Boolean)
    .sort((a, b) => a.localeCompare(b, undefined, { sensitivity: "base" }));
  return {
    title: (product.title || "").trim(),
    vendor: product.vendor,
    product_type: (product.product_type || "").trim(),
    tagsKey: tagsFingerprintForHash(product),
    body_html: normalizeHtmlForHash(product.body_html),
    price: normalizePriceForHash(product.variants?.[0]?.price),
    qty: getPrimaryVariantInventoryQuantity(product),
    images: imagesStable,
    slug: product.handle,
    dimensions,
    taxonomyVersion: 27,
    jewelryReclassVersion,
  };
}

/** Inputs that drive vertical + category LLMs; any change must rerun classification (not only Webflow display fields). */
function contentHashForLLM(product) {
  const jewelryReclassVersion = isJewelryProduct(product?.title || "", product?.body_html || "", product) ? 2 : 0;
  return {
    title: (product.title || "").trim(),
    product_type: (product.product_type || "").trim(),
    tagsKey: tagsFingerprintForHash(product),
    body_html: normalizeHtmlForHash(product.body_html),
    taxonomyVersion: 27,
    jewelryReclassVersion,
  };
}

/* ======================================================
   CATEGORY DETECTOR
====================================================== */
function detectCategory(title) {
  if (!title) return "Other ";
  const normalized = title.toLowerCase();
  for (const [category, keywords] of Object.entries(CATEGORY_KEYWORDS)) {
    for (const kw of keywords) {
      if (normalized.includes(kw.toLowerCase())) return category;
    }
  }
  return "Other ";
}

/* ======================================================
   MAP CATEGORY TO SHOPIFY METAFIELD VALUES
   (Shopify dropdown requires exact matches)
====================================================== */
function mapCategoryForShopify(category) {
  const jewelryNorm = normalizeLuxuryJewelryCategory(category);
  if (jewelryNorm) return jewelryNorm;

  const map = {
    Handbags: "Handbags",
    Totes: "Totes",
    Crossbody: "Crossbody",
    Wallets: "Wallets",
    Backpacks: "Backpacks",
    Luggage: "Luggage",
    Scarves: "Scarves",
    Belts: "Belts",
    Necklaces: "Necklaces",
    Rings: "Rings",
    Bracelets: "Bracelets",
    Earrings: "Earrings",
    "Other Jewelry": "Other Jewelry",
    Jewelry: "Other Jewelry",
    Accessories: "Accessories",
    "Small Bags": "Small Bags",

    // EVERYTHING ELSE must map to "Other " WITH TRAILING SPACE
    default: "Other ",
  };

  return map[category] || map.default;
}

const FURNITURE_ECOMMERCE_LETTER_TO_CATEGORY = {
  A: "Art / Mirrors",
  B: "Bedroom",
  D: "Dining Room",
  L: "Living Room",
  O: "Office Den",
  R: "Rugs",
  X: "Accessories",
  P: "Outdoor / Patio",
  G: "Lighting",
};

const LUXURY_ECOMMERCE_LETTER_TO_CATEGORY = {
  A: "Accessories",
  B: "Backpacks",
  C: "Crossbody",
  H: "Handbags",
  L: "Luggage",
  O: "Other ",
  S: "Small Bags",
  T: "Totes",
  J: "Other Jewelry",
  R: "Scarves",
  E: "Belts",
  W: "Wallets",
};

/** Two-letter luxury jewelry tags (NK, RG, BR, ER, OJ). Checked before single-letter tags. */
const LUXURY_JEWELRY_ECOMMERCE_TAG_TO_CATEGORY = {
  NK: "Necklaces",
  RG: "Rings",
  BR: "Bracelets",
  ER: "Earrings",
  OJ: "Other Jewelry",
};

const LUXURY_JEWELRY_CATEGORIES = ["Necklaces", "Rings", "Bracelets", "Earrings", "Other Jewelry"];

function isLuxuryJewelryCategory(category) {
  const c = String(category || "").trim();
  if (/^jewelry$/i.test(c)) return true;
  return LUXURY_JEWELRY_CATEGORIES.includes(c);
}

function normalizeLuxuryJewelryCategory(category) {
  const c = String(category || "").trim();
  if (!c) return null;
  if (/^jewelry$/i.test(c)) return "Other Jewelry";
  if (LUXURY_JEWELRY_CATEGORIES.includes(c)) return c;
  return null;
}

/**
 * Traxia e-commerce tags (see ecommerceTags.js):
 *   LG → Luxury Goods (absolute vertical lock)
 *   FH → Furniture & Home (absolute vertical lock)
 * Single/two-letter category tags (A, H, NK, OJ, …) map after vertical is set.
 */
function extractEcommerceCategoryLettersFromTag(normalized) {
  if (!normalized) return [];

  const combined = normalized.match(
    /(?:^|(?:E[\s_-]?COMMERCE|ECOMMERCE)[^A-Z0-9]*)(?:FH|LG)[\s,./:-]+([A-Z])\b/
  );
  if (combined) return [combined[1]];

  if (isEcommerceVerticalOnlyTag(normalized)) return [];

  const direct = normalized.match(/^([A-Z])$/);
  if (direct) return [direct[1]];

  if (ECOMMERCE_TAG_PREFIX.test(normalized)) {
    if (new RegExp(`${ECOMMERCE_TAG_PREFIX.source}[^A-Z0-9]*(FH|LG)\\b`).test(normalized)) {
      return [];
    }
    const prefixed = normalized.match(
      /\b(?:E[\s_-]?COMMERCE|ECOMMERCE)\b[^A-Z0-9]*([A-Z])\b/
    );
    if (prefixed) return [prefixed[1]];
  }

  return [];
}

/** Letters extracted from one tag (0–1). Skips vertical-only tags like FH / Ecommerce FH. */
function getEcommerceCategoryLetterFromTags(tags, letterToCategoryMap) {
  if (!Array.isArray(tags) || !tags.length || !letterToCategoryMap) return null;

  const matched = [];
  for (const rawTag of tags) {
    const tag = String(rawTag || "").trim();
    if (!tag) continue;
    for (const letter of extractEcommerceCategoryLettersFromTag(tag.toUpperCase())) {
      if (letterToCategoryMap[letter]) matched.push(letter);
    }
  }

  return matched.length ? matched[matched.length - 1] : null;
}

/** Two-letter luxury jewelry tags (NK, RG, BR, ER, OJ) from one normalized tag string. */
function extractLuxuryJewelryEcommerceTagFromTag(normalized) {
  if (!normalized) return null;

  const jewelryCombined = normalized.match(
    /(?:^|(?:E[\s_-]?COMMERCE|ECOMMERCE)[^A-Z0-9]*)(?:FH|LG)?[\s,./:-]+(NK|RG|BR|ER|OJ)\b/
  );
  if (jewelryCombined) return jewelryCombined[1];

  const direct = normalized.match(/^(NK|RG|BR|ER|OJ)$/);
  if (direct) return direct[1];

  if (ECOMMERCE_TAG_PREFIX.test(normalized)) {
    const prefixed = normalized.match(/\b(?:E[\s_-]?COMMERCE|ECOMMERCE)\b[^A-Z0-9]*(NK|RG|BR|ER|OJ)\b/);
    if (prefixed) return prefixed[1];
  }

  return null;
}

function getFurnitureCategoryOverrideFromEcommerceTags(tags) {
  const letter = getEcommerceCategoryLetterFromTags(tags, FURNITURE_ECOMMERCE_LETTER_TO_CATEGORY);
  if (!letter) return null;
  const category = FURNITURE_ECOMMERCE_LETTER_TO_CATEGORY[letter];
  return category ? { letter, category } : null;
}

function getLuxuryCategoryOverrideFromEcommerceTags(tags) {
  if (!Array.isArray(tags) || !tags.length) return null;

  const jewelryMatched = [];
  const letterMatched = [];

  for (const rawTag of tags) {
    const tag = String(rawTag || "").trim();
    if (!tag) continue;
    const normalized = tag.toUpperCase();

    const jewelryTag = extractLuxuryJewelryEcommerceTagFromTag(normalized);
    if (jewelryTag && LUXURY_JEWELRY_ECOMMERCE_TAG_TO_CATEGORY[jewelryTag]) {
      jewelryMatched.push(jewelryTag);
    }

    for (const letter of extractEcommerceCategoryLettersFromTag(normalized)) {
      if (LUXURY_ECOMMERCE_LETTER_TO_CATEGORY[letter]) letterMatched.push(letter);
    }
  }

  if (jewelryMatched.length) {
    const tag = jewelryMatched[jewelryMatched.length - 1];
    return { letter: tag, category: LUXURY_JEWELRY_ECOMMERCE_TAG_TO_CATEGORY[tag] };
  }
  if (letterMatched.length) {
    const letter = letterMatched[letterMatched.length - 1];
    return { letter, category: LUXURY_ECOMMERCE_LETTER_TO_CATEGORY[letter] };
  }
  return null;
}

function getEcommerceClassification(product) {
  return getEcommerceClassificationFromTags(getProductTagsArray(product));
}

/**
 * LG / FH — absolute vertical lock from Traxia. The SINGLE SOURCE OF TRUTH.
 * Never overridden by LLM, classifier, dimensions, title, or Category: ACCESSORIES.
 * If both FH and LG appear (a tagging mistake), LG (Luxury) wins by documented,
 * order-independent precedence and `conflict` is set so the caller logs it.
 * See `.cursor/rules/vertical-classification.mdc`.
 */
function getHardFhLgVerticalLock(product) {
  const tags = getProductTagsArray(product);
  const verticalTag = getEcommerceVerticalOverrideFromTags(tags);
  if (!verticalTag) return null;
  return {
    vertical: verticalTag.vertical,
    tag: verticalTag.tag,
    conflict: Boolean(verticalTag.conflict),
    source: "hard_ecommerce_vertical_tag",
  };
}

/** Final rail: FH/LG always win. Call after every heuristic pass before Webflow/Shopify writes. */
function enforceAbsoluteFhLgVertical(product, vertical, shopifyProductId) {
  const lock = getHardFhLgVerticalLock(product);
  if (!lock) return { vertical, lock: null };
  if (vertical !== lock.vertical) {
    webflowLog("warn", {
      event: "vertical.enforced_hard_ecommerce_tag",
      shopifyProductId,
      productTitle: product?.title || "",
      previousVertical: vertical,
      vertical: lock.vertical,
      tag: lock.tag,
      message:
        lock.tag === ECOMMERCE_VERTICAL_TAG_LUXURY
          ? "LG tag is absolute — refusing furniture / classifier override"
          : "FH tag is absolute — refusing luxury / classifier override",
    });
  }
  return { vertical: lock.vertical, lock };
}

function getManualEcommerceVerticalLock(product) {
  const hardLock = getHardFhLgVerticalLock(product);
  if (hardLock) return hardLock;
  const tags = getProductTagsArray(product);
  if (productHasFurnitureAccessoriesCategoryTag(product)) {
    if (productMustBeLuxuryVertical(product) && !hasExplicitFurnitureVerticalTag(product)) {
      return null;
    }
    const verticalTag = getEcommerceVerticalOverrideFromTags(tags);
    if (verticalTag?.vertical !== "luxury" && !productHasJewelryCategoryTag(product)) {
      return {
        vertical: "furniture",
        tag: "ACCESSORIES",
        source: "traxia_category_accessories",
      };
    }
  }
  return null;
}

/** Legacy FH/LG cache stamp retained for compatibility with existing cache rows. */
function ecommerceVerticalTagStamp(tags) {
  const classification = getEcommerceClassificationFromTags(tags);
  return classification.conflicts.length ? "" : (classification.verticalTag ?? "");
}

/** Where the item already lives — cache row or live Webflow index (survives cache loss after deploy). */
function getExistingPlacedVertical(product, cacheEntry) {
  if (cacheEntry?.webflowId && cacheEntry?.vertical) {
    return { vertical: cacheEntry.vertical, source: "cache" };
  }
  const id = String(product?.id ?? "");
  if (id && furnitureProductIndex?.byShopifyId?.get(id)) {
    return { vertical: "furniture", source: "webflow_furniture_index" };
  }
  if (id && luxuryItemIndex?.byShopifyId?.get(id)) {
    return { vertical: "luxury", source: "webflow_luxury_index" };
  }
  return null;
}

function getExistingPlacedCategory(product, vertical) {
  const id = String(product?.id ?? "");
  if (!id) return null;
  const item =
    vertical === "furniture"
      ? furnitureProductIndex?.byShopifyId?.get(id)
      : luxuryItemIndex?.byShopifyId?.get(id);
  const raw = item?.fieldData?.category;
  if (vertical === "luxury") {
    const value = typeof raw === "string" ? raw.trim() : "";
    return value || null;
  }

  const ref =
    typeof raw === "string"
      ? raw.trim()
      : raw && typeof raw === "object"
        ? String(raw.id ?? raw.value ?? "").trim()
        : "";
  if (!ref) return null;
  for (const category of FURNITURE_TAXONOMY) {
    if (resolveFurnitureCategoryRef(category) === ref) return category;
  }
  return null;
}

/** Tagged products follow FH/LG only; untagged products retain best-guess behavior. */
function shouldAllowVerticalSwitch(product, cacheEntry, options = {}) {
  const placed = getExistingPlacedVertical(product, cacheEntry);
  if (!placed) return true;

  const classification = getEcommerceClassification(product);
  const ecommerceDecision = ecommerceTagsAuthorizeVerticalChange(
    classification,
    placed.vertical
  );
  if (ecommerceDecision != null) return ecommerceDecision;

  // Intake-first: once on Furniture & Home, keyword/title guesses (Santa "belt",
  // ACCESSORIES, etc.) must NEVER yank the item to Luxury / Handbags. Only an
  // explicit LG ecommerce tag (handled above) may authorize that switch.
  if (placed.vertical === "furniture" && !productHasLuxuryEcommerceTag(product)) {
    webflowLog("info", {
      event: "vertical.switch_blocked_intake_furniture",
      shopifyProductId: product?.id != null ? String(product.id) : null,
      productTitle: product?.title || "",
      placedVertical: placed.vertical,
      message:
        "Furniture placement stands — refusing Luxury switch without LG tag (Intake vertical is truth)",
    });
    return false;
  }

  // Untagged inventory keeps the existing best-guess behavior (other directions).
  if (options.forceReclassify === true) return true;
  const trigger = options.syncTrigger || "sync-all";
  if (trigger === "webhook" || trigger === "sync-by-ids") return true;
  return trigger !== "sync-all" && (!cacheEntry?.webflowId || !cacheEntry?.vertical);
}

/**
 * Furniture letter tags (esp. X Accessories) or Traxia ACCESSORIES without LG —
 * Intake/category truth. Keyword "belt"/bag cues must not invent Luxury.
 */
function productHasFurnitureCategoryAuthority(product) {
  if (!product) return false;
  if (productHasLuxuryEcommerceTag(product)) return false;
  if (getHardFhLgVerticalLock(product)?.vertical === "furniture") return true;
  if (hasExplicitFurnitureVerticalTag(product)) return true;
  if (productHasFurnitureAccessoriesCategoryTag(product)) return true;
  const tags = getProductTagsArray(product);
  // X is Furniture Accessories only (Luxury Accessories is A). Letter X ⇒ furniture.
  if (getFurnitureCategoryOverrideFromEcommerceTags(tags)?.letter === "X") return true;
  if (
    holidayHomeDecorFromText({
      title: product?.title || "",
      bodyHtml: product?.body_html || "",
      tags: tags.join(" "),
    })
  ) {
    return true;
  }
  return false;
}

/**
 * True when Furniture Webflow copy must not be deleted for a keyword Luxury guess.
 * Hard LG tag may still move the item; belt/description heuristics may not.
 * Also blocks first-write Luxury when Intake/category already says Furniture (FH/X).
 */
function refuseFurnitureToLuxuryKeywordMove(product, { previousVertical, detectedVertical } = {}) {
  if (String(detectedVertical || "").toLowerCase() !== "luxury") return false;
  if (getHardFhLgVerticalLock(product)?.vertical === "luxury") return false;
  if (productHasLuxuryEcommerceTag(product)) return false;
  if (productHasFurnitureCategoryAuthority(product)) return true;
  if (String(previousVertical || "").toLowerCase() !== "furniture") return false;
  return true;
}

/* ======================================================
   FURNITURE CATEGORY — detect + map to Shopify display
   Fallback: Accessories when no keyword matches.
   Uses word-boundary matching so "art" doesn't match "smart", "print" doesn't match "blueprint", "desk" doesn't match "desktop".
====================================================== */
function matchFurnitureKeyword(normalized, keyword) {
  const k = keyword.trim().toLowerCase();
  if (!k) return false;
  const escaped = k.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const pattern = "\\b" + escaped + "\\b";
  try {
    return new RegExp(pattern, "i").test(normalized);
  } catch {
    return normalized.includes(k);
  }
}

/**
 * Map keyword-score winner vs runner-up to confidence [0,1]. Ties stay below 0.8 so subcategory LLM runs.
 * Used with LLM_CATEGORY_CONFIDENCE_THRESHOLD (default 0.8).
 */
function furnitureKeywordMatchConfidence(bestScore, secondBest) {
  if (bestScore <= 0) return 0;
  const margin = bestScore - secondBest;
  if (margin <= 0) return 0.55;

  if (bestScore >= 6 && margin >= 2) return 0.92;
  if (bestScore >= 5 && margin >= 2) return 0.9;
  if (bestScore >= 4 && margin >= 2) return 0.87;
  if (bestScore >= 4 && margin >= 1) return 0.82;
  if (bestScore >= 3 && margin >= 2) return 0.83;
  if (bestScore >= 3 && margin >= 1.5) return 0.8;
  if (bestScore >= 2 && margin >= 2) return 0.81;

  const blended = 0.5 * Math.min(1, margin / 5) + 0.5 * Math.min(1, bestScore / 10);
  return Math.min(0.79, blended);
}

/**
 * Furniture subcategory from deterministic rules + keyword scores, with confidence for LLM gating.
 * @returns {{ category: string, confidence: number, reason: string, bestScore?: number, secondBest?: number }}
 */
function detectCategoryFurnitureEvidence(title, descriptionHtml, tags, dimensions) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const descText = stripHtml(descriptionHtml || "").trim();
  const tagsStr = Array.isArray(tags) ? tags.join(" ") : typeof tags === "string" ? tags : "";
  const name = ((title || "").trim()).toLowerCase();
  const descAndTags = descText ? [descText, tagsStr].filter(Boolean).join(" ").toLowerCase() : "";
  const hasDesc = !!descText;

  if (productTitleLooksLikeWearableJewelry({ title: title || "", product_type: "", tags: [] })) {
    return { category: "Accessories", confidence: 0, reason: "wearable_jewelry_title" };
  }

  if (!name && !descAndTags) {
    return { category: "Accessories", confidence: 0, reason: "empty_listing" };
  }

  if (listingLooksLikeBook(title, descriptionHtml, tags)) {
    return { category: "Accessories", confidence: 1, reason: "book_media_guard" };
  }

  if (listingLooksLikeDecorFigurineOrCarving(title, descriptionHtml, tags)) {
    return { category: "Accessories", confidence: 1, reason: "decor_figurine_guard" };
  }

  if (listingLooksLikeFurnitureHomeDecorHolder(title, descriptionHtml, tags)) {
    return { category: "Accessories", confidence: 1, reason: "home_decor_holder_guard" };
  }

  if (listingLooksLikeFurnitureHomeDecorGlassware(title, descriptionHtml, tags)) {
    return { category: "Accessories", confidence: 1, reason: "home_decor_glassware_guard" };
  }

  if (listingLooksLikeFurnitureHomeDecorServeware(title, descriptionHtml, tags)) {
    return { category: "Accessories", confidence: 1, reason: "home_decor_serveware_guard" };
  }

  if (listingLooksLikeDiningRoomSeating(title, descriptionHtml, tags)) {
    return { category: "DiningRoom", confidence: 1, reason: "dining_room_seating_guard" };
  }

  const forcedFromTitle = furnitureAccessoryCategoryOverrideTitle(title);
  if (forcedFromTitle) {
    return { category: forcedFromTitle, confidence: 1, reason: "title_keyword_override" };
  }

  if (titleIndicatesLightingFurniture(title)) {
    return { category: "Lighting", confidence: 1, reason: "lighting_title_guard" };
  }

  if (furnitureTitleIndicatesLivingRoomTable(title)) {
    return { category: "LivingRoom", confidence: 1, reason: "living_room_table_title_guard" };
  }

  if (furnitureSleepSurfaceIndicatesBedroom(title, descriptionHtml, tags)) {
    return { category: "Bedroom", confidence: 1, reason: "sleep_surface" };
  }
  if (furnitureBedroomIndicatesBedroom(title, descriptionHtml, tags)) {
    return { category: "Bedroom", confidence: 1, reason: "bedroom_furniture" };
  }
  if (furnitureRugIndicatesRugs(title, descriptionHtml, tags)) {
    return { category: "Rugs", confidence: 1, reason: "rug_signals" };
  }
  const tableCategory = furnitureTableIndicatesCategory(title, descriptionHtml, tags, dimensions);
  if (tableCategory) {
    return { category: tableCategory, confidence: 1, reason: "table_signals" };
  }

  const artSignals = [
    " art ",
    " artwork",
    " original art",
    " local artist",
    " painting",
    " paintings",
    " wall art",
    " canvas",
    " tapestry",
    " print",
    " prints",
    " lithograph",
    " giclee",
    " framed art",
    " sculpture",
    " sculptures",
    " glass sculpture",
    " window frame",
  ];
  const furnitureTitleAnchors = [
    " table ",
    " cabinet ",
    " armoire ",
    " wardrobe ",
    " dresser ",
    " nightstand ",
    " headboard ",
    " bed ",
    " desk ",
    " sofa ",
    " sectional ",
    " chair ",
    " bench ",
    " console ",
    " sideboard ",
    " buffet ",
    " hutch ",
    " chest ",
    " shelving ",
  ];
  const paddedText = ` ${[name, descAndTags].filter(Boolean).join(" ")} `;
  const paddedTitle = ` ${name} `;
  const explicitWallArtSignals = [
    " wall art",
    " framed art",
    " painting",
    " paintings",
    " lithograph",
    " giclee",
    " sculpture",
    " sculptures",
    " glass sculpture",
    " original art",
    " window frame",
  ];
  const rugSignals = [" rug ", " rugs ", " runner", " runners ", " area rug", " area rugs"];
  const hasRugSignal = rugSignals.some((s) => paddedText.includes(s));
  const hasArtSignal = artSignals.some((s) => paddedText.includes(s));
  const hasExplicitWallArtSignal = explicitWallArtSignals.some((s) => paddedText.includes(s));
  const hasFurnitureAnchorInTitle = furnitureTitleAnchors.some((s) => paddedTitle.includes(s));
  if (hasArtSignal && !hasFurnitureAnchorInTitle && !(hasRugSignal && !hasExplicitWallArtSignal) && !titleIndicatesLightingFurniture(title)) {
    return { category: "ArtMirrors", confidence: 1, reason: "art_signals_guard" };
  }

  const dimOverride = applyTableDimensionRules(dimensions, name, descAndTags);
  if (dimOverride != null) {
    return { category: dimOverride, confidence: 1, reason: "table_dimensions" };
  }

  const scores = {};

  for (const [category, keywords] of Object.entries(CATEGORY_KEYWORDS_FURNITURE)) {
    scores[category] = 0;
    for (const kw of keywords) {
      const isMultiWord = kw.trim().includes(" ");
      const inName = matchFurnitureKeyword(name, kw);
      const inDesc = hasDesc && matchFurnitureKeyword(descAndTags, kw);
      if (inName) scores[category] += isMultiWord ? 3 : 2;
      else if (inDesc) scores[category] += isMultiWord ? 1.5 : 1;
    }
  }

  if (CATEGORY_KEYWORDS_FURNITURE_WEAK) {
    for (const [category, weakKws] of Object.entries(CATEGORY_KEYWORDS_FURNITURE_WEAK)) {
      for (const kw of weakKws) {
        const inName = matchFurnitureKeyword(name, kw);
        const inDesc = hasDesc && matchFurnitureKeyword(descAndTags, kw);
        if (inName || inDesc) scores[category] = (scores[category] || 0) + 0.5;
      }
    }
  }

  const sorted = Object.entries(scores).sort((a, b) => b[1] - a[1]);
  const bestCategory = sorted[0]?.[0] ?? "Accessories";
  const bestScore = sorted[0]?.[1] ?? 0;
  const secondBest = sorted.length > 1 ? sorted[1][1] : 0;
  const keywordCat = bestScore > 0 ? bestCategory : "Accessories";
  const kwConf = furnitureKeywordMatchConfidence(bestScore, secondBest);

  if (listingLooksLikeDecorFigurineOrCarving(title, descriptionHtml, tags)) {
    return {
      category: "Accessories",
      confidence: 1,
      reason: "decor_figurine_keyword_override",
      bestScore,
      secondBest,
    };
  }

  if (listingLooksLikeFurnitureHomeDecorGlassware(title, descriptionHtml, tags)) {
    return {
      category: "Accessories",
      confidence: 1,
      reason: "home_decor_glassware_keyword_override",
      bestScore,
      secondBest,
    };
  }

  if (listingLooksLikeFurnitureHomeDecorServeware(title, descriptionHtml, tags)) {
    return {
      category: "Accessories",
      confidence: 1,
      reason: "home_decor_serveware_keyword_override",
      bestScore,
      secondBest,
    };
  }

  if (listingLooksLikeDiningRoomSeating(title, descriptionHtml, tags)) {
    return {
      category: "DiningRoom",
      confidence: 1,
      reason: "dining_room_seating_keyword_override",
      bestScore,
      secondBest,
    };
  }

  if (furnitureTitleIndicatesLivingRoomTable(title)) {
    return {
      category: "LivingRoom",
      confidence: 1,
      reason: "living_room_table_title_keyword_override",
      bestScore,
      secondBest,
    };
  }

  return {
    category: keywordCat,
    confidence: kwConf,
    reason: "keyword_scores",
    bestScore,
    secondBest,
  };
}

/**
 * Apply dimension-based rules for tables. Returns overridden category or null if no override.
 * Rules (height/depth/width in inches):
 * - Dining: Height ≥ 28 AND Depth ≥ 30 AND Width ≥ 40 → Dining Room
 * - Not dining: Height ≤ 22 OR Depth ≤ 24 → Living Room (disqualifies Dining)
 */
function applyTableDimensionRules(dims, name, descAndTags) {
  const h = dims?.height != null && !Number.isNaN(dims.height) ? Number(dims.height) : null;
  const w = dims?.width != null && !Number.isNaN(dims.width) ? Number(dims.width) : null;
  const d = dims?.length != null && !Number.isNaN(dims.length) ? Number(dims.length) : null; // length = depth
  if (h == null || w == null || d == null) return null;
  const text = (name + " " + (descAndTags || "")).toLowerCase();
  if (!/\btable\b/.test(text)) return null; // only for table-like products

  // "Table lamp" / "desk lamp" contain "table" but are Lighting — shallow depth would wrongly force Living Room
  if (/\btable lamps?\b/.test(text) || /\bdesk lamps?\b/.test(text)) return null;

  // Books: "coffee table book", encyclopedia copy, or "table of contents" are not case-goods tables
  if (/\bcoffee table books?\b/.test(text)) return null;
  if (/\b(hardcover|paperback|illustrated|art)\s+books?\b/.test(text)) return null;
  if (/\btable of contents\b/.test(text)) return null;
  if (/\bencyclopedia\b/.test(text)) return null;
  if (/\bbooks?\b/.test(text) && !/\b(bookcases?|bookshelves?)\b/.test(text)) return null;

  if (h <= 22 || d <= 24) return "LivingRoom"; // cannot be dining
  if (h >= 28 && d >= 30 && w >= 40) return "DiningRoom"; // dining table dimensions
  return null;
}

/**
 * Title clearly names a lamp/light/fixture — always Lighting (beats sculpture/art signals).
 * Cross / 925 / turquoise pendants are jewelry — never lighting.
 */
function titleTextLooksLikeWearableJewelryPendant(t) {
  if (!t) return false;
  return (
    /\bpendants?\s+(necklace|necklaces|charm|charms)\b/.test(t) ||
    /\b(necklace|necklaces)\s+pendants?\b/.test(t) ||
    /\bpendants?\s+on\s+(a\s+)?(chain|rope|cord)\b/.test(t) ||
    /\blocket\s+pendants?\b/.test(t) ||
    (/\bpendants?\b/.test(t) && /\b(925|sterling|silver|gold|turquoise|karat|carat|\d+k\b|jewelry|jewellery|cross|coin)\b/.test(t)) ||
    /\b(cross|coin|charm|turquoise|silver|gold|sterling)\b[\w\s-]{0,24}\bpendants?\b/.test(t) ||
    /\bpendants?\b[\w\s-]{0,24}\b(cross|coin|charm|turquoise)\b/.test(t)
  );
}

function titleIndicatesLightingFurniture(title) {
  const t = normalizeTitleForFurnitureAccessoryMatch(title);
  if (!t) return false;
  if (titleTextLooksLikeWearableJewelryPendant(t)) return false;
  if (/\bpendants?\s+(light|lights|lamp|lamps|fixture|fixtures|chandelier|chandeliers|sconce)\b/.test(t)) return true;
  if (/\b(light|lights|lamp|lamps|fixture|fixtures|chandelier|chandeliers)\s+pendants?\b/.test(t)) return true;
  if (/\bceiling\s+pendants?\b/.test(t)) return true;
  if (/\bpendants?\s+lighting\b/.test(t)) return true;
  if (/\bpendants?\s*[-–]\s*\d+\s*[x×]\s*\d+/i.test(t)) return true;
  if (
    /\bpendants?\b/.test(t) &&
    /\b(chandelier|chandeliers|sconce|converted|canopy|hardwired|flush\s+mount|semi-flush|track\s+light|junction|luminaire|electrical)\b/.test(t)
  ) {
    return true;
  }
  if (/\b(table|floor|desk|bedside|torchiere)\s+lamps?\b/.test(t)) return true;
  if (/\b(table|floor|desk|bedside|vanity|reading|task|accent|wall|ceiling)\s+lights?\b/.test(t)) return true;
  if (/\bchandeliers?\b/.test(t)) return true;
  if (/\bsconces?\b/.test(t)) return true;
  if (/\btorchieres?\b/.test(t)) return true;
  if (/\blampshades?\b/.test(t)) return true;
  if (/\bpendant lights?\b/.test(t) || /\bceiling lights?\b/.test(t) || /\blight fixtures?\b/.test(t)) return true;
  if (/\blights?\s+(fixture|fixtures|fitting|fittings)\b/.test(t)) return true;
  if (/\blamps?\b/.test(t)) return true;
  return false;
}

/**
 * Collapse Shopify typography so accessory title overrides still match (ZWSP, fancy hyphens, accented Latin).
 */
function normalizeTitleForFurnitureAccessoryMatch(raw) {
  return (raw || "")
    .trim()
    .normalize("NFKD")
    .replace(/[\u0300-\u036f]/g, "")
    .replace(/[\u200B-\u200D\uFEFF]/g, "")
    .replace(/[\u2010-\u2015\u2212\uFF0D]/g, "-")
    .toLowerCase();
}

/** Books and physical media — always Furniture Accessories (not Living Room from "coffee table book" copy). */
function listingLooksLikeBook(title, descriptionHtml, tags) {
  const tagList = Array.isArray(tags)
    ? tags
    : typeof tags === "string"
      ? tags.split(",").map((s) => s.trim()).filter(Boolean)
      : [];
  return productLooksLikeBookFilmOrMedia({
    title: title || "",
    body_html: descriptionHtml || "",
    tags: tagList,
    product_type: "",
  });
}

/** Small decor figurines / carved animals — Accessories, not Art / Mirrors or Bedroom. */
function listingLooksLikeDecorFigurineOrCarving(title, descriptionHtml, tags) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const tagsStr = Array.isArray(tags) ? tags.join(" ") : typeof tags === "string" ? tags : "";
  const hay = `${title || ""} ${stripHtml(descriptionHtml || "")} ${tagsStr}`.toLowerCase().replace(/-/g, " ");
  if (!hay.trim()) return false;
  return (
    /\bfigurines?\b/.test(hay) ||
    /\bstatues?\b/.test(hay) ||
    /\bstatuettes?\b/.test(hay) ||
    /\bcarved[\s-]+animals?\b/.test(hay) ||
    /\bcarved[\s-]+wood\b/.test(hay) ||
    /\bwood[\s-]+figurines?\b/.test(hay) ||
    /\bnative[\s-]+american\b/.test(hay) ||
    /\bdecor(ative)?[\s-]+(figurines?|sculptures?|carvings?)\b/.test(hay) ||
    /\bcarved[\s-]+wood[\s-]+sculptures?\b/.test(hay) ||
    /\bcarved[\s-]+animal[\s-]+figurines?\b/.test(hay) ||
    /\bbrass[\s-]+swans?\b/.test(hay) ||
    /\bswan[\s-]+(figurines?|statues?)\b/.test(hay) ||
    (/\bswans?\b/.test(hay) &&
      /\b(brass|bronze|solid brass|figurines?|statues?|pair|pairs|decor|mantel|paperweight)\b/.test(hay)) ||
    /\b(brass|bronze|ceramic|resin|porcelain|bisque)[\s-]+(figurines?|statues?|animals?)\b/.test(hay) ||
    /\b(hummel|goebel)\b/.test(hay) ||
    /\bcollectible[\s-]+figurines?\b/.test(hay) ||
    /\bshelf[\s-]+decor\b/.test(hay) ||
    /\bpaperweights?\b/.test(hay)
  );
}

function productLooksLikeFurnitureHomeDecorVessel(product) {
  if (!product) return false;
  return (
    productLooksLikeFurnitureHomeBox(product) ||
    productLooksLikeFurnitureHomeGlassware(product)
  );
}

function applyFurnitureSubcategoryPostOverrides({
  name,
  description,
  productTags,
  product,
  resolved,
}) {
  let out = resolved;
  if (
    !listingLooksLikeDecorFigurineOrCarving(name, description, productTags) &&
    !listingLooksLikeFurnitureHomeDecorHolder(name, description, productTags) &&
    !listingLooksLikeFurnitureHomeDecorGlassware(name, description, productTags) &&
    !listingLooksLikeFurnitureHomeDecorServeware(name, description, productTags) &&
    furnitureSleepSurfaceIndicatesBedroom(name, description, productTags)
  ) {
    out = "Bedroom";
  }
  if (
    !listingLooksLikeDecorFigurineOrCarving(name, description, productTags) &&
    !listingLooksLikeFurnitureHomeDecorHolder(name, description, productTags) &&
    !listingLooksLikeFurnitureHomeDecorGlassware(name, description, productTags) &&
    !listingLooksLikeFurnitureHomeDecorServeware(name, description, productTags) &&
    furnitureBedroomIndicatesBedroom(name, description, productTags)
  ) {
    out = "Bedroom";
  }
  if (productLooksLikeFurnitureHomeTrunk(product)) out = "Accessories";
  if (productLooksLikeBookFilmOrMedia(product)) out = "Accessories";
  const forcedCat = furnitureAccessoryCategoryOverrideTitle(name);
  if (forcedCat) out = forcedCat;
  if (titleIndicatesLightingFurniture(name)) out = "Lighting";
  if (
    listingLooksLikeDecorFigurineOrCarving(name, description, productTags) ||
    listingLooksLikeFurnitureHomeDecorHolder(name, description, productTags) ||
    listingLooksLikeFurnitureHomeDecorGlassware(name, description, productTags) ||
    listingLooksLikeFurnitureHomeDecorServeware(name, description, productTags)
  ) {
    out = "Accessories";
  }
  if (furnitureTitleIndicatesLivingRoomTable(name)) out = "LivingRoom";
  if (listingLooksLikeDiningRoomSeating(name, description, productTags)) out = "DiningRoom";
  return out;
}

/** Home tabletop holders (incense, candles, etc.) — Furniture Accessories, not Luxury Jewelry. */
function listingLooksLikeFurnitureHomeDecorHolder(title, descriptionHtml, tags) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const tagsStr = Array.isArray(tags) ? tags.join(" ") : typeof tags === "string" ? tags : "";
  const hay = `${title || ""} ${stripHtml(descriptionHtml || "")} ${tagsStr}`.toLowerCase().replace(/-/g, " ");
  if (!hay.trim()) return false;
  return (
    /\bincense[\s-]+holders?\b/.test(hay) ||
    /\bincense[\s-]+burners?\b/.test(hay) ||
    /\b(incense|candle|soap|potpourri|smudge)[\s-]+holders?\b/.test(hay) ||
    /\btabletop[\s-]+(accessory|accessories|decor)\b/.test(hay) ||
    /\bsmudge[\s-]+(bowl|pot)s?\b/.test(hay)
  );
}

/** Glass canisters, cookie jars, and lidded tabletop vessels — Furniture Accessories. */
function listingLooksLikeFurnitureHomeDecorGlassware(title, descriptionHtml, tags) {
  const tagList = Array.isArray(tags)
    ? tags
    : typeof tags === "string"
      ? tags.split(",").map((s) => s.trim()).filter(Boolean)
      : [];
  return productLooksLikeFurnitureHomeGlassware({
    title: title || "",
    body_html: descriptionHtml || "",
    tags: tagList,
    product_type: "",
  });
}

/** Tureens, soup tureens, and decorative serving vessels — Furniture Accessories, not Living/Dining Room. */
function listingLooksLikeFurnitureHomeDecorServeware(title, descriptionHtml, tags) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const tagsStr = Array.isArray(tags) ? tags.join(" ") : typeof tags === "string" ? tags : "";
  const hay = `${title || ""} ${stripHtml(descriptionHtml || "")} ${tagsStr}`.toLowerCase().replace(/-/g, " ");
  if (!hay.trim()) return false;
  return (
    /\btureens?\b/.test(hay) ||
    /\bsoup[\s-]+tureens?\b/.test(hay) ||
    /\bserving[\s-]+tureens?\b/.test(hay) ||
    /\bironstone[\s-]+tureens?\b/.test(hay) ||
    /\blidded[\s-]+tureens?\b/.test(hay) ||
    (/\bladles?\b/.test(hay) && /\btureens?\b/.test(hay)) ||
    (/\bw[\s/]l(?:id)?\b/.test(hay) && /\btureens?\b/.test(hay)) ||
    /\bgravy[\s-]+boats?\b/.test(hay) ||
    /\bterrine[\s-]+(with|w[\s/])\b/.test(hay)
  );
}

/** Counter/bar/kitchen stools — Dining Room seating, not Living Room accent stools. */
function furnitureTitleIndicatesDiningRoomSeating(title) {
  const t = normalizeTitleForFurnitureAccessoryMatch(title);
  if (!t) return false;
  return (
    /\bcounter[\s-]+stools?\b/.test(t) ||
    /\bbar[\s-]+stools?\b/.test(t) ||
    /\bbarstools?\b/.test(t) ||
    /\bkitchen[\s-]+stools?\b/.test(t) ||
    /\bisland[\s-]+stools?\b/.test(t) ||
    /\bbreakfast[\s-]+bar[\s-]+stools?\b/.test(t) ||
    /\bcounter[\s-]+height\s+(chairs?|stools?)\b/.test(t) ||
    /\bdining[\s-]+stools?\b/.test(t)
  );
}

function listingLooksLikeDiningRoomSeating(title, descriptionHtml, tags) {
  if (furnitureTitleIndicatesDiningRoomSeating(title)) return true;
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const tagsStr = Array.isArray(tags) ? tags.join(" ") : typeof tags === "string" ? tags : "";
  const hay = `${title || ""} ${stripHtml(descriptionHtml || "")} ${tagsStr}`.toLowerCase().replace(/-/g, " ");
  if (!hay.trim()) return false;
  if (/\bdining[\s-]+room[\s-]+seating\b/.test(hay)) return true;
  if (/\bcounter[\s-]+stools?\b/.test(hay) || /\bbar[\s-]+stools?\b/.test(hay) || /\bbarstools?\b/.test(hay)) {
    return true;
  }
  if (/\bkitchen[\s-]+island\b/.test(hay) && /\bstools?\b/.test(hay)) return true;
  if (/\bbreakfast[\s-]+bar\b/.test(hay) && /\bstools?\b/.test(hay)) return true;
  return false;
}

/**
 * Furniture subcategory: LLM often returns LivingRoom when copy mentions dining/coffee tables or “living space”.
 * When title is unambiguous, override LLM so keyword truth wins (we still call LLM for audit; cost already paid).
 */
function furnitureAccessoryCategoryOverrideTitle(title) {
  const t = normalizeTitleForFurnitureAccessoryMatch(title);
  if (!t) return null;
  if (titleIndicatesLightingFurniture(title)) return "Lighting";
  if (furnitureTitleIndicatesDiningRoomSeating(title)) return "DiningRoom";
  if (furnitureTitleIndicatesLivingRoomTable(title)) return "LivingRoom";
  if (
    /\b(coat|hat|magazine|wine|towel|luggage)\s+racks?\b/.test(t) ||
    /\bcoat\s+stands?\b/.test(t) ||
    /\bcoat\s+trees?\b/.test(t) ||
    /\bhall\s+trees?\b/.test(t) ||
    /\bumbrella\s+stands?\b/.test(t)
  ) {
    return "Accessories";
  }
  if (/\bbookcases?\b/.test(t) || /\bbookshelves?\b/.test(t)) return "OfficeDen";
  if (
    /\bfigurines?\b/.test(t) ||
    /\bcarved\s+animals?\b/.test(t) ||
    /\bwood\s+figurines?\b/.test(t) ||
    /\bnative\s+american\s+carved\b/.test(t) ||
    /\bbrass\s+swans?\b/.test(t) ||
    /\bswan\s+(figurines?|statues?)\b/.test(t) ||
    (/\bswans?\b/.test(t) && /\b(brass|bronze|pair|pairs|figurines?|statues?)\b/.test(t)) ||
    /\b(hummel|goebel)\b/.test(t) ||
    /\bporcelain\s+figurines?\b/.test(t) ||
    /\bcollectible\s+figurines?\b/.test(t)
  ) {
    return "Accessories";
  }
  if (
    /\b(coffee table books?|hardcover books?|paperback books?|art books?|illustrated books?)\b/.test(t) ||
    (/\bbooks?\b/.test(t) && !/\bbookcases?\b/.test(t) && !/\bbookshelves?\b/.test(t))
  ) {
    return "Accessories";
  }
  if (
    !/\bfigurines?\b/.test(t) &&
    !titleIndicatesLightingFurniture(title) &&
    (/\bglass\s+sculptures?\b/.test(t) ||
    /\bsculptures?\b/.test(t) ||
    /\boriginal\s+art\b/.test(t) ||
    /\bart\s+in\s+window\s+frame\b/.test(t) ||
    (/\bwindow\s+frame\b/.test(t) && /\b(art|artist|painting)\b/.test(t)))
  ) {
    return "ArtMirrors";
  }
  if (/\bhowling\s+coyotes?\b/.test(t) || /\bcoyotes?\b/.test(t)) return "Accessories";
  if (
    /\bwall\s+hangings?\b/.test(t) ||
    /\bwall\s+(tapestry|tapestries|macrame|woven|beaded|textile)\b/.test(t) ||
    (/\b(tapestry|macrame|woven|beaded)\b/.test(t) && /\bwall\b/.test(t))
  ) {
    return "ArtMirrors";
  }
  if (/\btrunks?\b/.test(t) && !/\b(hermes|hermès|louis vuitton|goyard|moynat|delvaux|valextra)\b/i.test(t)) {
    return "Accessories";
  }
  const jewelryPendantPhrase = titleTextLooksLikeWearableJewelryPendant(t);
  if (!jewelryPendantPhrase) {
    if (/\bpendants?\s+(light|lights|lamp|lamps|fixture|fixtures|chandelier|chandeliers|sconce)\b/.test(t)) return "Lighting";
    if (/\b(light|lights|lamp|lamps|fixture|fixtures|chandelier|chandeliers)\s+pendants?\b/.test(t)) return "Lighting";
    if (/\bceiling\s+pendants?\b/.test(t)) return "Lighting";
    if (/\bpendants?\s+lighting\b/.test(t)) return "Lighting";
    if (/\bpendants?\s*[-–]\s*\d+\s*[x×]\s*\d+/i.test(t)) return "Lighting";
    if (
      /\bpendants?\b/.test(t) &&
      /\b(chandelier|chandeliers|sconce|converted|canopy|hardwired|flush\s+mount|semi-flush|track\s+light|junction|luminaire|electrical)\b/.test(t)
    ) {
      return "Lighting";
    }
  }
  if (/\bchandeliers?\b/.test(t)) return "Lighting";
  if (/\bpendant lights?\b/.test(t) || /\bceiling lights?\b/.test(t) || /\blight fixtures?\b/.test(t)) return "Lighting";
  if (/\blamps?\b/.test(t)) return "Lighting";
  if (/\b(patio|outdoor|garden|porch|deck)\s+benches?\b/i.test(t) || /\bbenches?\s+for\s+(the\s+)?(patio|outdoor|garden|porch|deck)\b/i.test(t)) {
    return "OutdoorPatio";
  }
  if (/\bdining\s+benches?\b/i.test(t)) return "DiningRoom";
  if (
    /\bcounter[\s-]+stools?\b/.test(t) ||
    /\bbar[\s-]+stools?\b/.test(t) ||
    /\bbarstools?\b/.test(t) ||
    /\bkitchen[\s-]+stools?\b/.test(t) ||
    /\bisland[\s-]+stools?\b/.test(t) ||
    /\bdining[\s-]+stools?\b/.test(t)
  ) {
    return "DiningRoom";
  }
  if (/\bbenches?\b/i.test(t)) return "LivingRoom";
  if (
    /\b(mirrored\s+chest|mirror\s+chest|door\s+chest|\d[\s-]*door\s+chest|chest\s+of\s+drawers|mirrored\s+dresser)\b/i.test(t)
  ) {
    return "Bedroom";
  }
  if (/\bheadboards?\b/.test(t) || /\bbed frames?\b/.test(t) || /\bbunk beds?\b/.test(t) || /\barmoires?\b/.test(t) || /\bwardrobes?\b/.test(t)) return "Bedroom";
  if (/\btea caddies?\b/.test(t) || /\bcaddies?\b/.test(t)) return "Accessories";
  const boxIsBedroomFurniture =
    /\bchest of drawers?\b/.test(t) ||
    /\bblanket chests?\b/.test(t) ||
    /\bhope chests?\b/.test(t) ||
    /\btoy chests?\b/.test(t);
  if (!boxIsBedroomFurniture && /\b(scroll|document|trinket|decorative|keepsake|jewelry|jewellery)\s*boxes?\b/.test(t)) {
    return "Accessories";
  }
  // candlestick(s), candle stick(s), candle-stick(s); NFKC typography handled above
  if (/\bcandle[\s-]*sticks?\b/.test(t)) return "Accessories";
  if (/\bcandle-?holders?\b/.test(t) || /\bcandle holders?\b/.test(t)) return "Accessories";
  if (/\bincense[\s-]+holders?\b/.test(t) || /\bincense[\s-]+burners?\b/.test(t)) return "Accessories";
  if (/\btabletop[\s-]+(accessory|accessories|decor)\b/.test(t)) return "Accessories";
  if (/\bcanisters?\b/.test(t) && /\b(glass|lid|pressed)\b/.test(t)) return "Accessories";
  if (/\b(glass\s+)?jars?\b/.test(t) && /\b(lid|storage|cookie|candy|decorative|pressed)\b/.test(t)) {
    return "Accessories";
  }
  if (/\b(berry|trinket|catch[\s-]?all|compote)\s+dishes?\b/.test(t)) return "Accessories";
  if (/\bglass[\s-]+dishes?\b/.test(t) && /\b(frosted|pressed|vintage|decorative|berry|trinket|scalloped)\b/.test(t)) {
    return "Accessories";
  }
  if (/\bpedestal bowls?\b/.test(t)) return "Accessories";
  const bowlIsChair = /\bbowl chairs?\b/.test(t);
  if (!bowlIsChair && /\bbowls?\b/.test(t)) return "Accessories";
  if (/\bvases?\b/.test(t)) return "Accessories";
  const trayIsFurnitureTable =
    /\btray tables?\b/.test(t) ||
    /\btv tray tables?\b/.test(t) ||
    /\bfolding tray tables?\b/.test(t) ||
    /\bbutlers? trays? tables?\b/.test(t) ||
    /\bbutler'?s trays? tables?\b/.test(t);
  if (!trayIsFurnitureTable && /\btrays?\b/.test(t)) return "Accessories";
  if (/\bdecanters?\b/.test(t) || /\bcarafes?\b/.test(t)) return "Accessories";
  if (/\btureens?\b/.test(t) || /\bsoup[\s-]+tureens?\b/.test(t) || /\bserving[\s-]+tureens?\b/.test(t)) {
    return "Accessories";
  }
  if (/\bgravy[\s-]+boats?\b/.test(t)) return "Accessories";
  return null;
}

/** Mattresses / sleep surfaces: title + description + tags. Overrides LLM "Accessories" when copy matches "pillow"/"box" from pillow-top or box spring. */
function furnitureSleepSurfaceIndicatesBedroom(title, descriptionHtml, tags) {
  if (productTitleLooksLikeWearableJewelry({ title: title || "", product_type: "", tags: tags || [] })) return false;
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const name = ((title || "").trim()).toLowerCase();
  const descText = stripHtml(descriptionHtml || "").trim().toLowerCase();
  const tagsStr = Array.isArray(tags) ? tags.join(" ").toLowerCase() : typeof tags === "string" ? tags.toLowerCase() : "";
  const hay = `${name} ${descText} ${tagsStr}`;
  if (!hay.trim()) return false;
  if (/\bmattresses?\b/i.test(hay)) return true;
  if (/\bbox[\s-]?springs?\b/i.test(hay)) return true;
  if (/\bbox[\s-]?foundations?\b/i.test(hay)) return true;
  if (/\bpillow[\s-]?top\b/i.test(hay)) return true;
  if (/\beuro[\s-]?top\b/i.test(hay)) return true;
  if (/\badjustable[\s-]?(base|bed)s?\b/i.test(hay)) return true;
  if (/\bsplit[\s-]?box\b/i.test(hay)) return true;
  return false;
}

function furnitureBedroomIndicatesBedroom(title, descriptionHtml, tags) {
  if (productTitleLooksLikeWearableJewelry({ title: title || "", product_type: "", tags: [] })) return false;
  if (listingLooksLikeDecorFigurineOrCarving(title, descriptionHtml, tags)) return false;
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const name = ((title || "").trim()).toLowerCase();
  const descText = stripHtml(descriptionHtml || "").trim().toLowerCase();
  const tagsStr = Array.isArray(tags) ? tags.join(" ").toLowerCase() : typeof tags === "string" ? tags.toLowerCase() : "";
  const hay = `${name} ${descText} ${tagsStr}`;
  if (!hay.trim()) return false;
  // Plain beds (Cal-King Bed, Low Profile Bed) — \bbeds?\b does not match "bedside".
  if (/\bbeds?\b/i.test(hay)) return true;
  if (/\bheadboards?\b/i.test(hay)) return true;
  if (/\bbed frames?\b/i.test(hay) || /\bbedframe\b/i.test(hay)) return true;
  if (/\bbunk beds?\b/i.test(hay)) return true;
  if (/\barmoires?\b/i.test(hay)) return true;
  if (/\bwardrobes?\b/i.test(hay)) return true;
  // Staging copy ("nightstand accent", "on a nightstand") — not bedroom case goods.
  if (/\bnightstands?\s+(accent|accents|decor|vignette)s?\b/i.test(hay)) return false;
  if (/\b(on|for|beside|atop)\s+(a\s+|the\s+|your\s+)?nightstands?\b/i.test(hay)) return false;
  if (/\bbedroom\s+nightstand\s+(accent|accents|decor)\b/i.test(hay)) return false;
  if (/\b(as|or)\s+(a\s+)?bedroom\s+nightstands?\b/i.test(hay)) return false;
  if (/\bnightstands?\b/i.test(hay)) {
    if (furnitureTitleIndicatesLivingRoomTable(title)) return false;
    return true;
  }
  if (/\bbedroom\b/i.test(hay) && !/\b(bed|beds|headboards?|dressers?|nightstands?|armoires?|wardrobes?)\b/i.test(hay)) {
    return false;
  }
  if (/\bdressers?\b/i.test(hay)) return true;
  return false;
}

/** Side/end/accent tables in the title — Living Room, not Bedroom from nightstand tags or staging copy. */
function furnitureTitleIndicatesLivingRoomTable(title) {
  const t = normalizeTitleForFurnitureAccessoryMatch(title);
  if (!t) return false;
  if (/\bnightstands?\b/.test(t) || /\bbedside\s+tables?\b/.test(t)) return false;
  return (
    /\bside\s+tables?\b/.test(t) ||
    /\bend\s+tables?\b/.test(t) ||
    /\baccent\s+tables?\b/.test(t) ||
    /\bsofa\s+tables?\b/.test(t) ||
    /\bhall\s+tables?\b/.test(t) ||
    /\bentry(?:way)?\s+tables?\b/.test(t) ||
    /\bcoffee\s+tables?\b/.test(t) ||
    /\bconsole\s+tables?\b/.test(t) ||
    /\bnesting\s+tables?\b/.test(t) ||
    /\bcocktail\s+tables?\b/.test(t) ||
    /\bdrink\s+tables?\b/.test(t) ||
    (/\b\d[\s-]*tier\b/.test(t) && /\btables?\b/.test(t))
  );
}

function furnitureRugIndicatesRugs(title, descriptionHtml, tags) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const name = ((title || "").trim()).toLowerCase();
  const descText = stripHtml(descriptionHtml || "").trim().toLowerCase();
  const tagsStr = Array.isArray(tags) ? tags.join(" ").toLowerCase() : typeof tags === "string" ? tags.toLowerCase() : "";
  const hay = `${name} ${descText} ${tagsStr}`;
  if (!hay.trim()) return false;
  if (/\brugs?\b/i.test(hay)) return true;
  if (/\brunners?\b/i.test(hay)) return true;
  if (/\barea rugs?\b/i.test(hay)) return true;
  if (/\bpersian rugs?\b/i.test(hay) || /\boriental rugs?\b/i.test(hay)) return true;
  return false;
}

function furnitureTableIndicatesCategory(title, descriptionHtml, tags, dimensions) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const name = ((title || "").trim()).toLowerCase();
  const descText = stripHtml(descriptionHtml || "").trim().toLowerCase();
  const tagsStr = Array.isArray(tags) ? tags.join(" ").toLowerCase() : typeof tags === "string" ? tags.toLowerCase() : "";
  const hay = `${name} ${descText} ${tagsStr}`;
  if (listingLooksLikeBook(title, descriptionHtml, tags)) return null;
  if (!/\btable\b/i.test(hay)) return null;
  if (/\bdining table(s)?\b/i.test(hay) || /\bbreakfast table(s)?\b/i.test(hay)) return "DiningRoom";
  const dimOverride = applyTableDimensionRules(dimensions, name, `${descText} ${tagsStr}`.trim());
  if (dimOverride) return dimOverride;
  return "LivingRoom";
}

function detectCategoryFurniture(title, descriptionHtml, tags, dimensions) {
  return detectCategoryFurnitureEvidence(title, descriptionHtml, tags, dimensions).category;
}

const FURNITURE_CATEGORY_TO_SHOPIFY = {
  LivingRoom: "Living Room",
  DiningRoom: "Dining Room",
  OfficeDen: "Office Den",
  Rugs: "Rugs",
  ArtMirrors: "Art / Mirrors",
  Bedroom: "Bedroom",
  Accessories: "Accessories",
  OutdoorPatio: "Outdoor / Patio",
  Lighting: "Lighting",
};

function mapFurnitureCategoryForShopify(category) {
  return FURNITURE_CATEGORY_TO_SHOPIFY[category] ?? "Accessories";
}

/* ======================================================
   DEPARTMENT & METAFIELDS FROM TYPE (authoritative)
   Do NOT invent categorization. Type is correct; derive Department and metafield from Type only.
   Priority: Department → department-specific metafield → tags. Never populate both metafields.
====================================================== */
function normalizeTypeForMatch(s) {
  if (s == null || typeof s !== "string") return "";
  return s.trim().toLowerCase().replace(/\s+/g, " ");
}

// Type signals: if Type contains these → Furniture & Home
const FURNITURE_TYPE_SIGNALS = [
  "furniture", "table", "tables", "seating", "case goods", "lighting", "decor", "mirrors", "mirror",
  "rugs", "rug", "home accessories", "living room", "dining room", "office", "bedroom",
  "art", "painting", "paintings", "outdoor", "patio", "lamps", "lamp",
];

// Type signals: if Type contains these → Luxury Goods
const LUXURY_TYPE_SIGNALS = [
  "handbag", "handbags", "bag", "bags", "wallet", "wallets", "belt", "belts",
  "scarf", "scarves", "fashion accessories", "wearable", "accessories", "tote", "totes",
  "crossbody", "backpack", "backpacks", "luggage", "clutch", "small bag",
];

/** Returns "Furniture & Home" | "Luxury Goods" | null. (Legacy; vertical is now from LLM classifier.) */
function getDepartmentFromType(productType) {
  const n = normalizeTypeForMatch(productType);
  if (!n) return null;
  for (const s of FURNITURE_TYPE_SIGNALS) {
    if (n.includes(s)) return "Furniture & Home";
  }
  for (const s of LUXURY_TYPE_SIGNALS) {
    if (n.includes(s)) return "Luxury Goods";
  }
  return null;
}

/** True when product_type is only a generic luxury bucket (accessories/wearable) with no specific bag/scarf/belt etc. */
function isGenericLuxuryTypeOnly(productType) {
  const n = normalizeTypeForMatch(productType);
  if (!n) return false;
  const generic = ["accessories", "wearable", "fashion accessories"];
  const specific = ["handbag", "handbags", "bag", "bags", "wallet", "wallets", "belt", "belts", "scarf", "scarves", "tote", "totes", "crossbody", "backpack", "backpacks", "luggage", "clutch", "small bag"];
  const hasGeneric = generic.some((s) => n.includes(s));
  const hasSpecific = specific.some((s) => n.includes(s));
  return hasGeneric && !hasSpecific;
}

/** True when title or description clearly indicate art or furniture (painting, canvas, art, mirror, rug, etc.). */
function hasFurnitureOrArtSignals(product) {
  const title = (product.title || "").toLowerCase();
  const desc = (product.body_html || "").replace(/<[^>]*>/g, " ").toLowerCase();
  const combined = [title, desc].join(" ");
  const signals = ["painting", "paintings", "canvas", "acrylic on canvas", "art", "mirror", "mirrors", "rug", "rugs", "furniture", "decor", "lamp", "lamps", "seating", "case goods", "living room", "dining room", "bedroom", "outdoor", "patio", "pillow", "pillows"];
  return signals.some((w) => combined.includes(w));
}

const LUXURY_OUTERWEAR_CUES = [
  "jacket", "jackets", "coat", "coats", "fur coat", "fur jacket", "fur stole", "fur wrap",
  "outerwear", "parka", "parkas", "cape", "capes", "bolero", "shrug", "poncho", "ponchos",
  "mink", "sable", "chinchilla", "fox fur", "shearling", "shearlings",
];

/** Fur coats / jackets / wearable outerwear — always Luxury (never Furniture from size heuristics). */
function productIsLuxuryOuterwear(product) {
  if (!product) return false;
  if (productLooksLikeFurnitureTrap(product)) return false;
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const title = (product.title || "").trim();
  const typeAndTags = [product.product_type || "", getProductTagsArray(product).join(" ")].join(" ");
  const desc = stripHtml(product.body_html || "");
  const text = [title, typeAndTags, desc].filter(Boolean).join(" ").toLowerCase();
  if (!text) return false;
  // Coat rack / hat rack are furniture traps — already excluded above.
  if (textHasAnyWordCue(text, LUXURY_OUTERWEAR_CUES)) return true;
  if (/\bfur\b/i.test(text) && /\b(jacket|coat|stole|wrap|cape|collar|bolero)\b/i.test(text)) return true;
  return false;
}

const LUXURY_WEARABLE_CUES = [
  "backpack", "backpacks", "belt", "belts", "wallet", "wallets", "card holder", "cardholder",
  "handbag", "handbags", "bag", "bags", "crossbody", "clutch", "purse", "tote", "wristlet",
  "shoulder bag", "satchel", "luggage", "duffle", "duffel", "briefcase", "bucket bag",
  "keychain", "key chain", "key ring", "gloves", "glove", "ipad case", "tablet case", "folio",
  "scarf", "scarves", "silk scarf", "wool scarf", "cashmere scarf", "shawl", "stole", "foulard",
  "jacket", "jackets", "coat", "coats", "fur coat", "fur jacket", "outerwear", "parka", "cape",
  "bangle", "bangles", "bracelet", "bracelets",
  "necklace", "necklaces", "earring", "earrings", "brooch", "brooches",
  "pendant", "pendants", "coin purse", "pochette", "minaudiere", "bag charm", "bag charms",
  "watch", "watches", "wristwatch", "wristwatches", "timepiece", "timepieces",
];
const LUXURY_SCARF_CUES = [
  "scarf", "scarves", "silk scarf", "wool scarf", "cashmere scarf",
  "shawl", "stole", "foulard", "bandana", "kerchief", "muffler", "handkerchief", "carre",
];
const ART_CUES_STRONG = [
  "signed art", "signed artwork", "wall art", "framed art", "fine art", "original art", "art on canvas",
  "painting", "paintings", "lithograph", "giclee", "serigraph", "artwork", "art print",
  "acrylic on canvas", "oil on canvas", "watercolor on canvas", "mixed media",
];
const FURNITURE_HOME_CUES = [
  "lamp", "lamps", "chandelier", "sconce", "mirror", "mirrors", "mirrored", "rug", "rugs", "dining table",
  "coffee table", "side table", "nightstand", "dresser", "dressers", "chest", "armoire", "armoires",
  "wardrobe", "wardrobes", "credenza", "buffet", "sideboard", "highboy", "lowboy",
  "chair", "chairs", "sofa", "sectional",
  "console", "bookcase", "bedroom", "living room", "dining room", "outdoor", "patio", "decor",
];
const LIGHTING_HARD_CUES = [
  "table lamp", "floor lamp", "desk lamp", "lamp", "lamps", "chandelier", "sconce", "torchiere",
];

function textHasAnyWordCue(text, cues) {
  if (!text) return false;
  for (const cue of cues) {
    if (matchWordBoundary(text, cue)) return true;
  }
  return false;
}

/** Silk/wool scarves, shawls, foulards — always Luxury / Scarves (never Furniture from "vintage" LLM noise). */
function productIsLuxuryScarf(product) {
  if (!product) return false;
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const title = (product.title || "").trim();
  const desc = stripHtml(product.body_html || "");
  const text = [title, desc].filter(Boolean).join(" ").toLowerCase();
  if (!text) return false;
  if (textHasAnyWordCue(text, LUXURY_SCARF_CUES)) return true;
  if (/\b90\s*cm\b/i.test(text) && /\b(silk|hermes|foulard|carre)\b/i.test(text)) return true;
  return false;
}

/** Signed art, canvas, prints, etc. — always Furniture & Home (Art/Mirrors), never Luxury wearables. */
function productIsFineArtFurnitureVertical(product) {
  if (!product) return false;
  if (productIsLuxuryScarf(product)) return false;
  if (productLooksLikeFineArtWallDecor(product)) return true;
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const title = (product.title || "").trim();
  const desc = stripHtml(product.body_html || "");
  const text = [title, desc].filter(Boolean).join(" ").toLowerCase();
  if (!text) return false;
  if (textHasAnyWordCue(text, ART_CUES_STRONG)) return true;
  if (/\bsigned\s+art(work)?\b/i.test(text)) return true;
  if (/\bart\s+on\s+canvas\b/i.test(text)) return true;
  if (/\bon\s+canvas\b/i.test(text)) return true;
  if (/\b(watercolor|gouache|acrylic|oil)\s+on\s+(canvas|paper|board)\b/i.test(text)) return true;
  return false;
}

/**
 * Resolve final vertical from combined evidence (name + description + dimensions + weight).
 * This runs as a guard over LLM output to prevent one-word misroutes.
 */
function productDimensionsForceFurniture(product) {
  if (
    isJewelryProduct(product?.title || "", product?.body_html || "", product) &&
    !productLooksLikeFurnitureTrap(product) &&
    !productLooksLikeHomeDecorTray(product)
  ) {
    return false;
  }
  const dims = getDimensionsFromProduct(product || {});
  if (!hasAnyDimensions(dims)) return false;
  const sorted = [dims.length, dims.width, dims.height]
    .map((n) => Number(n))
    .filter((n) => Number.isFinite(n) && n > 0)
    .sort((a, b) => b - a);
  if (!sorted.length) return false;
  const maxDim = sorted[0];
  if (maxDim > 42) return true;
  if (
    maxDim > 24 &&
    !isBagOrAgendaProduct(product?.title || "", product?.body_html || "") &&
    !hasStrongLuxurySignalsInTitle(product)
  ) {
    return true;
  }
  return false;
}

/**
 * True home/furniture inventory (coat racks, lamps, case goods, etc.).
 * Never overrides an FH/LG tag — those are absolute. This only runs when untagged.
 * Does NOT include oversize-dimension heuristics; those must not strip LG / belt / wallet / jewelry routing.
 */
function productIsGenuineFurnitureInventory(product) {
  if (!product) return false;
  if (getHardFhLgVerticalLock(product)) return false;
  if (productTitleLooksLikeWearableJewelry(product)) return false;
  if (productIsWearableJewelryPendant(product)) return false;
  if (furnitureRugIndicatesRugs(product?.title || "", product?.body_html || "", getProductTagsArray(product))) {
    return true;
  }
  if (titleIndicatesLightingFurniture(product?.title || "")) return true;
  if (productLooksLikeFurnitureTrap(product)) return true;
  if (productLooksLikeFurnitureCurio(product)) return true;
  if (productLooksLikeFurnitureDoll(product)) return true;
  if (productLooksLikeHomeClock(product)) return true;
  if (productLooksLikeFurnitureHomeTrunk(product)) return true;
  if (productLooksLikeHomeDecorTray(product)) return true;
  if (productLooksLikeBookFilmOrMedia(product)) return true;
  if (productLooksLikeFurnitureHomeBox(product)) return true;
  if (productLooksLikeFurnitureHomeGlassware(product)) return true;
  if (
    productLooksLikeLightingFixture(product) &&
    !verticalHardSignalAmbiguity(product) &&
    !productTitleLooksLikeWearableJewelry(product)
  ) {
    return true;
  }
  if (
    productLooksLikeFurnitureCaseGoods(product) &&
    !mirroredCaseGoodsVersusBagWearableConflict(product)
  ) {
    return true;
  }
  if (productIsFineArtFurnitureVertical(product) && !productIsLuxuryScarf(product)) return true;
  return false;
}

/** Obvious home/furniture items — may win over LLM luxury noise; wearables/LG still protected in sync guards. */
function productMustBeFurnitureVertical(product) {
  if (!product) return false;
  // LG/FH absolute lock — dimensions/heuristics must never fight the tag.
  const hardLock = getHardFhLgVerticalLock(product);
  if (hardLock) return hardLock.vertical === "furniture";
  if (productTitleLooksLikeWearableJewelry(product)) return false;
  if (productIsWearableJewelryPendant(product)) return false;
  if (productIsLuxuryOuterwear(product)) return false;
  if (productIsLuxuryScarf(product)) return false;
  if (
    holidayHomeDecorFromText({
      title: product?.title || "",
      bodyHtml: product?.body_html || "",
      tags: getProductTagsArray(product).join(" "),
    })
  ) {
    return true;
  }
  if (productLooksLikeFurnitureDoll(product)) return true;
  if (productIsGenuineFurnitureInventory(product)) return true;
  if (productDimensionsForceFurniture(product)) return true;
  return false;
}

/** Belts, bags, jewelry, LG/OJ tags, etc. — sync must never move these to Furniture & Home. */
function productMustStayInLuxuryVertical(product) {
  if (!product) return false;
  // Holiday / stuffed home decor stays Furniture even if copy mentions a costume belt.
  if (
    holidayHomeDecorFromText({
      title: product?.title || "",
      bodyHtml: product?.body_html || "",
      tags: getProductTagsArray(product).join(" "),
    })
  ) {
    return false;
  }
  if (productLooksLikeFurnitureDoll(product)) return false;
  // FH / X / ACCESSORIES authority — keyword belt/bag cues must not lock Luxury.
  if (productHasFurnitureCategoryAuthority(product)) return false;
  if (hasExplicitFurnitureVerticalTag(product)) return false;
  if (productIsLuxuryScarf(product)) return true;
  if (productIsLuxuryOuterwear(product)) return true;
  if (productTitleLooksLikeWearableJewelry(product)) return true;
  if (productIsWearableJewelryPendant(product)) return true;
  const tags = getProductTagsArray(product);
  const verticalTag = getEcommerceVerticalOverrideFromTags(tags);
  if (verticalTag?.vertical === "luxury") return true;
  if (productHasJewelryCategoryTag(product)) return true;
  if (getLuxuryCategoryOverrideFromEcommerceTags(tags)) return true;
  if (productMustBeLuxuryVertical(product)) return true;
  if (hasStrongLuxurySignalsInTitle(product)) return true;
  if (isAccessoryProduct(product?.title || "", product?.body_html || "")) return true;
  if (isBeltProduct(product?.title || "", product?.body_html || "")) return true;
  if (
    isJewelryProduct(product?.title || "", product?.body_html || "", product) &&
    !productLooksLikeFurnitureTrap(product) &&
    !productLooksLikeHomeDecorTray(product)
  ) {
    return true;
  }
  return false;
}

function resolveVerticalFromEvidence(product, llmDetectedVertical) {
  const tags = getProductTagsArray(product);
  // LG/FH are absolute — always win over scarf heuristics, LLM, and Category: ACCESSORIES.
  const hardTag = getHardFhLgVerticalLock(product);
  if (hardTag) {
    return { vertical: hardTag.vertical, reason: `ecommerce_vertical_tag_${hardTag.tag.toLowerCase()}` };
  }
  // Letter X / Traxia ACCESSORIES without LG = Furniture. Never let "belt" in copy invent Luxury.
  if (productHasFurnitureCategoryAuthority(product)) {
    return { vertical: "furniture", reason: "intake_furniture_category_authority" };
  }
  if (productIsLuxuryScarf(product)) {
    return { vertical: "luxury", reason: "luxury_scarf_always" };
  }
  if (productIsLuxuryOuterwear(product)) {
    return { vertical: "luxury", reason: "luxury_outerwear_always" };
  }
  if (productTitleLooksLikeWearableJewelry(product) || productIsWearableJewelryPendant(product)) {
    return { vertical: "luxury", reason: "wearable_jewelry_pendant" };
  }
  if (productIsFineArtFurnitureVertical(product)) {
    return { vertical: "furniture", reason: "fine_art_always_furniture" };
  }
  if (productMustStayInLuxuryVertical(product)) {
    return { vertical: "luxury", reason: "luxury_wearable_or_tag_lock" };
  }
  if (productMustBeFurnitureVertical(product)) {
    if (productLooksLikeFurnitureTrap(product)) {
      return { vertical: "furniture", reason: "evidence_entryway_rack_trap" };
    }
    if (productLooksLikeFurnitureCurio(product)) {
      return { vertical: "furniture", reason: "evidence_curio_cabinet" };
    }
    if (productLooksLikeFurnitureDoll(product)) {
      return { vertical: "furniture", reason: "evidence_doll" };
    }
    if (productDimensionsForceFurniture(product)) {
      return { vertical: "furniture", reason: "evidence_oversize_not_handbag" };
    }
    return { vertical: "furniture", reason: "evidence_furniture_hard_guard" };
  }
  const verticalTagAfterFurniture = getEcommerceVerticalOverrideFromTags(tags);
  if (verticalTagAfterFurniture) {
    return {
      vertical: verticalTagAfterFurniture.vertical,
      reason: `ecommerce_vertical_tag_${verticalTagAfterFurniture.tag.toLowerCase()}`,
    };
  }
  if (!productMustBeFurnitureVertical(product) && productMustBeLuxuryVertical(product)) {
    return { vertical: "luxury", reason: "wearable_product_identity" };
  }
  if (productHasJewelryCategoryTag(product)) {
    return { vertical: "luxury", reason: "traxia_category_jewelry" };
  }
  if (productHasFurnitureAccessoriesCategoryTag(product)) {
    if (!productMustBeLuxuryVertical(product) || hasExplicitFurnitureVerticalTag(product)) {
      const verticalTag = getEcommerceVerticalOverrideFromTags(tags);
      if (!verticalTag || verticalTag.vertical === "furniture") {
        return { vertical: "furniture", reason: "traxia_category_accessories" };
      }
    }
  }
  if (isLockedLuxuryProduct(product)) {
    return { vertical: "luxury", reason: "locked_luxury_jewelry" };
  }
  if (productLooksLikeFurnitureTrap(product)) {
    return { vertical: "furniture", reason: "evidence_entryway_rack_trap" };
  }
  if (productLooksLikeBookFilmOrMedia(product)) {
    return { vertical: "furniture", reason: "evidence_book_film_media" };
  }
  if (productLooksLikeHomeClock(product)) {
    return { vertical: "furniture", reason: "evidence_home_clock" };
  }
  if (productLooksLikeFurnitureCurio(product)) {
    return { vertical: "furniture", reason: "evidence_curio_cabinet" };
  }
  if (productLooksLikeFurnitureDoll(product)) {
    return { vertical: "furniture", reason: "evidence_doll" };
  }
  if (productLooksLikeWristwatchLuxury(product)) {
    return { vertical: "luxury", reason: "evidence_wristwatch" };
  }
  if (productLooksLikeLightingFixture(product) && !verticalHardSignalAmbiguity(product)) {
    return { vertical: "furniture", reason: "evidence_lighting_fixture" };
  }
  if (productLooksLikeFootwearLuxury(product) && !productLooksLikeFineArtWallDecor(product)) {
    return { vertical: "luxury", reason: "evidence_footwear_always_luxury" };
  }
  if (productLooksLikeFurnitureHomeBox(product)) {
    return { vertical: "furniture", reason: "evidence_home_decor_box" };
  }
  if (productLooksLikeFurnitureHomeGlassware(product)) {
    return { vertical: "furniture", reason: "evidence_home_decor_glassware" };
  }
  if (productLooksLikeFurnitureCaseGoods(product) && !mirroredCaseGoodsVersusBagWearableConflict(product)) {
    return { vertical: "furniture", reason: "evidence_case_goods" };
  }
  const title = (product?.title || "").trim().toLowerCase();
  const desc = (product?.body_html || "").replace(/<[^>]*>/g, " ").trim().toLowerCase();
  const text = [title, desc].filter(Boolean).join(" ");
  const dims = getDimensionsFromProduct(product || {});
  const hasDimsOrWeight = hasAnyDimensions(dims);
  const hasWearableCue = textHasAnyWordCue(text, LUXURY_WEARABLE_CUES);
  const hasStrongArtCue = textHasAnyWordCue(text, ART_CUES_STRONG);
  const hasFurnitureCue = textHasAnyWordCue(text, FURNITURE_HOME_CUES);
  const hasLightingHardCue = textHasAnyWordCue(text, LIGHTING_HARD_CUES);
  const hasGenericArtWord = matchWordBoundary(text, "art");

  // Hard-stop for obvious lighting/home terms so "ring"/"canvas" wording doesn't misroute lamps.
  if (hasLightingHardCue) {
    return { vertical: "furniture", reason: "evidence_lighting_hard_cue" };
  }

  // Wearables stay Luxury unless copy deliberately mixes incompatible cues (art vs bag, mirrored chest vs handbag, etc.).
  if (hasWearableCue && !verticalHardSignalAmbiguity(product) && !productIsFineArtFurnitureVertical(product)) {
    return { vertical: "luxury", reason: "evidence_wearable_cue" };
  }
  // Art/furniture only wins when supported by meaningful context, not one isolated token.
  if (hasStrongArtCue || (hasGenericArtWord && hasFurnitureCue) || productIsFineArtFurnitureVertical(product)) {
    return { vertical: "furniture", reason: "evidence_art_home_cues" };
  }
  if (hasFurnitureCue && hasDimsOrWeight && !hasWearableCue && !isJewelryProduct(title, desc, product)) {
    return { vertical: "furniture", reason: "evidence_furniture_plus_dimensions" };
  }
  return { vertical: llmDetectedVertical, reason: "llm" };
}

/** True when product is obviously luxury (jewelry, earring, bracelet, pouch, or clearly a luxury accessory).
 *  IMPORTANT: Brand alone is NOT enough — we require accessory/jewelry cues so furniture/housewares from luxury brands stay in Furniture & Home.
 */
function isClearlyLuxury(product) {
  const title = (product.title || "").toLowerCase();
  const tagsStr = getProductTagsArray(product).join(" ").toLowerCase();
  const desc = (product.body_html || "").replace(/<[^>]*>/g, " ").toLowerCase();
  const combined = [title, tagsStr, desc].join(" ");
  const clearlyLuxuryWords = [
    "jewelry", "earring", "earrings", "bracelet", "bracelets", "necklace", "necklaces",
    "pouch", "barrette", "barrettes", "designer accessories", "statement jewelry", "costume jewelry", "luxury-collection"
  ];
  if (clearlyLuxuryWords.some((w) => combined.includes(w))) return true;
  // Brand-based override ONLY when it looks like a wearable/accessory (bag, clutch, scarf, wallet, belt, etc.).
  const isLuxuryBrand = detectBrandFromProduct(product.title, product.vendor);
  if (isLuxuryBrand) {
    const accessoryWords = [
      "bag", "bags", "handbag", "handbags", "tote", "totes", "crossbody",
      "wallet", "wallets", "clutch", "clutches", "backpack", "backpacks",
      "scarf", "scarves", "belt", "belts", "pouch", "small bag"
    ];
    if (accessoryWords.some((w) => combined.includes(w))) return true;
  }
  return false;
}

// Existing taxonomy: Furniture & Home metafield values (exact)
const FURNITURE_TAXONOMY = ["Living Room", "Dining Room", "Office Den", "Rugs", "Art / Mirrors", "Bedroom", "Accessories", "Outdoor / Patio", "Lighting"];
// Type → Furniture & Home metafield value (normalized type key → taxonomy value)
const TYPE_TO_FURNITURE_CATEGORY = {
  "living room": "Living Room", "dining room": "Dining Room", "office den": "Office Den", "office": "Office Den",
  "rugs": "Rugs", "rug": "Rugs", "art / mirrors": "Art / Mirrors", "art mirrors": "Art / Mirrors", "art": "Art / Mirrors", "mirrors": "Art / Mirrors", "mirror": "Art / Mirrors", "painting": "Art / Mirrors", "paintings": "Art / Mirrors",
  "bedroom": "Bedroom", "accessories": "Accessories", "outdoor / patio": "Outdoor / Patio", "outdoor": "Outdoor / Patio", "patio": "Outdoor / Patio",
  "lighting": "Lighting", "lamps": "Lighting", "lamp": "Lighting", "table": "Living Room", "tables": "Living Room", "seating": "Living Room", "decor": "Accessories", "case goods": "Living Room", "home accessories": "Accessories",
};

// Existing taxonomy: Luxury Goods metafield values (exact)
const LUXURY_TAXONOMY = [
  "Handbags", "Totes", "Crossbody", "Small Bags", "Backpacks", "Wallets", "Luggage",
  "Scarves", "Belts", "Necklaces", "Rings", "Bracelets", "Earrings", "Other Jewelry",
  "Accessories", "Other ", "Recently Sold",
];
const TYPE_TO_LUXURY_CATEGORY = {
  "handbag": "Handbags", "handbags": "Handbags", "tote": "Totes", "totes": "Totes", "crossbody": "Crossbody",
  "small bag": "Small Bags", "backpack": "Backpacks", "backpacks": "Backpacks", "wallet": "Wallets", "wallets": "Wallets",
  "luggage": "Luggage", "scarf": "Scarves", "scarves": "Scarves", "belt": "Belts", "belts": "Belts",
  "clutch": "Small Bags", "bag": "Handbags", "bags": "Handbags", "fashion accessories": "Accessories", "wearable": "Accessories", "accessories": "Accessories",
  "jewelry": "Other Jewelry", "jewellery": "Other Jewelry",
  "earring": "Earrings", "earrings": "Earrings",
  "bracelet": "Bracelets", "bracelets": "Bracelets",
  "necklace": "Necklaces", "necklaces": "Necklaces",
  "ring": "Rings", "rings": "Rings",
  "pendant": "Necklaces", "pendants": "Necklaces",
  "brooch": "Other Jewelry", "brooches": "Other Jewelry",
  "barrette": "Other Jewelry", "barrettes": "Other Jewelry",
};

function getFurnitureCategoryFromType(productType) {
  const n = normalizeTypeForMatch(productType);
  if (!n) return "Accessories";
  return TYPE_TO_FURNITURE_CATEGORY[n] ?? "Accessories";
}

function getLuxuryCategoryFromType(productType, soldNow) {
  if (soldNow) return "Recently Sold";
  const n = normalizeTypeForMatch(productType);
  if (!n) return "Other ";
  return TYPE_TO_LUXURY_CATEGORY[n] ?? "Other ";
}

/** Word-boundary match for keyword in text. */
function matchWordBoundary(text, keyword) {
  if (!text || !keyword) return false;
  const k = String(keyword).trim().toLowerCase();
  if (!k) return false;
  const escaped = k.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  try {
    return new RegExp("\\b" + escaped + "\\b", "i").test(String(text));
  } catch {
    return String(text).toLowerCase().includes(k);
  }
}

/** Shoe keywords — explicitly route to Other (no Handbags/Totes/etc. category for footwear). */
const SHOE_KEYWORDS = [
  "sneakers", "sneaker", "pumps", "pump", "heels", "heel", "flats", "flat",
  "boots", "boot", "sandals", "sandal", "loafers", "loafer", "mules", "mule",
  "slides", "slide", "ballerina", "oxfords", "oxford", "footwear", "shoes", "shoe",
];

/** True if title/description indicate footwear — checked before product_type so shoes with type "Accessories" become Other. */
function isShoeProduct(title, descriptionHtml) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const text = [(title || "").trim(), stripHtml(descriptionHtml || "")].filter(Boolean).join(" ").toLowerCase();
  return text && SHOE_KEYWORDS.some((kw) => matchWordBoundary(text, kw));
}

/** Jewelry keywords — title + description only: force Jewelry. */
const JEWELRY_KEYWORDS = [
  "jewelry", "jewellery", "jewel", "earring", "earrings", "bracelet", "bracelets",
  "necklace", "necklaces", "ring", "rings", "pendant", "pendants", "brooch", "brooches",
  "clip-on earring", "clip-on earrings", "statement jewelry", "costume jewelry",
  "wedding band", "stacking band", "eternity band", "opera necklace",
];

/** Ring-style bands often say "band" without "ring" (e.g. hammered gold-tone band, size 8). Exclude obvious non-jewelry bands. */
function isLikelyJewelryBandRing(text) {
  if (!text || typeof text !== "string") return false;
  const lower = text.toLowerCase();
  if (!matchWordBoundary(lower, "band")) return false;
  const blocked = [
    "rubber band",
    "elastic band",
    "headband",
    "hair band",
    "hairband",
    "head band",
    "resistance band",
    "band saw",
    "watch band",
    "marching band",
    "silicone band",
    "smart band",
    "fitness band",
  ];
  if (blocked.some((b) => lower.includes(b))) return false;
  if (/\bsize\s+[0-9]{1,3}(\.\d+)?\b/i.test(lower)) return true;
  if (/\b(wedding|stacking|eternity)\s+bands?\b/i.test(lower)) return true;
  if (
    /\b(hammered|gold-tone|silver-tone|rose gold|white gold|yellow gold|sterling|vermeil|plated)\b/i.test(lower)
  ) {
    return true;
  }
  if (
    /\b(karat|carat|carats|cz|cubic zirconia|diamond|gemstone|moissanite)\b/i.test(lower) ||
    /\b\d{1,2}\s*kt\b/i.test(lower)
  ) {
    return true;
  }
  return false;
}

/** Accessory-only terms (keychains, purse hooks, bag charms) — title + description: force Accessories. */
const ACCESSORY_KEYWORDS = [
  "keychain", "keychains", "key ring", "key rings", "bag charm", "bag charms",
  "purse hook", "purse hooks", "bag hook", "bag hooks",
  "attache purse hook", "attache hook",
  "barrette", "barrettes", "hair accessory", "hair accessories",
  "glove", "gloves",
  "watch", "watches", "wristwatch", "wristwatches", "timepiece", "timepieces",
];

const HOME_CLOCK_PHRASES = [
  "wall clock", "wall clocks", "mantel clock", "mantle clock", "grandfather clock",
  "grandmother clock", "desk clock", "table clock", "alarm clock", "floor clock",
  "cuckoo clock", "regulator clock", "pendulum clock",
];

const WRISTWATCH_FURNITURE_PHRASES = [
  "watch box", "watch boxes", "watch case", "watch cases", "watch winder", "watch winders",
  "watch stand", "watch stands", "watch holder", "watch holders", "watch display",
  "watch storage", "watch organizer", "watch chest", "watch tray", "watch trays",
  ...HOME_CLOCK_PHRASES,
];

const FURNITURE_CURIO_PHRASES = [
  "curio cabinet", "curio cabinets", "curio", "china cabinet", "china cabinets",
  "china hutch", "display cabinet", "display cabinets", "collector cabinet",
  "collectors cabinet", "vitrine", "hutch",
];

const FURNITURE_DOLL_PHRASES = [
  "wood doll", "wooden doll", "vintage doll", "collectible doll", "collector doll",
  "nesting doll", "nesting dolls", "matryoshka", "matryoshkas", "babushka doll",
  "russian doll", "porcelain doll", "dollhouse", "doll house",
];

/** Wearable wristwatch/timepiece — Luxury + Accessories (not furniture; not jewelry; not Other). */
function isWristwatchProduct(title, descriptionHtml, product = null) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const tagsStr = product ? getProductTagsArray(product).join(" ") : "";
  const text = [(title || "").trim(), stripHtml(descriptionHtml || ""), tagsStr].filter(Boolean).join(" ").toLowerCase();
  if (!text) return false;
  if (WRISTWATCH_FURNITURE_PHRASES.some((phrase) => text.includes(phrase))) return false;
  return ["watch", "watches", "wristwatch", "wristwatches", "timepiece", "timepieces"].some((kw) =>
    matchWordBoundary(text, kw)
  );
}

function productLooksLikeWristwatchLuxury(product) {
  if (!product) return false;
  return isWristwatchProduct(product.title || "", product.body_html || "", product);
}

function productClassificationText(product) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const tagsStr = product ? getProductTagsArray(product).join(" ") : "";
  return [
    (product?.title || "").trim(),
    stripHtml(product?.body_html || ""),
    (product?.product_type || "").trim(),
    tagsStr,
  ]
    .filter(Boolean)
    .join(" ")
    .toLowerCase();
}

/** Home decor clocks (wall/mantel/desk/etc.) — always Furniture, never Luxury wristwear. */
function productLooksLikeHomeClock(product) {
  if (!product) return false;
  const text = productClassificationText(product);
  if (!text) return false;
  if (HOME_CLOCK_PHRASES.some((phrase) => text.includes(phrase))) return true;
  if (isWristwatchProduct(product.title || "", product.body_html || "", product)) return false;
  return matchWordBoundary(text, "clock") || matchWordBoundary(text, "clocks");
}

/** Curio / china / display cabinets — always Furniture (never Luxury). */
function productLooksLikeFurnitureCurio(product) {
  if (!product) return false;
  const text = productClassificationText(product);
  if (!text) return false;
  return FURNITURE_CURIO_PHRASES.some(
    (phrase) => text.includes(phrase) || matchWordBoundary(text, phrase)
  );
}

/** Decorative/collectible dolls — always Furniture (never Luxury wearables). */
function productLooksLikeFurnitureDoll(product) {
  if (!product) return false;
  const text = productClassificationText(product);
  if (!text) return false;
  if (FURNITURE_DOLL_PHRASES.some((phrase) => text.includes(phrase))) return true;
  return matchWordBoundary(text, "doll") || matchWordBoundary(text, "dolls");
}

/** Bag/agenda terms — if present, never force to Accessories; use real category (Crossbody, Handbags, etc.) or Other. */
const BAG_AGENDA_KEYWORDS = [
  "crossbody", "handbag", "handbags", "tote", "totes", "wallet", "wallets", "clutch", "backpack", "backpacks",
  "luggage", "satchel", "shoulder bag", "small bag", "pochette", "agenda", "agenda cover", "notepad", "notebook",
  "document holder", "folio", "business card case", "ipad case", "tablet case",
];

/** Wearables (bags, backpacks, gloves, etc.) are Luxury — never Furniture unless merchant tagged FH/X. */
function productMustBeLuxuryVertical(product) {
  if (productIsLuxuryScarf(product)) return true;
  if (productIsFineArtFurnitureVertical(product)) return false;
  // Intake / ecommerce category wins — never guess Luxury over FH, X, or ACCESSORIES.
  if (productHasFurnitureCategoryAuthority(product)) return false;
  if (hasExplicitFurnitureVerticalTag(product)) return false;
  if (productLooksLikeFurnitureDoll(product)) return false;
  if (
    holidayHomeDecorFromText({
      title: product?.title || "",
      bodyHtml: product?.body_html || "",
      tags: getProductTagsArray(product).join(" "),
    })
  ) {
    return false;
  }
  const title = product?.title || "";
  const description = product?.body_html || "";
  if (isBagOrAgendaProduct(title, description)) return true;
  if (isBeltProduct(title, description)) return true;
  if (isAccessoryProduct(title, description)) return true;
  if (hasStrongLuxurySignalsInTitle(product)) return true;
  if (productLooksLikeFootwearLuxury(product) && !productLooksLikeFineArtWallDecor(product)) return true;
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const text = [title, stripHtml(description)].filter(Boolean).join(" ").toLowerCase();
  if (textHasAnyWordCue(text, LUXURY_WEARABLE_CUES)) return true;
  if (
    isJewelryProduct(title, description, product) &&
    !productLooksLikeFurnitureTrap(product) &&
    !productLooksLikeHomeDecorTray(product)
  ) {
    return true;
  }
  return false;
}

function hasExplicitFurnitureVerticalTag(product) {
  return getEcommerceVerticalOverrideFromTags(getProductTagsArray(product))?.vertical === "furniture";
}

/** True if title or description indicate a bag or agenda — do NOT categorize as Accessories. */
function isBagOrAgendaProduct(title, descriptionHtml) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const desc = stripHtml(descriptionHtml || "").trim();
  const text = [(title || "").trim(), desc].filter(Boolean).join(" ").toLowerCase();
  if (!text) return false;
  return BAG_AGENDA_KEYWORDS.some((kw) => matchWordBoundary(text, kw));
}

/** Drawer/case hardware — copy often says "ring pull(s)"; must not match jewelry keyword `ring`. */
function textSuggestsFurnitureRingHardware(text) {
  if (!text || typeof text !== "string") return false;
  const lower = text.toLowerCase();
  return (
    /\bring\s+pulls?\b/i.test(lower) ||
    /\bring\s+pull\s+hardware\b/i.test(lower) ||
    /\b(drop|decorative)\s+ring\s+pulls?\b/i.test(lower) ||
    /\bpulls?\s+with\s+(chrome|brass|bronze|nickel)?\s*rings?\b/i.test(lower)
  );
}

/** True if title or description indicate jewelry — force Jewelry. */
function isJewelryProduct(title, descriptionHtml, product = null) {
  if (isWristwatchProduct(title, descriptionHtml, product)) return false;
  const titleText = (title || "").trim();
  if (/\bbrooch(es)?\b/i.test(titleText)) return true;

  const wearableCheckProduct = product || {
    title: title || "",
    body_html: descriptionHtml || "",
    product_type: "",
    tags: [],
  };
  // Title says pendant/earring/etc. — wins over furniture staging copy (trinket dish, glass jar, etc.)
  if (productTitleLooksLikeWearableJewelry(wearableCheckProduct)) return true;
  if (productIsWearableJewelryPendant(wearableCheckProduct)) return true;

  const trapCheckProduct = product || { title: title || "", product_type: "", tags: [] };
  if (productLooksLikeFurnitureTrap(trapCheckProduct)) return false;
  if (productLooksLikeHomeDecorTray(trapCheckProduct)) return false;
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const desc = stripHtml(descriptionHtml || "").trim();
  const text = [(title || "").trim(), desc].filter(Boolean).join(" ").toLowerCase();
  if (!text) return false;
  if (textSuggestsFurnitureRingHardware(text)) return false;
  const forCase = product || {
    title: title || "",
    body_html: descriptionHtml || "",
    product_type: "",
    tags: [],
  };
  if (productLooksLikeFurnitureCaseGoods(forCase)) return false;
  const pseudo = { title: title || "", body_html: descriptionHtml || "", product_type: "", tags: "" };
  if (productLooksLikeBookFilmOrMedia(pseudo)) return false;
  if (productLooksLikeFurnitureHomeBox(pseudo)) return false;
  if (productLooksLikeFurnitureHomeGlassware(pseudo)) return false;
  if (
    productLooksLikeLightingFixture(pseudo) &&
    !productTitleLooksLikeWearableJewelry(pseudo) &&
    !matchWordBoundary(text, "pendant") &&
    !matchWordBoundary(text, "pendants")
  ) {
    return false;
  }
  if (isLikelyJewelryBandRing(text)) return true;
  return JEWELRY_KEYWORDS.some((kw) => matchWordBoundary(text, kw));
}

/** True if title or description indicate accessory terms (non-jewelry) — force Accessories. */
function isAccessoryProduct(title, descriptionHtml) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const desc = stripHtml(descriptionHtml || "").trim();
  const text = [(title || "").trim(), desc].filter(Boolean).join(" ").toLowerCase();
  if (!text) return false;
  return ACCESSORY_KEYWORDS.some((kw) => matchWordBoundary(text, kw));
}

/** Pick the best luxury jewelry subcategory from title/description keywords. */
function detectLuxuryJewelrySubcategory(title, descriptionHtml, product = null) {
  if (isWristwatchProduct(title, descriptionHtml, product)) return null;
  if (!isJewelryProduct(title, descriptionHtml, product)) return null;

  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const titleText = (title || "").trim().toLowerCase();
  const descText = stripHtml(descriptionHtml || "").trim().toLowerCase();

  const tryMatch = (text) => {
    if (!text) return null;
    for (const cat of LUXURY_JEWELRY_CATEGORIES) {
      const keywords = CATEGORY_KEYWORDS[cat];
      if (!Array.isArray(keywords)) continue;
      for (const kw of keywords) {
        if (matchWordBoundary(text, kw)) return cat;
      }
    }
    return null;
  };

  const titleHit = tryMatch(titleText);
  if (titleHit) return titleHit;
  if (isLikelyJewelryBandRing(titleText)) return "Rings";
  if (/\bbrooch(es)?\b/i.test(title || "")) return "Other Jewelry";

  const descHit = tryMatch(descText);
  if (descHit) return descHit;
  if (isLikelyJewelryBandRing([titleText, descText].filter(Boolean).join(" "))) return "Rings";
  return "Other Jewelry";
}

/** Luxury keyword evidence + confidence for LLM_CATEGORY_CONFIDENCE_THRESHOLD gating. */
function detectLuxuryCategoryEvidence(title, descriptionHtml, product = null) {
  const stripHtml = (html) => (html || "").replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
  const titleText = (title || "").trim().toLowerCase();
  const descText = stripHtml(descriptionHtml || "").trim().toLowerCase();
  const combined = [titleText, descText].filter(Boolean).join(" ");
  if (!combined) return { category: null, confidence: 0, reason: "empty" };

  if (isWristwatchProduct(title, descriptionHtml, product)) {
    return { category: "Accessories", confidence: 1, reason: "wristwatch" };
  }

  const scarfProduct = product || { title: title || "", body_html: descriptionHtml || "" };
  if (productIsLuxuryScarf(scarfProduct)) {
    return { category: "Scarves", confidence: 1, reason: "luxury_scarf" };
  }

  if (product && productLooksLikeFurnitureTrap(product)) {
    return { category: null, confidence: 0, reason: "furniture_home_trap" };
  }
  if (product && productLooksLikeHomeDecorTray(product)) {
    return { category: null, confidence: 0, reason: "home_decor_tray" };
  }

  if (textSuggestsFurnitureRingHardware(combined)) return { category: null, confidence: 0, reason: "furniture_ring_pull" };

  if (SHOE_KEYWORDS.some((kw) => matchWordBoundary(combined, kw))) {
    return { category: "Other ", confidence: 1, reason: "footwear" };
  }

  const pseudoForCase = product || {
    title: title || "",
    body_html: descriptionHtml || "",
    product_type: "",
    tags: [],
  };
  if (productLooksLikeFurnitureCaseGoods(pseudoForCase)) return { category: null, confidence: 0, reason: "case_goods" };

  const pseudoForMedia = { title: title || "", body_html: descriptionHtml || "", product_type: "", tags: "" };
  const blockedMedia =
    productLooksLikeBookFilmOrMedia(pseudoForMedia) ||
    productLooksLikeFurnitureHomeBox(pseudoForMedia) ||
    productLooksLikeFurnitureHomeGlassware(pseudoForMedia) ||
    productLooksLikeLightingFixture(pseudoForMedia);

  if (
    !isBagOrAgendaProduct(title, descriptionHtml) &&
    !blockedMedia &&
    (JEWELRY_KEYWORDS.some((kw) => matchWordBoundary(combined, kw)) || isLikelyJewelryBandRing(combined))
  ) {
    const subcategory = detectLuxuryJewelrySubcategory(title, descriptionHtml, product) ?? "Other Jewelry";
    const jewelryTitle =
      JEWELRY_KEYWORDS.some((kw) => matchWordBoundary(titleText, kw)) || isLikelyJewelryBandRing(titleText);
    return { category: subcategory, confidence: jewelryTitle ? 0.9 : 0.82, reason: "jewelry_keywords" };
  }

  if (ACCESSORY_KEYWORDS.some((kw) => matchWordBoundary(combined, kw))) {
    const titleAcc = ACCESSORY_KEYWORDS.some((kw) => matchWordBoundary(titleText, kw));
    return { category: "Accessories", confidence: titleAcc ? 0.85 : 0.74, reason: "accessory_keywords" };
  }

  const stationeryHit = (txt) =>
    !!txt &&
    (matchWordBoundary(txt, "document holder") ||
      matchWordBoundary(txt, "agenda") ||
      matchWordBoundary(txt, "folio") ||
      matchWordBoundary(txt, "business card case"));

  if (stationeryHit(combined)) {
    const titleSt = stationeryHit(titleText);
    return { category: "Other ", confidence: titleSt ? 0.88 : 0.76, reason: "stationery" };
  }

  const tryMatch = (text) => {
    if (!text) return null;
    for (const [category, keywords] of Object.entries(CATEGORY_KEYWORDS)) {
      if (!Array.isArray(keywords)) continue;
      for (const kw of keywords) {
        if (matchWordBoundary(text, kw)) return category;
      }
    }
    return null;
  };

  const titleHit = tryMatch(titleText);
  if (titleHit) return { category: titleHit, confidence: 0.86, reason: "luxury_title_keyword" };
  const descHit = tryMatch(descText);
  if (descHit) return { category: descHit, confidence: 0.72, reason: "luxury_description_keyword" };

  return { category: null, confidence: 0, reason: "no_keyword_match" };
}

/** Detect luxury category from title/description when product_type is empty or unmatched. Title-first: match on title before description so accessory mentions (e.g. "comes with clutch") don't override the main product. */
function detectLuxuryCategoryFromTitle(title, descriptionHtml, product = null) {
  return detectLuxuryCategoryEvidence(title, descriptionHtml, product).category;
}

/** In-memory map: display name (and slug) -> Webflow category item ID. Filled by loadFurnitureCategoryMap(). */
let furnitureCategoryMapCache = null;

/** Allowed Webflow Option values for furniture CMS `ec-product-type` (loaded from collection schema). */
let furnitureEcProductTypeAllowlist = null;

function parseEcProductTypeOptionsFromCollectionFields(fields) {
  if (!Array.isArray(fields)) return [];
  const field = fields.find((f) => f?.slug === "ec-product-type");
  if (!field) return [];
  const options = field.validations?.options ?? [];
  return options
    .map((o) => {
      if (typeof o === "string") return o;
      if (o?.name) return String(o.name);
      if (o?.id) return String(o.id);
      return null;
    })
    .filter(Boolean);
}

async function loadFurnitureEcProductTypeAllowlist() {
  if (furnitureEcProductTypeAllowlist) return furnitureEcProductTypeAllowlist;
  const config = getWebflowConfig("furniture");
  if (!config?.collectionId || !config?.token) {
    furnitureEcProductTypeAllowlist = new Set();
    return furnitureEcProductTypeAllowlist;
  }
  try {
    const resp = await axios.get(`https://api.webflow.com/v2/collections/${config.collectionId}`, {
      headers: { Authorization: `Bearer ${config.token}`, accept: "application/json" },
    });
    const names = parseEcProductTypeOptionsFromCollectionFields(resp.data?.fields);
    furnitureEcProductTypeAllowlist = new Set(names);
    webflowLog("info", {
      event: "furniture_ec_product_type.loaded",
      collectionId: config.collectionId,
      count: names.length,
    });
  } catch (err) {
    furnitureEcProductTypeAllowlist = new Set();
    webflowLog("warn", {
      event: "furniture_ec_product_type.load_failed",
      message: err.message,
    });
  }
  return furnitureEcProductTypeAllowlist;
}

/** Omit ec-product-type when Shopify value is not a Webflow Option (e.g. ART-GENERAL). */
function furnitureEcProductTypeForWebflow(productType, existingValue) {
  const allow = furnitureEcProductTypeAllowlist;
  const raw = productType != null ? String(productType).trim() : "";
  const existing = existingValue != null ? String(existingValue).trim() : "";
  if (!allow?.size) {
    return existing || null;
  }
  if (raw && allow.has(raw)) return raw;
  if (raw) {
    const ci = [...allow].find((a) => a.toLowerCase() === raw.toLowerCase());
    if (ci) return ci;
  }
  if (existing && allow.has(existing)) return existing;
  return null;
}

function cacheEntryAfterCreateOnlySkip(product, cacheEntry, currentHash, currentContentHash, shopifyProductId, webflowId, vertical, qty) {
  return {
    hash: currentHash,
    contentHash: currentContentHash,
    webflowId,
    lastQty: qty,
    vertical,
    ...cacheSyncMeta(product, cacheEntry, qty),
  };
}

/** Fetch Categories collection from Webflow and build name/slug -> item ID map so we don't need env vars. */
async function loadFurnitureCategoryMap() {
  if (furnitureCategoryMapCache) return furnitureCategoryMapCache;
  const siteId = resaleEnv("RESALE_WEBFLOW_SITE_ID", "WEBFLOW_RESALE_SITE_ID");
  const token = resaleEnv("RESALE_TOKEN", "WEBFLOW_RESALE_TOKEN");
  if (!siteId || !token) {
    webflowLog("info", { event: "furniture_categories.skip", reason: "missing RESALE_WEBFLOW_SITE_ID or RESALE_TOKEN" });
    return {};
  }
  try {
    const collResp = await axios.get(`https://api.webflow.com/v2/sites/${siteId}/collections`, {
      headers: { Authorization: `Bearer ${token}`, accept: "application/json" },
    });
    const collections = collResp.data?.collections ?? [];
    const categoriesColl = collections.find(
      (c) => (c.displayName && c.displayName.toLowerCase() === "categories") || (c.slug && c.slug.toLowerCase() === "category")
    );
    if (!categoriesColl?.id) {
      webflowLog("info", { event: "furniture_categories.skip", reason: "no Categories collection found" });
      return {};
    }
    const map = {};
    let offset = 0;
    const limit = 100;
    while (true) {
      const itemsResp = await axios.get(
        `https://api.webflow.com/v2/collections/${categoriesColl.id}/items`,
        { params: { limit, offset }, headers: { Authorization: `Bearer ${token}`, accept: "application/json" } }
      );
      const items = itemsResp.data?.items ?? [];
      for (const item of items) {
        const id = item.id;
        if (!id || !/^[a-f0-9]{24}$/i.test(id)) continue;
        const name = item.fieldData?.name ?? item.name;
        if (name && typeof name === "string") map[name.trim()] = id;
        const slug = item.fieldData?.slug ?? item.slug;
        if (slug && typeof slug === "string") map[slug.trim()] = id;
      }
      if (items.length < limit) break;
      offset += limit;
    }
    furnitureCategoryMapCache = map;
    webflowLog("info", { event: "furniture_categories.loaded", count: Object.keys(map).length });
    return map;
  } catch (err) {
    webflowLog("warn", { event: "furniture_categories.load_failed", message: err.message });
    return {};
  }
}

/** How long warm Webflow indexes are reused across webhook syncs (default 5 min). */
const WEBFLOW_INDEX_TTL_MS = Math.max(
  30_000,
  parseInt(process.env.WEBFLOW_INDEX_TTL_MS || "300000", 10) || 300_000
);

let luxuryItemIndexLoadedAt = 0;
let luxuryItemIndexInflight = null;

/** Pre-load Luxury CMS items once → O(1) lookup. Shared across webhooks with TTL. */
async function loadLuxuryItemIndex({ force = false } = {}) {
  const now = Date.now();
  if (
    !force &&
    luxuryItemIndex?.complete &&
    now - luxuryItemIndexLoadedAt < WEBFLOW_INDEX_TTL_MS
  ) {
    return luxuryItemIndex;
  }
  if (luxuryItemIndexInflight) return luxuryItemIndexInflight;

  luxuryItemIndexInflight = (async () => {
    try {
      const config = getWebflowConfig("luxury");
      if (!config?.collectionId || !config?.token) {
        webflowLog("warn", {
          event: "luxury_item_index.skip",
          reason: "missing WEBFLOW_COLLECTION_ID or WEBFLOW_TOKEN",
        });
        luxuryItemIndex = null;
        luxuryItemIndexLoadedAt = 0;
        return null;
      }
      await loadLuxuryCmsGalleryImageFieldSlugs();
      const byShopifyId = new Map();
      const byShopifyIdAll = new Map();
      const bySlug = new Map();
      const byUrl = new Map();
      const byName = new Map();
      const bySku = new Map();
      let offset = 0;
      const limit = 100;
      while (true) {
        const url = `https://api.webflow.com/v2/collections/${config.collectionId}/items?limit=${limit}&offset=${offset}`;
        let resp;
        try {
          resp = await axios.get(url, {
            headers: { Authorization: `Bearer ${config.token}`, accept: "application/json" },
          });
        } catch (err) {
          luxuryItemIndex = null;
          luxuryItemIndexLoadedAt = 0;
          webflowLog("error", {
            event: "luxury_item_index.load_failed",
            collectionId: config.collectionId,
            offset,
            status: err.response?.status ?? null,
            message: err.message,
            responseData: err.response?.data,
            hint:
              "WEBFLOW_COLLECTION_ID must be the L+F Handbags CMS collection (e.g. 690f5df0104c97b31cf06b5e), not an old/deleted collection id.",
          });
          return null;
        }
        const items = resp.data?.items ?? [];
        for (const item of items) {
          const fd = item.fieldData || {};
          const wfId = fd["shopify-product-id"] ? String(fd["shopify-product-id"]) : null;
          const wfUrl = fd["shopify-url"] ? String(fd["shopify-url"]).trim() : null;
          const wfSlug = (fd["slug"] || fd["shopify-slug-2"]) ? String(fd["slug"] || fd["shopify-slug-2"]).trim() : null;
          if (wfId) rememberIndexedShopifyProduct({ byShopifyId, byShopifyIdAll }, wfId, item, fd.name);
          if (wfUrl) byUrl.set(wfUrl, item);
          if (wfSlug) bySlug.set(wfSlug, item);
          const nameKey = normalizeProductNameForIndex(fd.name);
          if (nameKey && !byName.has(nameKey)) byName.set(nameKey, item);
          rememberCatalogSkus(bySku, item);
        }
        if (items.length < limit) break;
        offset += limit;
      }
      luxuryItemIndex = { byShopifyId, byShopifyIdAll, bySlug, byUrl, byName, bySku, complete: true };
      luxuryItemIndexLoadedAt = Date.now();
      webflowLog("info", { event: "luxury_item_index.loaded", count: byShopifyId.size, byName: byName.size });
      return luxuryItemIndex;
    } finally {
      luxuryItemIndexInflight = null;
    }
  })();
  return luxuryItemIndexInflight;
}


/** Normalize product name for index
/** Normalize product name for index (so we can find by name and avoid duplicate creates). */
function normalizeProductNameForIndex(name) {
  return stripNoLongerAvailableSuffix(name).toLowerCase().replace(/\s+/g, " ");
}

/** Index Shopify / Webflow SKU codes already stored on the catalog row. */
function rememberIndexedSku(bySku, entry, raw) {
  if (!bySku || !entry) return;
  const key = normalizeListingSkuKey(raw);
  if (!key) return;
  if (!bySku.has(key)) bySku.set(key, entry);
  const fd = entry.fieldData || {};
  listingSkuStore.upsert(
    {
      sku: String(raw).trim(),
      productId: fd["shopify-product-id"] ? String(fd["shopify-product-id"]) : "",
      title: fd.name || fd.title || "",
      price: fd.price != null ? String(fd.price) : "",
      productUrl: fd["shopify-url"] ? String(fd["shopify-url"]).trim() : "",
      handle: fd.slug || fd["shopify-slug-2"] || "",
      width: fd.width,
      depth: fd.depth || fd.length,
      height: fd.height,
      weight: fd.weight,
      sold: listingLooksSold(fd.name || fd.title || ""),
    },
    { source: "webflow_index" }
  );
}

function rememberListingSku(listing, source) {
  const sku = String(listing?.sku || "").trim();
  if (!sku) return;
  listingSkuStore.upsert(
    {
      sku,
      variantId: listing.variantId,
      productId: listing.productId || listing.shopifyProductId,
      title: listing.title,
      price: listing.price,
      productUrl: listing.productUrl,
      shopifyOnlineUrl: listing.shopifyOnlineUrl,
      handle: listing.handle,
      description: listing.description,
      images: listing.images,
      vendor: listing.vendor,
      productType: listing.productType,
      luxuryGoodsCategory: listing.luxuryGoodsCategory,
      tags: listing.tags,
      metafields: listing.metafields,
      freightClass: listing.freight_class,
      vertical: listing.vertical,
      width: listing.width,
      depth: listing.depth,
      height: listing.height,
      weight: listing.weight,
      sold: listing.sold === true,
    },
    { source: source || "lookup" }
  );
}

function listingFromStoredSku(rawSku) {
  const stored = listingSkuStore.findBySku(rawSku);
  return stored ? listingFromStoredSkuRecord(stored) : null;
}

/** Write every Shopify variant SKU the sync sees. The row stays after the product sells. */
function rememberShopifyProductVariants(product, extra = {}) {
  const variants = Array.isArray(product?.variants) ? product.variants : [];
  if (!variants.length || !product) return 0;
  const dims = getDimensionsFromProduct(product);
  const titleDims = parseDimsFromTitle(product.title || "");
  const handle = String(product.handle || "").trim();
  const prefix = (process.env.LISTING_PRODUCT_URL_PREFIX || "https://www.lostandfoundresale.com/product")
    .trim()
    .replace(/\/$/, "");
  const images = (product.images || []).map((img) => img?.src || img?.url).filter(Boolean);
  const tags = getProductTagsArray(product);
  const qty = getPrimaryVariantInventoryQuantity(product);
  const sold =
    extra.sold === true ||
    shopifyQtySaysSold(qty) ||
    String(product.status || "").toLowerCase() === "archived" ||
    listingLooksSold(product.title || "");
  const metafields = Array.isArray(product.metafields)
    ? product.metafields.map((m) => ({
        namespace: m.namespace,
        key: m.key,
        value: m.value,
      }))
    : [];
  let saved = 0;
  for (const variant of variants) {
    const sku = String(variant?.sku || "").trim();
    if (!sku) continue;
    rememberListingSku(
      {
        sku,
        variantId: variant.id,
        productId: product.id,
        title: product.title || "",
        price: variant.price != null ? String(variant.price) : "",
        productUrl: handle ? `${prefix}/${handle}` : "",
        handle,
        description: stripListingDescriptionHtml(product.body_html || ""),
        images,
        vendor: product.vendor || null,
        productType: product.product_type || null,
        tags,
        metafields,
        vertical: extra.vertical || "shopify",
        width: dims.width ?? titleDims?.width ?? null,
        depth: dims.length ?? titleDims?.depth ?? null,
        height: dims.height ?? titleDims?.height ?? null,
        weight: variantWeightToLb(variant) || dims.weight,
        sold,
      },
      extra.source || "shopify_sync"
    );
    saved += 1;
  }
  return saved;
}

function rememberCatalogSkus(bySku, entry) {
  if (!entry) return;
  const fd = entry.fieldData || {};
  for (const raw of [fd.sku, fd.SKU, fd["shopify-sku"], fd["item-sku"], fd["product-sku"]]) {
    rememberIndexedSku(bySku, entry, raw);
  }
  for (const sku of entry.skus || []) {
    const sfd = sku?.fieldData || {};
    rememberIndexedSku(bySku, entry, sfd.sku);
    rememberIndexedSku(bySku, entry, sfd.SKU);
    if (typeof sku?.sku === "string") rememberIndexedSku(bySku, entry, sku.sku);
  }
}

/** Pre-load Furniture products once → O(1) lookup. Shared across webhooks with TTL. */
async function loadFurnitureProductIndex({ force = false } = {}) {
  const now = Date.now();
  if (
    !force &&
    furnitureProductIndex?.complete &&
    now - furnitureProductIndexLoadedAt < WEBFLOW_INDEX_TTL_MS
  ) {
    return furnitureProductIndex;
  }
  if (furnitureProductIndexInflight) return furnitureProductIndexInflight;

  furnitureProductIndexInflight = (async () => {
    try {
      const config = getWebflowConfig("furniture");
      if (!config?.token) return null;
      const byShopifyId = new Map();
      const byShopifyIdAll = new Map();
      const bySlug = new Map();
      const byName = new Map();
      const byUrl = new Map();
      const bySku = new Map();
      let offset = 0;
      const limit = 100;

      if (furnitureUsesEcommerceApi(config)) {
        while (true) {
          const url = `https://api.webflow.com/v2/sites/${config.siteId}/products?limit=${limit}&offset=${offset}`;
          const resp = await axios.get(url, {
            headers: { Authorization: `Bearer ${config.token}`, accept: "application/json" },
          });
          const raw = resp.data?.products ?? resp.data?.items ?? [];
          const list = Array.isArray(raw) ? raw : [];
          for (const listItem of list) {
            const product = listItem.product ?? listItem;
            const skus = listItem.skus ?? product.skus ?? [];
            const fd = product.fieldData || {};
            const wfId = fd["shopify-product-id"] ? String(fd["shopify-product-id"]) : null;
            const wfSlug = (fd["slug"] || fd["shopify-slug-2"]) ? String(fd["slug"] || fd["shopify-slug-2"]).trim() : null;
            const wfName = fd.name ?? product.name;
            const entry = { ...product, skus };
            if (wfId) rememberIndexedShopifyProduct({ byShopifyId, byShopifyIdAll }, wfId, entry, wfName);
            if (wfSlug) bySlug.set(wfSlug, entry);
            const nameKey = normalizeProductNameForIndex(wfName);
            if (nameKey && !byName.has(nameKey)) byName.set(nameKey, entry);
            rememberCatalogSkus(bySku, entry);
          }
          if (list.length < limit) break;
          offset += limit;
        }
        furnitureProductIndex = { byShopifyId, byShopifyIdAll, bySlug, byName, bySku, complete: true };
        furnitureProductIndexLoadedAt = Date.now();
        webflowLog("info", { event: "furniture_product_index.loaded", mode: "ecommerce", count: byShopifyId.size, byName: byName.size });
        return furnitureProductIndex;
      }

      if (!config.collectionId) return null;
      while (true) {
        const url = `https://api.webflow.com/v2/collections/${config.collectionId}/items?limit=${limit}&offset=${offset}`;
        let resp;
        try {
          resp = await axios.get(url, {
            headers: { Authorization: `Bearer ${config.token}`, accept: "application/json" },
          });
        } catch (err) {
          furnitureProductIndex = null;
          furnitureProductIndexLoadedAt = 0;
          webflowLog("error", {
            event: "furniture_product_index.load_failed",
            collectionId: config.collectionId,
            offset,
            status: err.response?.status ?? null,
            message: err.message,
            responseData: err.response?.data,
          });
          return null;
        }
        const items = resp.data?.items ?? [];
        for (const item of items) {
          const fd = item.fieldData || {};
          const wfId = fd["shopify-product-id"] ? String(fd["shopify-product-id"]) : null;
          const wfUrl = fd["shopify-url"] ? String(fd["shopify-url"]).trim() : null;
          const wfSlug = (fd["slug"] || fd["shopify-slug-2"]) ? String(fd["slug"] || fd["shopify-slug-2"]).trim() : null;
          if (wfId) rememberIndexedShopifyProduct({ byShopifyId, byShopifyIdAll }, wfId, item, fd.name);
          if (wfUrl) byUrl.set(wfUrl, item);
          if (wfSlug) bySlug.set(wfSlug, item);
          const nameKey = normalizeProductNameForIndex(fd.name);
          if (nameKey && !byName.has(nameKey)) byName.set(nameKey, item);
          rememberCatalogSkus(bySku, item);
        }
        if (items.length < limit) break;
        offset += limit;
      }
      furnitureProductIndex = { byShopifyId, byShopifyIdAll, bySlug, byName, byUrl, bySku, complete: true };
      furnitureProductIndexLoadedAt = Date.now();
      webflowLog("info", { event: "furniture_product_index.loaded", mode: "cms", count: byShopifyId.size, byName: byName.size });
      return furnitureProductIndex;
    } finally {
      furnitureProductIndexInflight = null;
    }
  })();
  return furnitureProductIndexInflight;
}

/** Pre-load Furniture SKUs by product ID once → O(1) lookup. Shared across webhooks with TTL. */
let furnitureSkuIndexLoadedAt = 0;
let furnitureSkuIndexInflight = null;

async function loadFurnitureSkuIndex({ force = false } = {}) {
  const now = Date.now();
  if (!force && furnitureSkuIndex && now - furnitureSkuIndexLoadedAt < WEBFLOW_INDEX_TTL_MS) {
    return furnitureSkuIndex;
  }
  if (furnitureSkuIndexInflight) return furnitureSkuIndexInflight;

  furnitureSkuIndexInflight = (async () => {
    try {
      const config = getWebflowConfig("furniture");
      if (!config?.skuCollectionId || !config?.token) return null;
      const byProductId = new Map();
      let offset = 0;
      const limit = 100;
      while (true) {
        const url = `https://api.webflow.com/v2/collections/${config.skuCollectionId}/items?limit=${limit}&offset=${offset}`;
        const resp = await axios.get(url, {
          headers: { Authorization: `Bearer ${config.token}`, accept: "application/json" },
        });
        const items = resp.data?.items ?? [];
        for (const item of items) {
          const productRef = item.fieldData?.product;
          if (productRef) byProductId.set(String(productRef), item);
        }
        if (items.length < limit) break;
        offset += limit;
      }
      furnitureSkuIndex = byProductId;
      furnitureSkuIndexLoadedAt = Date.now();
      webflowLog("info", { event: "furniture_sku_index.loaded", count: byProductId.size });
      return furnitureSkuIndex;
    } finally {
      furnitureSkuIndexInflight = null;
    }
  })();
  return furnitureSkuIndexInflight;
}

/** Ecommerce category must be an ItemRef (Webflow collection item ID). Uses Webflow Categories if loaded; else env vars. */
function resolveFurnitureCategoryRef(displayCategory) {
  if (!displayCategory || typeof displayCategory !== "string") return null;
  if (furnitureCategoryMapCache && furnitureCategoryMapCache[displayCategory]) {
    return furnitureCategoryMapCache[displayCategory];
  }
  const key = displayCategory.replace(/\s*\/\s*/g, "_").replace(/\s+/g, "_").toUpperCase().replace(/[^A-Z0-9_]/g, "");
  const envKey = `FURNITURE_CATEGORY_${key}`;
  const id = process.env[envKey];
  const trimmed = id && String(id).trim();
  if (!trimmed) return null;
  if (!/^[a-f0-9]{24}$/i.test(trimmed)) return null;
  return trimmed;
}

/* ======================================================
   DIMENSIONS — extract from Shopify (Furniture)
   Native: weight, width, height, length on variant.
   Metafields: custom.width, custom.height, custom.length.
   Tags: "Width: 48", "Height: 18", "Depth: 18", "Weight: 10" (ecommerce tags; used as fallback).
   If missing → dimensions_status = "missing".
====================================================== */
function getProductTagsArray(product) {
  const t = product.tags;
  let raw = [];
  if (Array.isArray(t)) raw = t;
  else if (typeof t === "string") raw = t.split(",").map((s) => s.trim()).filter(Boolean);
  /** Traxia often stores "LG, brooch, pin-brooch, …" as one Shopify tag string. */
  const expanded = [];
  for (const tag of raw) {
    const s = String(tag || "").trim();
    if (!s) continue;
    if (s.includes(",")) {
      for (const part of s.split(",")) {
        const p = part.trim();
        if (p) expanded.push(p);
      }
    } else {
      expanded.push(s);
    }
  }
  return expanded;
}

/** Traxia system tag e.g. "Category: JEWELRY". */
function getTraxiaCategoryFromTags(tags) {
  if (!Array.isArray(tags)) return null;
  for (const raw of tags) {
    const m = String(raw || "").match(/^Category:\s*(.+)$/i);
    if (m) return m[1].trim();
  }
  return null;
}

function productHasJewelryCategoryTag(product) {
  const cat = getTraxiaCategoryFromTags(getProductTagsArray(product));
  if (!cat) return false;
  if (/\bjewel/i.test(cat)) return true;
  return /\b(necklace|ring|bracelet|earring)\b/i.test(cat);
}

/** Traxia "Category: ACCESSORIES" — Furniture & Home decor (not Luxury), unless LG or JEWELRY. */
function productHasFurnitureAccessoriesCategoryTag(product) {
  const cat = getTraxiaCategoryFromTags(getProductTagsArray(product));
  return Boolean(cat && /^\s*accessories\s*$/i.test(cat));
}

function getFurnitureCategoryManualOverride(tags, product = null) {
  const fromLetter = getFurnitureCategoryOverrideFromEcommerceTags(tags);
  if (fromLetter) {
    // Intake FH + B (Bedroom) etc. always win — never let Traxia ACCESSORIES overwrite.
    return { category: fromLetter.category, letter: fromLetter.letter, source: "ecommerce_letter_tag" };
  }
  // Full room labels on tags (from Intake listing-update / prior sync).
  if (Array.isArray(tags)) {
    for (const raw of tags) {
      const t = String(raw || "").trim();
      if (!t) continue;
      if (FURNITURE_TAXONOMY.includes(t) && t !== "Accessories") {
        return { category: t, letter: null, source: "ecommerce_category_label_tag" };
      }
    }
  }
  // Product type already healed to Bedroom / Living Room by listing-update.
  const productType = String(product?.product_type || "").trim();
  if (productType && FURNITURE_TAXONOMY.includes(productType) && productType !== "Accessories") {
    return { category: productType, letter: null, source: "shopify_product_type" };
  }
  // Traxia "Category: ACCESSORIES" only locks vertical to Furniture — NOT subcategory.
  // Beds/consoles often carry that Traxia tag while Intake Website Categories = Bedroom/Living Room.
  // Subcategory comes from letter tags, product_type, or keyword/LLM detection below.
  return null;
}

/** LG tag, Traxia JEWELRY category, or obvious jewelry copy — never route to Furniture & Home. */
function isLockedLuxuryProduct(product) {
  if (productMustStayInLuxuryVertical(product) && !productIsGenuineFurnitureInventory(product)) return true;
  const tags = getProductTagsArray(product);
  if (productLooksLikeFurnitureTrap(product)) return false;
  if (productLooksLikeFurnitureHomeGlassware(product)) return false;
  const verticalTag = getEcommerceVerticalOverrideFromTags(tags);
  if (verticalTag?.vertical === "furniture") return false;
  if (verticalTag?.vertical === "luxury") return true;
  if (productHasJewelryCategoryTag(product)) return true;
  const title = String(product?.title || "");
  if (/\bbrooch(es)?\b/i.test(title)) return true;
  if (
    isJewelryProduct(title, product?.body_html || "", product) &&
    !productLooksLikeFurnitureTrap(product) &&
    !productLooksLikeHomeDecorTray(product)
  ) {
    return true;
  }
  return false;
}

/** Parse dimensions from Shopify product tags, e.g. "Width: 48", "Height: 18", "Depth: 18", "Weight: 10". */
function parseDimensionsFromTags(product) {
  const tags = getProductTagsArray(product);
  let width = null, height = null, length = null, weight = null;
  const num = "(\\d+(?:\\.\\d+)?)";
  for (const tag of tags) {
    const t = String(tag).trim();
    const wMatch = t.match(new RegExp("^Width:\\s*" + num + "$", "i"));
    if (wMatch) width = parseFloat(wMatch[1]);
    const hMatch = t.match(new RegExp("^Height:\\s*" + num + "$", "i"));
    if (hMatch) height = parseFloat(hMatch[1]);
    const dMatch = t.match(new RegExp("^Depth:\\s*" + num + "$", "i"));
    if (dMatch) length = parseFloat(dMatch[1]);
    const wtMatch = t.match(new RegExp("^Weight:\\s*" + num + "$", "i"));
    if (wtMatch) weight = parseFloat(wtMatch[1]);
  }
  return { width, height, length, weight };
}

function getDimensionsFromProduct(product) {
  const v = product.variants?.[0];
  let weight = v?.weight != null && v.weight > 0 ? Number(v.weight) : null;
  let width = null, height = null, length = null;
  const metafields = Array.isArray(product.metafields) ? product.metafields : [];
  for (const m of metafields) {
    if (m.namespace === "custom" && m.key === "width" && m.value) width = parseFloat(m.value);
    if (m.namespace === "custom" && m.key === "height" && m.value) height = parseFloat(m.value);
    if (m.namespace === "custom" && m.key === "length" && m.value) length = parseFloat(m.value);
  }
  const fromTags = parseDimensionsFromTags(product);
  if (width == null && fromTags.width != null && !Number.isNaN(fromTags.width)) width = fromTags.width;
  if (height == null && fromTags.height != null && !Number.isNaN(fromTags.height)) height = fromTags.height;
  if (length == null && fromTags.length != null && !Number.isNaN(fromTags.length)) length = fromTags.length;
  if (weight == null && fromTags.weight != null && !Number.isNaN(fromTags.weight) && fromTags.weight > 0) weight = fromTags.weight;
  return { weight, width, height, length };
}

function hasAnyDimensions(dims) {
  return (
    (dims.weight != null && dims.weight > 0) ||
    (dims.width != null && !Number.isNaN(dims.width)) ||
    (dims.height != null && !Number.isNaN(dims.height)) ||
    (dims.length != null && !Number.isNaN(dims.length))
  );
}

function isFurnitureDimensionPresent(dims, key) {
  const v = dims?.[key];
  if (key === "weight") return v != null && !Number.isNaN(Number(v)) && Number(v) > 0;
  return v != null && !Number.isNaN(Number(v));
}

function getMissingFurnitureDimensionKeys(dims) {
  return FURNITURE_DIMENSION_ALERT_KEYS.filter((k) => !isFurnitureDimensionPresent(dims, k));
}

const SIMPLECONSIGN_URL = "https://user.traxia.com/#home";

function formatMissingDimensionsHuman(keys) {
  return keys.map((k) => (k === "length" ? "length (depth)" : k)).join(", ");
}

function dimensionsValidateNotePlainText(missingKeys) {
  if (!missingKeys?.length) return "";
  const human = formatMissingDimensionsHuman(missingKeys);
  return `(Please validate ${human} if ever missing.)`;
}

function buildDimensionsValidateNoteHtml(missingKeys) {
  if (!missingKeys?.length) return "";
  return `<br><br><em>${dimensionsValidateNotePlainText(missingKeys)}</em>`;
}

/** Format dimensions for description — one clean Dimensions + Weight block. */
function formatDimensionsForDescription(dims) {
  if (!dims || !hasAnyDimensions(dims)) return "";
  // Map sync dims (length=depth) onto Intake-style keys used by formatShopifyDimsLine.
  // Pass category/units through so rugs keep feet when Traxia/sync dims carry them.
  const line = formatShopifyDimsLine({
    width: dims.width,
    depth: dims.length ?? dims.depth,
    height: dims.height,
    weightLbs: dims.weight,
    websiteCategory: dims.websiteCategory ?? dims.website_category ?? "",
    category: dims.category ?? "",
    dimWidthUnit: dims.dimWidthUnit ?? dims.dim_width_unit ?? dims.widthUnit ?? "",
    dimDepthUnit:
      dims.dimDepthUnit ??
      dims.dim_depth_unit ??
      dims.dimLengthUnit ??
      dims.dim_length_unit ??
      dims.lengthUnit ??
      dims.depthUnit ??
      "",
    dimHeightUnit: dims.dimHeightUnit ?? dims.dim_height_unit ?? dims.heightUnit ?? "",
  });
  return line || "";
}

/**
 * Strip ALL Dimensions:/Weight: footers (HTML <p>, <br>, same-line, duplicates)
 * before re-appending one clean block — listing-update + syncAfter must not stack.
 */
function stripExistingDimensions(descriptionHtml) {
  if (!descriptionHtml || typeof descriptionHtml !== "string") return "";
  let s = descriptionHtml;
  for (let prev = ""; prev !== s; ) {
    prev = s;
    // Intake/Shopify <p> footers from composeShopifyBodyHtml
    s = s.replace(/<p[^>]*>\s*Dimensions:[\s\S]*?<\/p>/gi, "");
    s = s.replace(/<p[^>]*>\s*Weight:\s*[\d.]+?\s*lb\.?\s*<\/p>/gi, "");
    // <br> / plain blocks (legacy sync append + same-line)
    s = s.replace(/(?:<br\s*\/?>\s*)+Dimensions:[\s\S]*?Weight:\s*[\d.]+?\s*lb\.?/gi, "");
    s = s.replace(/(?:<br\s*\/?>\s*)+Dimensions:[^<]*/gi, "");
    s = s.replace(/(?:<br\s*\/?>\s*)*Dimensions:\s*[^<\n]*?Weight:\s*[\d.]+?\s*lb\.?/gi, "");
    s = s.replace(/(?:<br\s*\/?>\s*)*Dimensions:\s*Width:[^<\n]*/gi, "");
    s = s.replace(/(?:<br\s*\/?>\s*)*Weight:\s*[\d.]+?\s*lb\.?/gi, "");
    s = s.replace(/\n*Dimensions:\s*[^\n]*/gi, "");
    s = s.replace(/\n*Weight:\s*[\d.]+\s*lb\.?\s*/gi, "");
  }
  s = s
    .replace(
      /\bmeasur(?:ing|es|ed)?\s+\d+(?:\.\d+)?\s*[HhWwDdLl]\s*[x×]\s*\d+(?:\.\d+)?\s*[HhWwDdLl](?:\s*[x×]\s*\d+(?:\.\d+)?\s*[HhWwDdLl])?(?:\s*(?:inches|in\.?|&quot;|")?)?/gi,
      ""
    )
    .replace(
      /\b\d+(?:\.\d+)?\s*[Hh]\s*[x×]\s*\d+(?:\.\d+)?\s*[Ww]\s*[x×]\s*\d+(?:\.\d+)?\s*[Dd](?:\s*(?:inches|in\.?|&quot;|")?)?/gi,
      ""
    )
    .replace(/(?:<p[^>]*>\s*<\/p>\s*)+/gi, "")
    .replace(/(?:<br\s*\/?>\s*){3,}/gi, "<br><br>")
    .replace(/\s{2,}/g, " ")
    .replace(/\s+([,.;:])/g, "$1")
    .trim();
  return s;
}

/** Remove the sync-appended dimension validation note so we can replace it cleanly. */
function stripWeightValidateNote(descriptionHtml) {
  if (!descriptionHtml || typeof descriptionHtml !== "string") return "";
  return descriptionHtml
    .replace(
      /(?:<br\s*\/?>\s*)*<em>\s*\(\s*Please validate[\s\S]*?if ever missing\.\s*\)\s*<\/em>/gi,
      ""
    )
    .replace(/(?:<br\s*\/?>\s*)*<em>\s*\(\s*Please validate weight if weight is ever missing\.\s*\)\s*<\/em>/gi, "")
    .trim();
}

/**
 * Strip trailing "Tags: …" blocks mistakenly auto-appended to descriptions (never re-add; tags live on Shopify only).
 * Runs for every vertical so furniture/luxury listings clean up even when dimensions are not rebuilt.
 */
function stripLegacyAutomatedTagsParagraph(descriptionHtml) {
  let s = descriptionHtml || "";
  if (typeof s !== "string") return "";
  for (let prev = ""; prev !== s; ) {
    prev = s;
    s = s.replace(/(<br\s*\/?>\s*)+\s*Tags:\s*[\s\S]*$/i, "").trim();
  }
  return s.trim();
}

/** Strip sync-appended footer: weight note, automated Tags: line, dimensions/weight block(s). */
function stripAppendedSyncFooter(descriptionHtml) {
  let s = descriptionHtml || "";
  if (typeof s !== "string") return "";
  s = stripWeightValidateNote(s);
  s = stripLegacyAutomatedTagsParagraph(s);
  s = stripExistingDimensions(s);
  return s.trim();
}

/** Webflow SKU dimension fields must be numbers; omit keys when value is null/NaN. */
function skuDimensionFields(dimensions) {
  const d = dimensions || {};
  const out = {};
  if (d.weight != null && !Number.isNaN(d.weight) && d.weight > 0) out.weight = Number(d.weight);
  if (d.width != null && !Number.isNaN(d.width)) out.width = Number(d.width);
  if (d.height != null && !Number.isNaN(d.height)) out.height = Number(d.height);
  if (d.length != null && !Number.isNaN(d.length)) out.length = Number(d.length);
  return out;
}

/* ======================================================
   SHOPIFY — FETCH ALL PRODUCTS (cursor-based pagination)
   Uses Link header / page_info per Shopify REST docs so all
   pages are fetched (e.g. 406 products), not just the first 250.
   https://shopify.dev/docs/api/usage/pagination-rest
====================================================== */
function parseNextPageUrl(linkHeader) {
  if (!linkHeader || typeof linkHeader !== "string") return null;
  const parts = linkHeader.split(",");
  for (const part of parts) {
    const trimmed = part.trim();
    if (!/rel=(\s*)?["']?next["']?/i.test(trimmed)) continue;
    const match = trimmed.match(/<([^>]+)>/);
    if (match && match[1]) return match[1].trim();
  }
  return null;
}

async function fetchAllShopifyProducts() {
  const store = process.env.SHOPIFY_STORE;
  const token = process.env.SHOPIFY_ACCESS_TOKEN;
  const headers = {
    "X-Shopify-Access-Token": token,
    "Content-Type": "application/json",
  };

  const allProducts = [];
  let url = `https://${store}.myshopify.com/admin/api/2024-01/products.json?limit=250`;

  while (url) {
    const response = await axios.get(url, { headers });
    const products = response.data.products || [];
    if (products.length) allProducts.push(...products);

    const link = response.headers.link || response.headers.Link;
    const nextUrl = parseNextPageUrl(link);
    url = nextUrl || null;
  }

  return allProducts;
}

/* ======================================================
   SHOPIFY — FETCH SINGLE PRODUCT (confirm status before touching Webflow)
   Returns { status: 'active'|'archived'|'draft'|'gone' } or null on request failure (don't assume).
====================================================== */
async function fetchShopifyProductStatus(productId) {
  const store = process.env.SHOPIFY_STORE;
  const token = process.env.SHOPIFY_ACCESS_TOKEN;
  if (!store || !token) return null;
  const url = `https://${store}.myshopify.com/admin/api/2024-01/products/${productId}.json`;
  try {
    const response = await axios.get(url, {
      headers: {
        "X-Shopify-Access-Token": token,
        "Content-Type": "application/json",
      },
    });
    const product = response.data?.product;
    if (!product) return null;
    const status = (product.status || "").toLowerCase();
    if (status === "active") return { status: "active", product };
    if (status === "archived") return { status: "archived", product };
    if (status === "draft") return { status: "draft", product };
    return { status: status || "unknown", product };
  } catch (err) {
    if (err.response?.status === 404) return { status: "gone" };
    webflowLog("info", {
      event: "shopify_fetch_one.failed",
      shopifyProductId: productId,
      status: err.response?.status,
      message: err.message,
    });
    return null; // couldn't confirm — do not touch Webflow
  }
}

/** Full Admin API product shape for syncSingleProduct (same as fetchAllShopifyProducts list items). */
async function fetchShopifyProductById(productId) {
  const store = process.env.SHOPIFY_STORE;
  const token = process.env.SHOPIFY_ACCESS_TOKEN;
  if (!store || !token) return null;
  const id = String(productId).trim();
  if (!id) return null;
  const url = `https://${store}.myshopify.com/admin/api/2024-01/products/${id}.json`;
  try {
    const response = await axios.get(url, {
      headers: {
        "X-Shopify-Access-Token": token,
        "Content-Type": "application/json",
      },
    });
    const product = response.data?.product ?? null;
    if (product) await enrichShopifyProductImagesFromGraphql(product);
    return product;
  } catch (err) {
    webflowLog("info", {
      event: "shopify.fetch_product.failed",
      shopifyProductId: id,
      status: err.response?.status,
      message: err.message,
    });
    return null;
  }
}

/** REST product.images is often empty on Traxia/media uploads; GraphQL media still has the files. */
async function enrichShopifyProductImagesFromGraphql(product) {
  if (!product?.id || shopifyProductHasDisplayImages(product)) return product;
  try {
    const data = await shopifyAdminGraphql(
      `query ProductMediaImages($id: ID!) {
        product(id: $id) {
          status
          media(first: 20) {
            nodes {
              mediaContentType
              ... on MediaImage { image { url } }
            }
          }
        }
      }`,
      { id: `gid://shopify/Product/${product.id}` }
    );
    const urls = (data?.product?.media?.nodes || [])
      .map((n) => n?.image?.url)
      .filter((u) => u && String(u).trim());
    if (!urls.length) {
      webflowLog("info", {
        event: "shopify.images.graphql_empty",
        shopifyProductId: product.id,
        shopifyStatus: product.status || data?.product?.status || null,
      });
      return product;
    }
    product.images = urls.map((src, i) => ({ src, position: i + 1 }));
    webflowLog("info", {
      event: "shopify.images.graphql_backfill",
      shopifyProductId: product.id,
      count: urls.length,
      shopifyStatus: product.status || data?.product?.status || null,
    });
  } catch (err) {
    webflowLog("warn", {
      event: "shopify.images.graphql_failed",
      shopifyProductId: product.id,
      message: err?.message || String(err),
    });
  }
  return product;
}

/** REST metafields for package-assign (width/height/length on custom namespace). */
async function fetchShopifyProductMetafields(productId) {
  const store = process.env.SHOPIFY_STORE;
  const token = process.env.SHOPIFY_ACCESS_TOKEN;
  const id = String(productId ?? "").trim();
  if (!store || !token || !id) return [];
  const url = `https://${store}.myshopify.com/admin/api/2024-01/products/${id}/metafields.json`;
  try {
    const response = await axios.get(url, {
      headers: {
        "X-Shopify-Access-Token": token,
        "Content-Type": "application/json",
      },
    });
    return Array.isArray(response.data?.metafields) ? response.data.metafields : [];
  } catch (err) {
    webflowLog("info", {
      event: "shopify.fetch_product_metafields.failed",
      shopifyProductId: id,
      status: err.response?.status,
      message: err.message,
    });
    return [];
  }
}

async function fetchShopifyProductForPackageAssign(productId) {
  const product = await fetchShopifyProductById(productId);
  if (!product) return null;
  const metafields = await fetchShopifyProductMetafields(productId);
  return { ...product, metafields };
}

/** REST exact-title lookup when bulk editor sends title only (no tags / product id). */
async function fetchShopifyProductByTitle(title) {
  const store = process.env.SHOPIFY_STORE;
  const token = process.env.SHOPIFY_ACCESS_TOKEN;
  const t = String(title || "").trim();
  if (!store || !token || !t) return null;
  const url = `https://${store}.myshopify.com/admin/api/2024-01/products.json?title=${encodeURIComponent(t)}&limit=5`;
  try {
    const response = await axios.get(url, {
      headers: {
        "X-Shopify-Access-Token": token,
        "Content-Type": "application/json",
      },
    });
    const products = Array.isArray(response.data?.products) ? response.data.products : [];
    const exact = products.find((p) => String(p?.title || "").trim() === t);
    const hit = exact || products[0] || null;
    if (!hit?.id) return null;
    return fetchShopifyProductForPackageAssign(hit.id);
  } catch (err) {
    webflowLog("info", {
      event: "shopify.fetch_product_by_title.failed",
      title: t.slice(0, 120),
      status: err.response?.status,
      message: err.message,
    });
    return null;
  }
}

function parsePackageAssignProductId(body) {
  const raw = body?.shopifyProductId ?? body?.productId ?? body?.id ?? null;
  if (raw == null) return null;
  const s = String(raw).trim();
  const gid = s.match(/Product\/(\d+)/i);
  if (gid) return gid[1];
  if (/^\d+$/.test(s)) return s;
  return null;
}

function normalizePackageAssignTags(tagsOrBody) {
  const tags =
    tagsOrBody && typeof tagsOrBody === "object" && !Array.isArray(tagsOrBody) && "tags" in tagsOrBody
      ? tagsOrBody.tags
      : tagsOrBody;
  return getProductTagsArray({ tags }).slice(0, 80);
}

function variantWeightToLb(variant) {
  if (!variant || variant.weight == null) return null;
  let w = Number(variant.weight);
  if (!Number.isFinite(w) || w <= 0) return null;
  const unit = String(variant.weight_unit || "lb").toLowerCase();
  if (unit === "kg") w *= 2.20462;
  else if (unit === "g") w /= 453.592;
  else if (unit === "oz") w /= 16;
  return w;
}

function mergeShopifyProductIntoPackageBody(body, product) {
  if (!product) return body;
  const merged = { ...body };
  if (!String(merged.title || "").trim()) merged.title = product.title || "";
  if (!String(merged.description || "").trim() && product.body_html) merged.description = product.body_html;
  if (!String(merged.productType || "").trim() && product.product_type) merged.productType = product.product_type;
  if (!String(merged.vendor || "").trim() && product.vendor) merged.vendor = product.vendor;

  const bodyTags = normalizePackageAssignTags(merged);
  const bodyHasDimTags = bodyTags.some((t) => /^(Width|Height|Depth|Weight):/i.test(String(t)));
  if (!bodyHasDimTags || bodyTags.length < 3) {
    merged.tags = getProductTagsArray(product);
  }

  const dims = getDimensionsFromProduct(product);
  const inboundFacts = buildPackageShippingFacts(body);
  const mergedFacts = buildPackageShippingFacts(merged);
  if (mergedFacts.sorted && (!inboundFacts.sorted || inboundFacts.source === "title")) {
    merged.dimensions = {
      width: mergedFacts.width,
      height: mergedFacts.height,
      length: mergedFacts.depth,
    };
  } else if (dims.width != null || dims.height != null || dims.length != null) {
    merged.dimensions = {
      width: dims.width ?? null,
      height: dims.height ?? null,
      length: dims.length ?? null,
    };
  }

  if ((merged.weightLb == null || !Number.isFinite(Number(merged.weightLb))) && dims.weight != null && dims.weight > 0) {
    merged.weightLb = dims.weight;
  } else if (merged.weightLb == null) {
    const w = variantWeightToLb(product.variants?.[0]);
    if (w != null) merged.weightLb = w;
  }

  merged._hydratedFromShopify = true;
  merged.shopifyProductId = String(product.id ?? parsePackageAssignProductId(merged) ?? "");
  return merged;
}

/** Bulk editor often sends title-only; pull tags/description/dimensions/weight from Shopify Admin. */
async function enrichPackageAssignBodyFromShopify(body) {
  const out = { ...(body && typeof body === "object" ? body : {}) };
  const productId = parsePackageAssignProductId(out);
  const tagList = normalizePackageAssignTags(out);
  const hasDimTags = tagList.some((t) => /^(Width|Height|Depth|Weight):/i.test(String(t)));
  const hasDesc = String(out.description || out.body_html || "").trim().length > 20;
  const preFacts = buildPackageShippingFacts(out);

  const shouldFetch =
    productId != null ||
    (!preFacts.sorted && String(out.title || "").trim()) ||
    (preFacts.weightLb == null && (productId || String(out.title || "").trim())) ||
    ((!hasDimTags && !hasDesc) && String(out.title || "").trim());

  if (!shouldFetch) return out;

  let product = productId ? await fetchShopifyProductForPackageAssign(productId) : null;
  if (!product && String(out.title || "").trim()) {
    product = await fetchShopifyProductByTitle(out.title);
  }
  if (!product) return out;

  const merged = mergeShopifyProductIntoPackageBody(out, product);
  webflowLog("info", {
    event: "package_assign.shopify_hydrated",
    shopifyProductId: product.id,
    productTitle: (product.title || "").slice(0, 120),
    hadDimTags: hasDimTags,
    hadDescription: hasDesc,
    source: productId ? "product_id" : "title_lookup",
  });
  return merged;
}

function buildPackageAssignParsedShipping(shippingFacts, hydratedFromShopify) {
  return {
    dimensionSource: shippingFacts?.source ?? null,
    sortedInchesLwh: shippingFacts?.sorted ?? null,
    widthIn: shippingFacts?.width ?? null,
    heightIn: shippingFacts?.height ?? null,
    depthIn: shippingFacts?.depth ?? null,
    weightLb: shippingFacts?.weightLb ?? null,
    hydratedFromShopify: hydratedFromShopify === true,
  };
}

/* ======================================================
   WEBFLOW — STRONG MATCHER (ID / URL / SLUG)
   Uses config (collectionId + token) for target collection.
====================================================== */
/** Run-scoped index: Luxury CMS items. Populated at sync start for O(1) lookup. */
let luxuryItemIndex = null;

async function findExistingWebflowItem(shopifyProductId, shopifyUrl, slug, config, options = {}) {
  if (!config?.collectionId || !config?.token) return null;
  const shopifyUrlNorm = shopifyUrl ? String(shopifyUrl).trim() : null;
  const slugNorm = slug ? String(slug).trim() : null;
  const itemIndex = cmsItemIndexForConfig(config);
  const wantId = String(shopifyProductId || "").trim();
  const scanByShopifyId = options?.scanByShopifyId === true;
  const sameShopifyProduct = (item) => {
    const stored = readCmsShopifyProductId(item);
    if (!stored || !wantId) return true;
    return stored === wantId;
  };

  webflowLog("info", { event: "match_scan.start", shopifyProductId, shopifyUrl: shopifyUrlNorm, slug: slugNorm });

  // 1) Shopify Product ID (index, then live CMS scan). Spelling and slug never win over this.
  if (wantId) {
    const indexed = indexedItemsForShopifyId(itemIndex, wantId);
    const choice = chooseCmsItemForShopifyProduct(indexed, wantId);
    if (choice.item) {
      webflowLog("info", {
        event: "match_scan.found",
        shopifyProductId,
        webflowItemId: choice.item.id,
        source: "index_shopify_id",
        duplicateCount: choice.extras.length,
      });
      return choice.item;
    }
    if (!itemIndex?.complete || scanByShopifyId) {
      const fromLiveId = await scanCmsCollectionForShopifyProductId(config, wantId);
      if (fromLiveId) return fromLiveId;
    } else {
      webflowLog("info", {
        event: "match_scan.index_miss_confirmed",
        shopifyProductId,
        message: "Run index fully loaded; Shopify ID not in this CMS collection",
      });
    }
  }

  // 2) Slug (index + live slug scan) — only when it is this product or has no Shopify id yet
  if (slugNorm) {
    const fromSlug = await findExistingWebflowItemBySlug(config, slugNorm);
    if (fromSlug && sameShopifyProduct(fromSlug)) return fromSlug;
  }

  // 3) Shopify URL (index, then live CMS scan)
  if (shopifyUrlNorm) {
    const fromIndexUrl = itemIndex?.byUrl?.get(shopifyUrlNorm);
    if (fromIndexUrl && sameShopifyProduct(fromIndexUrl)) {
      webflowLog("info", {
        event: "match_scan.found",
        shopifyProductId,
        webflowItemId: fromIndexUrl.id,
        source: "index_shopify_url",
      });
      return fromIndexUrl;
    }
    const fromLiveUrl = await findExistingWebflowItemByShopifyUrl(config, shopifyUrlNorm);
    if (fromLiveUrl && sameShopifyProduct(fromLiveUrl)) return fromLiveUrl;
  }

  webflowLog("info", { event: "match_scan.not_found", shopifyProductId });
  return null;
}

/** Paginate CMS collection and return the one survivor for this Shopify product id. */
async function scanCmsCollectionForShopifyProductId(config, shopifyProductId) {
  const want = String(shopifyProductId || "").trim();
  if (!config?.collectionId || !config?.token || !want) return null;
  const matches = [];
  let offset = 0;
  const limit = 100;
  while (true) {
    const url = `https://api.webflow.com/v2/collections/${config.collectionId}/items?limit=${limit}&offset=${offset}`;
    let response;
    try {
      response = await axios.get(url, {
        headers: { Authorization: `Bearer ${config.token}`, accept: "application/json" },
      });
    } catch (err) {
      webflowLog("error", {
        event: "match_scan.shopify_id_error",
        shopifyProductId,
        offset,
        status: err.response?.status ?? null,
        message: err.message,
        responseData: err.response?.data,
      });
      break;
    }
    const items = response.data?.items || [];
    webflowLog("info", { event: "match_scan.shopify_id_page", shopifyProductId, offset, itemCount: items.length });
    for (const item of items) {
      if (readCmsShopifyProductId(item) === want) matches.push(item);
    }
    if (items.length < limit) break;
    offset += limit;
  }
  if (!matches.length) return null;
  for (const item of matches) registerCmsItemInRunIndex(config, item);
  const choice = chooseCmsItemForShopifyProduct(matches, want);
  webflowLog("info", {
    event: "match_scan.found",
    shopifyProductId,
    webflowItemId: choice.item?.id || null,
    source: "live_shopify_id",
    duplicateCount: choice.extras.length,
  });
  return choice.item || null;
}

/** Shopify URL CMS lookup (index + live pagination). Step 3 of ordered match. */
async function findExistingWebflowItemByShopifyUrl(config, shopifyUrl) {
  if (!config?.collectionId || !config?.token) return null;
  const shopifyUrlNorm = shopifyUrl ? String(shopifyUrl).trim() : null;
  if (!shopifyUrlNorm) return null;

  const itemIndex = cmsItemIndexForConfig(config);
  if (itemIndex?.byUrl?.get(shopifyUrlNorm)) {
    const hit = itemIndex.byUrl.get(shopifyUrlNorm);
    webflowLog("info", {
      event: "match_scan.found_by_url",
      shopifyUrl: shopifyUrlNorm,
      webflowItemId: hit.id,
      source: "index",
    });
    return hit;
  }
  if (itemIndex?.complete) {
    webflowLog("info", {
      event: "match_scan.url_index_miss",
      shopifyUrl: shopifyUrlNorm,
      message: "Warm index fully loaded; skipping live URL scan",
    });
    return null;
  }

  let offset = 0;
  const limit = 100;
  while (true) {
    const url = `https://api.webflow.com/v2/collections/${config.collectionId}/items?limit=${limit}&offset=${offset}`;
    let response;
    try {
      response = await axios.get(url, {
        headers: { Authorization: `Bearer ${config.token}`, accept: "application/json" },
      });
    } catch (err) {
      webflowLog("error", {
        event: "match_scan.url_only_error",
        shopifyUrl: shopifyUrlNorm,
        offset,
        status: err.response?.status ?? null,
        message: err.message,
        responseData: err.response?.data,
      });
      return null;
    }
    const items = response.data?.items || [];
    for (const item of items) {
      const wfUrl = item.fieldData?.["shopify-url"];
      if (wfUrl && String(wfUrl).trim() === shopifyUrlNorm) {
        registerCmsItemInRunIndex(config, item);
        webflowLog("info", {
          event: "match_scan.found_by_url",
          shopifyUrl: shopifyUrlNorm,
          webflowItemId: item.id,
          source: "live_scan",
        });
        return item;
      }
    }
    if (items.length < limit) break;
    offset += limit;
  }
  return null;
}

/** Slug-only CMS lookup (index + live pagination). Used when shopify-product-id is missing on the Webflow row. */
async function findExistingWebflowItemBySlug(config, slug, { forceLiveScan = false } = {}) {
  if (!config?.collectionId || !config?.token) return null;
  const slugNorm = slug ? String(slug).trim() : null;
  if (!slugNorm) return null;

  const itemIndex = cmsItemIndexForConfig(config);
  if (itemIndex?.bySlug?.get(slugNorm)) {
    const hit = itemIndex.bySlug.get(slugNorm);
    webflowLog("info", {
      event: "match_scan.found_by_slug",
      slug: slugNorm,
      webflowItemId: hit.id,
      source: "index",
    });
    return hit;
  }
  // Stale "complete" indexes miss freshly created Handbags rows — always live-scan on
  // duplicate-slug recovery (forceLiveScan), otherwise we 400 forever.
  if (itemIndex?.complete && !forceLiveScan) {
    webflowLog("info", {
      event: "match_scan.slug_index_miss",
      slug: slugNorm,
      message: "Warm index fully loaded; skipping live slug scan",
    });
    return null;
  }

  const headers = { Authorization: `Bearer ${config.token}`, accept: "application/json" };
  // Draft list first; on forced recovery also scan /items/live (published-only rows).
  const bases = forceLiveScan
    ? [
        `https://api.webflow.com/v2/collections/${config.collectionId}/items`,
        `https://api.webflow.com/v2/collections/${config.collectionId}/items/live`,
      ]
    : [`https://api.webflow.com/v2/collections/${config.collectionId}/items`];

  for (const base of bases) {
    let offset = 0;
    const limit = 100;
    const source = base.endsWith("/live") ? "live_items_scan" : "draft_items_scan";
    while (true) {
      const url = `${base}?limit=${limit}&offset=${offset}`;
      let response;
      try {
        response = await axios.get(url, { headers });
      } catch (err) {
        const status = err.response?.status;
        webflowLog("error", {
          event: "match_scan.slug_only_error",
          slug: slugNorm,
          offset,
          source,
          status: status ?? null,
          message: err.message,
          responseData: err.response?.data,
        });
        if (status === 400 && offset > 0) break;
        break;
      }
      const items = response.data?.items || [];
      for (const item of items) {
        const fd = item.fieldData || {};
        const wfSlug =
          (fd.slug ? String(fd.slug).trim() : null) ||
          (fd["shopify-slug-2"] ? String(fd["shopify-slug-2"]).trim() : null);
        if (wfSlug && wfSlug === slugNorm) {
          registerCmsItemInRunIndex(config, item);
          webflowLog("info", {
            event: "match_scan.found_by_slug",
            slug: slugNorm,
            webflowItemId: item.id,
            source,
          });
          return item;
        }
      }
      if (items.length < limit) break;
      offset += limit;
    }
  }
  return null;
}

/** Name match for duplicate-slug recovery when slug index/live scan misses a published row. */
async function findExistingWebflowItemByName(config, productTitle, { forceLiveScan = false } = {}) {
  if (!config?.collectionId || !config?.token) return null;
  const want = normalizeProductTitleForLooseMatch(productTitle || "");
  if (!want) return null;

  const headers = { Authorization: `Bearer ${config.token}`, accept: "application/json" };
  const bases = forceLiveScan
    ? [
        `https://api.webflow.com/v2/collections/${config.collectionId}/items`,
        `https://api.webflow.com/v2/collections/${config.collectionId}/items/live`,
      ]
    : [`https://api.webflow.com/v2/collections/${config.collectionId}/items`];

  for (const base of bases) {
    let offset = 0;
    const limit = 100;
    const source = base.endsWith("/live") ? "live_name_scan" : "draft_name_scan";
    while (true) {
      let response;
      try {
        response = await axios.get(`${base}?limit=${limit}&offset=${offset}`, { headers });
      } catch (err) {
        webflowLog("error", {
          event: "match_scan.name_only_error",
          source,
          offset,
          status: err.response?.status ?? null,
          message: err.message,
        });
        break;
      }
      const items = response.data?.items || [];
      for (const item of items) {
        const name = item?.fieldData?.name || item?.fieldData?.title || "";
        if (normalizeProductTitleForLooseMatch(name) === want) {
          registerCmsItemInRunIndex(config, item);
          webflowLog("info", {
            event: "match_scan.found_by_name",
            webflowItemId: item.id,
            source,
            name: String(name).slice(0, 120),
          });
          return item;
        }
      }
      if (items.length < limit) break;
      offset += limit;
    }
  }
  return null;
}

function registerLuxuryItemInRunIndex(item) {
  registerCmsItemInRunIndex(getWebflowConfig("luxury"), item);
}

/* ======================================================
   FURNITURE SKU — find by product reference (required for PATCH)
====================================================== */
/** Run-scoped index: Furniture SKUs by product ID. Populated at sync start for O(1) lookup. */
let furnitureSkuIndex = null;

async function findExistingSkuByProductId(skuCollectionId, webflowProductId, token) {
  if (!skuCollectionId || !token || !webflowProductId) return null;

  // Use pre-loaded index when available
  if (furnitureSkuIndex) {
    return furnitureSkuIndex.get(String(webflowProductId)) ?? null;
  }

  let offset = 0;
  const limit = 100;
  while (true) {
    const url = `https://api.webflow.com/v2/collections/${skuCollectionId}/items?limit=${limit}&offset=${offset}`;
    let response;
    try {
      response = await axios.get(url, {
        headers: { Authorization: `Bearer ${token}`, accept: "application/json" },
      });
    } catch (err) {
      console.error("⚠️ SKU list error:", err.response?.data || err.message);
      return null;
    }
    const items = response.data.items || [];
    for (const item of items) {
      const productRef = item.fieldData?.product;
      if (productRef && String(productRef) === String(webflowProductId)) return item;
    }
    if (items.length < limit) break;
    offset += limit;
  }
  return null;
}

/* ======================================================
   FURNITURE SKU — sync default SKU (price, images, weight, dimensions)
   Products collection = metadata only. SKU = commerce + images.
   Every SKU PATCH/CREATE MUST include "product": "<WEBFLOW_PRODUCT_ID>".
====================================================== */
async function syncFurnitureSku(product, webflowProductId, config) {
  if (!config?.skuCollectionId || !config?.token || !webflowProductId) return;
  const price = product.variants?.[0]?.price;
  const priceDollars = price != null && price !== "" ? parseFloat(price) : null;
  const priceCents =
    priceDollars != null && !Number.isNaN(priceDollars) ? Math.round(priceDollars * 100) : null;
  const dimensions = getDimensionsFromProduct(product);
  const allImages = (product.images || []).map((img) => img.src);
  const mainImageUrl = allImages[0] || null;
  const moreImagesUrls = allImages.slice(1);

  const skuFieldData = {
    product: webflowProductId,
    price: priceCents != null ? { value: priceCents, unit: "USD" } : null,
    ...skuDimensionFields(dimensions),
    "main-image": mainImageUrl ? { url: mainImageUrl } : null,
    "more-images":
      moreImagesUrls.length > 0
        ? moreImagesUrls.slice(0, 10).map((url) => (url ? { url } : null)).filter(Boolean)
        : null,
  };

  const existingSku = await findExistingSkuByProductId(
    config.skuCollectionId,
    webflowProductId,
    config.token
  );

  const headers = {
    Authorization: `Bearer ${config.token}`,
    "Content-Type": "application/json",
  };

  if (existingSku) {
    webflowLog("info", { event: "furniture_sku.patch", shopifyProductId: product.id, webflowProductId, skuId: existingSku.id });
    const fd = existingSku.fieldData || {};
    await axios.patch(
      `https://api.webflow.com/v2/collections/${config.skuCollectionId}/items/${existingSku.id}`,
      {
        fieldData: {
          ...skuFieldData,
          slug: fd.slug ?? existingSku.slug,
        },
      },
      { headers }
    );
  } else {
    const name = product.title ? `${product.title} - Default` : "Default SKU";
    const slug = product.handle ? `${product.handle}-default-sku` : `sku-${webflowProductId}`;
    webflowLog("info", { event: "furniture_sku.create", shopifyProductId: product.id, webflowProductId });
    await axios.post(
      `https://api.webflow.com/v2/collections/${config.skuCollectionId}/items`,
      { fieldData: { ...skuFieldData, name, slug } },
      { headers }
    );
  }
}

/** Furniture ecommerce DateTime slug for “sold at” (retention + UI). Override with FURNITURE_SOLD_SINCE_FIELD_SLUG. */
function getFurnitureSoldSinceFieldSlug() {
  const t = (process.env.FURNITURE_SOLD_SINCE_FIELD_SLUG || "date-sold").trim();
  return t || "date-sold";
}

/** Luxury CMS DateTime slug for “Date sold”. Matches Webflow field “Date Sold” → `date-sold`. Override with LUXURY_SOLD_SINCE_FIELD_SLUG. */
function getLuxurySoldSinceFieldSlug() {
  const t = (process.env.LUXURY_SOLD_SINCE_FIELD_SLUG || "date-sold").trim();
  return t || "date-sold";
}

/** Business timezone for sold-date stamping (default Arizona). */
function getSalesTimezone() {
  const t = (process.env.SALES_TIMEZONE || "America/Phoenix").trim();
  return t || "America/Phoenix";
}

/** Date-only YYYY-MM-DD string in business timezone for Date Sold fields. */
function getBusinessDateSoldString(now = new Date()) {
  const parts = new Intl.DateTimeFormat("en-US", {
    timeZone: getSalesTimezone(),
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).formatToParts(now);
  const byType = Object.fromEntries(parts.map((p) => [p.type, p.value]));
  return `${byType.year}-${byType.month}-${byType.day}`;
}

/** Webflow ecommerce SKU slug for compare-at (API: `compare-at-price`). Override if your site renamed the field. */
function getFurnitureSkuCompareAtSlug() {
  const t = (process.env.FURNITURE_SKU_COMPARE_AT_SLUG || "compare-at-price").trim();
  return t || "compare-at-price";
}

/** Drops of this amount or less only update price; compare-at requires a drop greater than $0.99. */
const COMPARE_AT_MIN_DROP_CENTS = 99;

/**
 * Google salePrice / Webflow compare-at clear threshold: stay on sale while current is
 * more than $5 below the frozen original. Within $5, same, or higher → clear sale and
 * treat current as the only price (original updates).
 */
const GOOGLE_SALE_MIN_DROP_CENTS = Math.max(
  1,
  parseInt(process.env.GOOGLE_MERCHANT_SALE_MIN_DROP_CENTS || "500", 10) || 500
);

/** True when sale should end: at/above original, or within $5 of original. */
function isFurnitureSaleRestored(listCents, currentCents, minDropCents = GOOGLE_SALE_MIN_DROP_CENTS) {
  if (listCents == null || currentCents == null) return true;
  const list = Math.round(Number(listCents));
  const current = Math.round(Number(currentCents));
  if (!Number.isFinite(list) || !Number.isFinite(current) || list <= 0) return true;
  if (current >= list) return true;
  return list - current <= minDropCents;
}

/**
 * Markdown-only compare-at: set when price drops by more than $0.99.
 * Keep the original “was” price across further markdowns and partial raise-backs.
 * Clear only when price is within $5 of the original, the same, or higher.
 */
function applyFurnitureSkuCompareAtField(
  fieldData,
  compareSlug,
  priceCents,
  previousPriceCents,
  existingCompareAtCents,
  logMeta = {}
) {
  if (priceCents == null || previousPriceCents == null || previousPriceCents <= 0) return;

  const dropCents = previousPriceCents - priceCents;
  const hasExistingCompareAt =
    existingCompareAtCents != null && existingCompareAtCents > 0;

  if (hasExistingCompareAt) {
    if (isFurnitureSaleRestored(existingCompareAtCents, priceCents)) {
      fieldData[compareSlug] = null;
      webflowLog("info", {
        event: "syncFurnitureEcommerceSku.markup_clear_compare_at",
        existingCompareAtCents,
        previousPriceCents,
        newPriceCents: priceCents,
        dropCents,
        remainingDropCents: existingCompareAtCents - priceCents,
        restoredToOrAboveOriginal: priceCents >= existingCompareAtCents,
        ...logMeta,
      });
      return;
    }
    // Still on sale (further drop or partial raise) — keep frozen original compare-at.
    webflowLog("info", {
      event:
        dropCents < 0
          ? "syncFurnitureEcommerceSku.price_raise_preserve_compare_at"
          : "syncFurnitureEcommerceSku.price_drop_preserve_compare_at",
      existingCompareAtCents,
      previousPriceCents,
      newPriceCents: priceCents,
      dropCents,
      remainingDropCents: existingCompareAtCents - priceCents,
      ...logMeta,
    });
    return;
  }

  if (dropCents > COMPARE_AT_MIN_DROP_CENTS) {
    fieldData[compareSlug] = { value: previousPriceCents, unit: "USD" };
    webflowLog("info", {
      event: "syncFurnitureEcommerceSku.price_drop_compare_at",
      previousPriceCents,
      newPriceCents: priceCents,
      dropCents,
      ...logMeta,
    });
    return;
  }

  if (dropCents === 0) return;

  fieldData[compareSlug] = null;
  if (dropCents < 0) {
    webflowLog("info", {
      event: "syncFurnitureEcommerceSku.markup_clear_compare_at",
      previousPriceCents,
      newPriceCents: priceCents,
      ...logMeta,
    });
  }
}

/** Cents from Webflow SKU `price` / `compare-at-price` object `{ value, unit }`. */
function webflowSkuMoneyFieldToCents(field) {
  if (field == null || typeof field !== "object") return null;
  const n = Number(field.value);
  if (!Number.isFinite(n)) return null;
  return Math.round(n);
}

/** Suffix for furniture ecommerce + luxury CMS product name when marked sold (appended once). */
const NO_LONGER_AVAILABLE_SUFFIX = " (No Longer Available)";

function appendNoLongerAvailableToTitle(currentTitle) {
  if (currentTitle == null) return null;
  const s = String(currentTitle);
  if (!s.trim()) return null;
  if (s.includes("(No Longer Available)")) return s;
  return s + NO_LONGER_AVAILABLE_SUFFIX;
}

function titleMissingNoLongerAvailableSuffix(existing) {
  const currentName = existing?.fieldData?.name;
  if (currentName == null) return false;
  const s = String(currentName);
  if (!s.trim()) return false;
  return !s.includes("(No Longer Available)");
}

/* ======================================================
   MARK AS SOLD — per vertical
   Luxury + Furniture: CMS PATCH on Products collection. Furniture ecommerce only when FURNITURE_USE_ECOMMERCE_API=1.
====================================================== */
async function markAsSold(existing, vertical, config) {
  if (!existing || !config?.token) return;
  if (vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
    if (existing.isArchived === true) {
      webflowLog("info", {
        event: "markAsSold.skip_archived_furniture",
        webflowId: existing.id,
        source: "existing_flag",
      });
      return;
    }
    if (!Object.prototype.hasOwnProperty.call(existing, "isArchived")) {
      const live = await getWebflowEcommerceProductById(config.siteId, existing.id, config.token);
      if (live?.isArchived === true) {
        webflowLog("info", {
          event: "markAsSold.skip_archived_furniture",
          webflowId: existing.id,
          source: "prefetch",
        });
        return;
      }
    }
  }
  const alreadySoldInWebflow = webflowListingLooksSold(existing, vertical);
  const base = { ...(existing.fieldData || {}) };
  const fieldData =
    vertical === "furniture"
      ? { ...base, sold: true }
      : { ...base, category: "Recently Sold", "show-on-webflow": false };

  const luxurySoldSinceSlug = getLuxurySoldSinceFieldSlug();
  const furnitureSoldSinceSlug = getFurnitureSoldSinceFieldSlug();
  const soldDate = getBusinessDateSoldString();
  // Luxury: fill Date sold when missing or unparsable (same idea as furniture), plus category + show-on-webflow above.
  if (vertical === "luxury" && luxurySoldSinceSlug) {
    if (parseSoldTimestampMsFromWebflowField(fieldData, luxurySoldSinceSlug) == null) {
      fieldData[luxurySoldSinceSlug] = soldDate;
    }
  }
  // Furniture: every sold listing must have a parseable `date-sold` for retention; keep existing if coerce succeeds.
  if (vertical === "furniture" && furnitureSoldSinceSlug) {
    if (parseSoldTimestampMsFromWebflowField(fieldData, furnitureSoldSinceSlug) == null) {
      fieldData[furnitureSoldSinceSlug] = soldDate;
    }
  }
  // Furniture + luxury: append "(No Longer Available)" to product name once (same PATCH as sold + date-sold).
  if (vertical === "furniture" || vertical === "luxury") {
    const withSuffix = appendNoLongerAvailableToTitle(fieldData.name);
    if (withSuffix != null) fieldData.name = withSuffix;
  }

  if (vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
    // Ecommerce PATCH requires { product: { fieldData }, sku: { fieldData } }; reuse shared updater
    await updateWebflowEcommerceProduct(config.siteId, existing.id, fieldData, config.token, existing);
    await syncGoogleMerchantFurnitureOutOfStockFromWebflow(existing, "mark_sold");
    return;
  }
  await axios.patch(
    `https://api.webflow.com/v2/collections/${config.collectionId}/items/${existing.id}`,
    { fieldData },
    {
      headers: {
        Authorization: `Bearer ${config.token}`,
        "Content-Type": "application/json",
      },
    }
  );
  if (vertical === "furniture") {
    await syncGoogleMerchantFurnitureOutOfStockFromWebflow(existing, "mark_sold");
  }
}

/**
 * Same path as sync-all "disappeared" handling: confirm Shopify is not active, mark Webflow sold, remove cache.
 * @param {string} goneId - Shopify product id
 * @param {Record<string, any>} cache - mutable cache from loadCache()
 * @param {{ trigger?: string }} [options]
 * @returns {Promise<"marked_sold"|"no_webflow"|"skip_unconfirmed"|"skip_still_active"|"skip_unknown_status">}
 */
async function processDisappearedShopifyProduct(goneId, cache, options = {}) {
  const trigger = options.trigger || "sync-all.disappeared";
  const confirmed = await fetchShopifyProductStatus(goneId);
  if (confirmed === null || confirmed === undefined) {
    webflowLog("info", {
      event: "sync-all.disappeared_skip_unconfirmed",
      shopifyProductId: goneId,
      reason: "fetch_failed_or_unknown",
      trigger,
    });
    return "skip_unconfirmed";
  }
  if (confirmed.status === "active") {
    webflowLog("info", {
      event: "sync-all.disappeared_skip_still_active",
      shopifyProductId: goneId,
      reason: "product_still_active_in_shopify",
      trigger,
    });
    return "skip_still_active";
  }
  if (confirmed.status !== "gone" && confirmed.status !== "archived" && confirmed.status !== "draft") {
    webflowLog("info", {
      event: "sync-all.disappeared_skip_unconfirmed",
      shopifyProductId: goneId,
      reason: "shopify_status_unknown",
      status: confirmed.status,
      trigger,
    });
    return "skip_unknown_status";
  }
  const entry = getCacheEntry(cache, goneId);
  // No cache (or unknown vertical): do not assume luxury — otherwise delete/disappeared only scans the
  // luxury CMS and misses Furniture ecommerce (match_scan on CMS → not_found → no Webflow sold).
  let vertical = entry?.vertical ?? null;
  let config = vertical ? getWebflowConfig(vertical) : null;
  let existing = null;

  if (entry?.webflowId && config) {
    if (vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
      existing = await getWebflowEcommerceProductById(config.siteId, entry.webflowId, config.token);
    } else if (config.collectionId) {
      existing = await getWebflowItemById(entry.webflowId, config);
    }
  }
  if (!existing && vertical === "furniture" && config?.token) {
    existing = await findExistingFurnitureItem(goneId, null, null, config);
  }
  if (!existing && vertical === "luxury" && config?.collectionId) {
    existing = await findExistingWebflowItem(goneId, null, null, config);
  }
  if (!existing) {
    const furn = getWebflowConfig("furniture");
    if (furn?.token && vertical !== "furniture") {
      const e = await findExistingFurnitureItem(goneId, null, null, furn);
      if (e) {
        existing = e;
        vertical = "furniture";
        config = furn;
      }
    }
  }
  if (!existing) {
    const lux = getWebflowConfig("luxury");
    if (lux?.collectionId && lux?.token && vertical !== "luxury") {
      const e = await findExistingWebflowItem(goneId, null, null, lux);
      if (e) {
        existing = e;
        vertical = "luxury";
        config = lux;
      }
    }
  }

  if (existing) {
    webflowLog("info", {
      event: "sync-all.disappeared_mark_sold_confirmed",
      shopifyProductId: goneId,
      webflowId: existing.id,
      vertical,
      shopifyStatus: confirmed.status,
      trigger,
    });
    await markAsSold(existing, vertical, config);
  } else {
    webflowLog("info", {
      event: "sync-all.disappeared_no_webflow",
      shopifyProductId: goneId,
      trigger,
    });
  }

  delete cache[goneId];
  webflowLog("info", {
    event: "cache.mutated",
    shopifyProductId: goneId,
    op: "deleted",
    reason: "disappeared_confirmed",
    trigger,
  });
  return existing ? "marked_sold" : "no_webflow";
}

function webflowListingLooksSold(existing, vertical) {
  const fd = existing?.fieldData || {};
  if (vertical === "furniture") {
    const s = fd.sold;
    return s === true || s === 1 || s === "1" || (typeof s === "string" && s.toLowerCase() === "true");
  }
  if (fd["show-on-webflow"] === false) return true;
  const cat = fd.category;
  if (typeof cat === "string" && cat.replace(/\s+$/, "") === "Recently Sold") return true;
  return false;
}

function shopifyQtySaysSold(qty) {
  if (qty == null) return false;
  const n = Number(qty);
  if (Number.isNaN(n)) return false;
  return n <= 0;
}

function patchFieldDataMarksFurnitureSold(patchFieldData) {
  if (!patchFieldData || typeof patchFieldData !== "object") return false;
  const ps = patchFieldData.sold;
  if (ps === true || ps === 1 || ps === "1" || (typeof ps === "string" && ps.toLowerCase() === "true")) {
    return true;
  }
  return String(patchFieldData.name || "").includes(NO_LONGER_AVAILABLE_SUFFIX);
}

/**
 * Why furniture is treated as sold for this sync. Null = not sold.
 * In-stock Shopify qty must not be blocked by draft/unlisted status, a leftover
 * Webflow sold flag, or a leftover "(No Longer Available)" title.
 */
function furnitureSoldOrMarkingSoldReason({
  webflowProduct,
  webflowBeforeMark,
  shopifyProduct,
  qty,
  previousQty,
  patchFieldData,
} = {}) {
  const effectiveQty =
    qty ?? (shopifyProduct ? getPrimaryVariantInventoryQuantity(shopifyProduct) : null);
  const snapshot = webflowBeforeMark || webflowProduct;
  const inStockOnShopify = effectiveQty != null && !shopifyQtySaysSold(effectiveQty);

  if (patchFieldDataMarksFurnitureSold(patchFieldData)) {
    return patchFieldData.sold === true ||
      patchFieldData.sold === 1 ||
      patchFieldData.sold === "1" ||
      (typeof patchFieldData.sold === "string" && patchFieldData.sold.toLowerCase() === "true")
      ? "patch_sold"
      : "patch_suffix";
  }

  // Live inventory wins: photos/price must still sync for a restock or new push.
  if (inStockOnShopify) return null;

  if (webflowProduct?.isArchived === true) return "webflow_archived";

  const listingName = webflowProduct?.fieldData?.name ?? webflowProduct?.name ?? "";
  if (String(listingName).includes(NO_LONGER_AVAILABLE_SUFFIX)) return "webflow_title_suffix";

  if (webflowProduct && webflowListingLooksSold(webflowProduct, "furniture")) return "webflow_sold_flag";

  if (snapshot && shopifyQtySaysSold(effectiveQty)) {
    if (needsNoLongerAvailableRepair(snapshot, "furniture", effectiveQty)) return "qty_sold_needs_suffix";
    if (needsWebflowSoldRepair(snapshot, "furniture", effectiveQty)) return "qty_sold_needs_sold_flag";
  }

  if (shouldMarkSoldTransition(previousQty, effectiveQty)) return "qty_sold_transition";
  if (shopifyQtySaysSold(effectiveQty)) return "shopify_qty_sold";

  if (shopifyProduct) {
    const st = String(shopifyProduct.status || "").toLowerCase();
    if (st && st !== "active") return `shopify_status_${st}`;
  }

  return null;
}

/**
 * Furniture sold or about to be marked sold this sync (qty 0, suffix not on Webflow yet, markAsSold patch).
 * Image import / failure emails must not run in this state — suffix is written in the same run.
 */
function isFurnitureSoldOrMarkingSold(args = {}) {
  return furnitureSoldOrMarkingSoldReason(args) != null;
}

/** Sold furniture: do not import or retry Shopify CDN SKU images (no alert emails). */
function furnitureSkuImageSyncShouldSkip(webflowProduct, shopifyProduct, context = {}) {
  return isFurnitureSoldOrMarkingSold({
    webflowProduct,
    shopifyProduct,
    qty: context.qty,
    previousQty: context.previousQty,
    webflowBeforeMark: context.webflowBeforeMark,
    patchFieldData: context.patchFieldData,
  });
}

/** Sold / archived luxury CMS: do not push image repairs from Shopify. */
function luxuryCmsImageSyncShouldSkip(cmsItem, shopifyProduct) {
  if (!cmsItem) return false;
  if (cmsItem.isArchived === true) return true;
  if (webflowListingLooksSold(cmsItem, "luxury")) return true;
  if (shopifyProduct) {
    const qty = getPrimaryVariantInventoryQuantity(shopifyProduct);
    if (shopifyQtySaysSold(qty)) return true;
  }
  return false;
}

/** Shopify says qty 0 but Webflow is not in sold state — must PATCH, never skip_unchanged. */
function needsWebflowSoldRepair(existing, vertical, qty) {
  return shopifyQtySaysSold(qty) && !webflowListingLooksSold(existing, vertical);
}

/** Sold furniture or luxury listing must also carry "(No Longer Available)" once in the title. */
function needsNoLongerAvailableRepair(existing, vertical, qty) {
  if (vertical !== "furniture" && vertical !== "luxury") return false;
  return shopifyQtySaysSold(qty) && titleMissingNoLongerAvailableSuffix(existing);
}

/**
 * Mark sold when Shopify first variant is out of stock (0 or negative), including 1 → 0.
 * previousQty null = first time we stored qty / legacy cache → still mark if Shopify is sold out.
 */
function shouldMarkSoldTransition(previousQty, qty) {
  if (!shopifyQtySaysSold(qty)) return false;
  const pq =
    previousQty == null || previousQty === "" ? null : Number(previousQty);
  if (pq == null || Number.isNaN(pq)) return true;
  return pq > 0;
}

/** Persist when listing is sold (qty <= 0) for furniture removal sweep; omit when back in stock. */
function soldMarkedAtPayload(cacheEntry, lastQty) {
  if (shopifyQtySaysSold(lastQty)) {
    return { soldMarkedAt: cacheEntry?.soldMarkedAt || new Date().toISOString() };
  }
  return {};
}

const RESOLVED_ECOMMERCE_TAXONOMY = Symbol("resolvedEcommerceTaxonomy");

/** Cache fields written on every sync row update. Taxonomy advances only after category resolution succeeds. */
function cacheSyncMeta(product, cacheEntry, lastQty) {
  const resolved = product?.[RESOLVED_ECOMMERCE_TAXONOMY] ?? null;
  return {
    ...soldMarkedAtPayload(cacheEntry, lastQty),
    ...googleMerchantPriceCacheFields(cacheEntry, product?.id),
    ecommerceVerticalTagStamp: ecommerceVerticalTagStamp(getProductTagsArray(product)),
    ...(resolved
      ? {
          ecommerceClassificationFingerprint: resolved.fingerprint,
          resolvedCategory: resolved.category,
          resolvedVertical: resolved.vertical,
        }
      : {
          ...(Object.prototype.hasOwnProperty.call(cacheEntry || {}, "ecommerceClassificationFingerprint")
            ? { ecommerceClassificationFingerprint: cacheEntry.ecommerceClassificationFingerprint }
            : {}),
          ...(cacheEntry?.resolvedCategory ? { resolvedCategory: cacheEntry.resolvedCategory } : {}),
          ...(cacheEntry?.resolvedVertical ? { resolvedVertical: cacheEntry.resolvedVertical } : {}),
        }),
  };
}

function getSoldRetentionDaysFromEnv() {
  const raw =
    process.env.FURNITURE_SOLD_RETENTION_DAYS?.trim() ||
    process.env.SOLD_RETENTION_DAYS?.trim() ||
    "3";
  const n = parseInt(raw, 10);
  return Math.max(1, Number.isFinite(n) ? n : 3);
}

function getSoldRetentionMs() {
  return getSoldRetentionDaysFromEnv() * 86400000;
}

/** Webflow DateTime fields may be ISO strings or nested objects (`date`, `value`, etc.). */
function coerceWebflowDateTimeToMs(value, depth = 0) {
  if (value == null || depth > 5) return null;
  if (typeof value === "number") {
    if (!Number.isFinite(value)) return null;
    if (value > 1e15) return Math.round(value);
    if (value > 1e12) return Math.round(value);
    if (value > 1e9) return Math.round(value * 1000);
    return null;
  }
  if (typeof value === "string") {
    const trim = value.trim();
    if (!trim) return null;
    const t = Date.parse(trim);
    return Number.isNaN(t) ? null : t;
  }
  if (typeof value === "object") {
    const nested =
      value.date ??
      value.value ??
      value.datetime ??
      value.iso ??
      value.timestamp ??
      value.start;
    if (nested !== undefined && nested !== value) {
      const inner = coerceWebflowDateTimeToMs(nested, depth + 1);
      if (inner != null) return inner;
    }
  }
  const fallback = Date.parse(String(value));
  return Number.isNaN(fallback) ? null : fallback;
}

function parseSoldTimestampMsFromWebflowField(fieldData, slug) {
  if (!slug || !fieldData || fieldData[slug] == null) return null;
  return coerceWebflowDateTimeToMs(fieldData[slug]);
}

/** Anchor instant for “how long has this been sold”. Furniture: only Webflow `date-sold` (default slug) — no cache fallback so retention matches the field you set in Webflow. */
function getSoldInstantMs(webflowEntity, cacheEntry, vertical) {
  const fd = webflowEntity?.fieldData || {};
  const luxSlug = getLuxurySoldSinceFieldSlug();
  const furnSlug = getFurnitureSoldSinceFieldSlug();
  if (vertical === "luxury" && luxSlug) {
    const ms = parseSoldTimestampMsFromWebflowField(fd, luxSlug);
    if (ms != null) return ms;
  }
  if (vertical === "furniture" && furnSlug) {
    const ms = parseSoldTimestampMsFromWebflowField(fd, furnSlug);
    if (ms != null) return ms;
    return null;
  }
  if (cacheEntry?.soldMarkedAt) {
    const ms = Date.parse(cacheEntry.soldMarkedAt);
    if (!Number.isNaN(ms)) return ms;
  }
  return null;
}

/** Default April 2, 2026 end-of-day UTC; override with SOLD_BACKFILL_BEFORE_DATE=YYYY-MM-DD. */
function getSoldBackfillCutoffEndMs() {
  const raw = (process.env.SOLD_BACKFILL_BEFORE_DATE || "2026-04-02").trim();
  if (!raw) return Date.UTC(2026, 3, 2, 23, 59, 59, 999);
  if (/^\d{4}-\d{2}-\d{2}$/.test(raw)) {
    const t = Date.parse(`${raw}T23:59:59.999Z`);
    return Number.isNaN(t) ? Date.UTC(2026, 3, 2, 23, 59, 59, 999) : t;
  }
  const t = Date.parse(raw);
  return Number.isNaN(t) ? Date.UTC(2026, 3, 2, 23, 59, 59, 999) : t;
}

function webflowEntityAnchorMs(entity) {
  if (!entity || typeof entity !== "object") return null;
  const candidates = [
    entity.lastUpdated,
    entity.updatedOn,
    entity.lastPublished,
    entity.createdOn,
    entity.created,
  ];
  for (const c of candidates) {
    if (c == null) continue;
    const t = Date.parse(String(c));
    if (!Number.isNaN(t)) return t;
  }
  return null;
}

/**
 * For backfill: getSoldInstantMs first (furniture: date-sold only; luxury: optional slug; other: cache soldMarkedAt),
 * else Webflow item timestamps (lastUpdated, etc.). Ongoing retention uses getSoldInstantMs only for furniture.
 */
function getSoldRetentionAnchorMs(entity, cacheEntry, vertical) {
  const explicit = getSoldInstantMs(entity, cacheEntry, vertical);
  if (explicit != null) return explicit;
  return webflowEntityAnchorMs(entity);
}

/** Luxury CMS: archive (same v2 item PATCH as updates; removes from site when published). */
async function archiveWebflowCollectionItem(collectionId, itemId, token) {
  if (!collectionId || !itemId || !token) return;
  const url = `https://api.webflow.com/v2/collections/${collectionId}/items/${itemId}`;
  webflowLog("info", { event: "archive.cms_item", collectionId, itemId });
  await axios.patch(
    url,
    { isArchived: true },
    {
      headers: {
        Authorization: `Bearer ${token}`,
        "Content-Type": "application/json",
        accept: "application/json",
      },
    }
  );
}

/**
 * (1) One-time backfill: **delete** sold **furniture** (ecommerce) where anchor ≤ SOLD_BACKFILL_BEFORE_DATE (default 2026-04-02).
 *     Runs once until SOLD_BACKFILL_DONE_FILE exists (delete file to re-run). Archive only if DELETE fails (same as duplicate cleanup).
 *     Luxury is not touched here — sold luxury stays in Recently Sold (CMS category + hidden).
 * (2) Ongoing: furniture sold ≥ SOLD_RETENTION_DAYS from date-sold — **delete** ecommerce product; archive only as fallback.
 *     Never skip a row because the *list* says isArchived — only GET /products/{id} decides.
 */
async function archiveLongSoldWebflowListings(cache) {
  if (process.env.SOLD_RETENTION_DISABLE === "1" || process.env.SOLD_RETENTION_DISABLE === "true") {
    return { archived: 0, soldBackfillArchived: 0 };
  }
  ensureDataDir();
  const retentionMs = getSoldRetentionMs();
  const now = Date.now();
  let archived = 0;
  let soldBackfillArchived = 0;
  /** Furniture Webflow product ids archived this run (in-memory index is stale until next sync). */
  const skipRetentionFurnitureIds = new Set();
  const furnitureConfig = getWebflowConfig("furniture");

  const touchSoldClock = (shopifyId) => {
    const idStr = String(shopifyId).trim();
    if (!idStr) return;
    const cur = cache[idStr];
    if (cur && typeof cur === "object") {
      if (!cur.soldMarkedAt) cur.soldMarkedAt = new Date().toISOString();
      return;
    }
    if (typeof cur === "string") {
      cache[idStr] = {
        hash: cur,
        webflowId: null,
        lastQty: 0,
        vertical: "luxury",
        soldMarkedAt: new Date().toISOString(),
      };
      return;
    }
    webflowLog("info", {
      event: "sold_retention.no_cache_skip_clock",
      shopifyProductId: idStr,
      message: "No cache row yet; furniture retention needs date-sold on Webflow (and next index load)",
    });
  };

  const runOneTimeBackfill =
    process.env.SOLD_BACKFILL_DISABLE !== "1" &&
    process.env.SOLD_BACKFILL_DISABLE !== "true" &&
    !fs.existsSync(SOLD_BACKFILL_DONE_FILE);

  if (runOneTimeBackfill) {
    const cutoffEndMs = getSoldBackfillCutoffEndMs();
    webflowLog("info", {
      event: "sold_retention.backfill_start",
      cutoffEndMs,
      cutoffLabel: new Date(cutoffEndMs).toISOString(),
      doneFile: SOLD_BACKFILL_DONE_FILE,
      message: "One-time removal: sold furniture only (delete, archive fallback; luxury unchanged)",
    });

    if (furnitureProductIndex?.byShopifyId && furnitureConfig?.siteId && furnitureConfig?.token) {
      const seenBf = new Set();
      for (const [shopifyId, product] of furnitureProductIndex.byShopifyId) {
        const pid = product?.id;
        if (!pid || seenBf.has(pid)) continue;
        seenBf.add(pid);
        if (!webflowListingLooksSold(product, "furniture")) continue;
        let entityBf = product;
        try {
          const full = await getWebflowEcommerceProductById(furnitureConfig.siteId, pid, furnitureConfig.token);
          if (full) entityBf = full;
        } catch (err) {
          webflowLog("warn", {
            event: "sold_retention.backfill_full_product_fetch_failed",
            shopifyProductId: shopifyId,
            webflowId: pid,
            message: err.message,
          });
        }
        // Do not trust list `isArchived` — stale true skipped re-archive after wrongful unarchive.
        if (entityBf.isArchived) continue;
        if (!webflowListingLooksSold(entityBf, "furniture")) continue;
        const cacheEntry = getCacheEntry(cache, shopifyId);
        const anchorMs = getSoldRetentionAnchorMs(entityBf, cacheEntry, "furniture");
        if (anchorMs == null) {
          webflowLog("info", {
            event: "sold_retention.backfill_skip_no_anchor",
            vertical: "furniture",
            shopifyProductId: shopifyId,
            webflowId: pid,
          });
          continue;
        }
        if (anchorMs > cutoffEndMs) continue;
        try {
          await deleteWebflowEcommerceProduct(furnitureConfig.siteId, pid, furnitureConfig.token);
          delete cache[shopifyId];
          skipRetentionFurnitureIds.add(String(pid));
          soldBackfillArchived++;
          archived++;
          webflowLog("info", {
            event: "sold_retention.backfill_removed",
            vertical: "furniture",
            shopifyProductId: shopifyId,
            webflowId: pid,
            anchorMs,
            message: "delete first, archive if delete unsupported",
          });
        } catch (err) {
          webflowLog("error", {
            event: "sold_retention.backfill_remove_failed",
            vertical: "furniture",
            shopifyProductId: shopifyId,
            webflowId: pid,
            message: err.message,
          });
        }
      }
    }

    try {
      fs.writeFileSync(
        SOLD_BACKFILL_DONE_FILE,
        JSON.stringify(
          {
            completedAt: new Date().toISOString(),
            cutoffEndMs,
            archivedInBackfill: soldBackfillArchived,
          },
          null,
          2
        ),
        "utf8"
      );
      webflowLog("info", {
        event: "sold_retention.backfill_marker_written",
        path: SOLD_BACKFILL_DONE_FILE,
        soldBackfillArchived,
      });
    } catch (err) {
      webflowLog("error", { event: "sold_retention.backfill_marker_failed", message: err.message });
    }
  }

  if (furnitureProductIndex?.byShopifyId && furnitureConfig?.siteId && furnitureConfig?.token) {
    const seenProd = new Set();
    for (const [shopifyId, product] of furnitureProductIndex.byShopifyId) {
      const pid = product?.id;
      if (!pid || seenProd.has(pid)) continue;
      seenProd.add(pid);
      if (skipRetentionFurnitureIds.has(String(pid))) continue;
      if (!webflowListingLooksSold(product, "furniture")) continue;

      let entityForRetention = product;
      try {
        const full = await getWebflowEcommerceProductById(furnitureConfig.siteId, pid, furnitureConfig.token);
        if (full) entityForRetention = full;
      } catch (err) {
        webflowLog("warn", {
          event: "sold_retention.full_product_fetch_failed",
          shopifyProductId: shopifyId,
          webflowId: pid,
          message: err.message,
        });
      }
      if (entityForRetention.isArchived) continue;
      if (!webflowListingLooksSold(entityForRetention, "furniture")) continue;

      const cacheEntry = getCacheEntry(cache, shopifyId);
      const soldAtMs = getSoldInstantMs(entityForRetention, cacheEntry, "furniture");
      if (soldAtMs == null) {
        touchSoldClock(shopifyId);
        continue;
      }
      if (now - soldAtMs < retentionMs) continue;

      try {
        await deleteWebflowEcommerceProduct(furnitureConfig.siteId, pid, furnitureConfig.token);
        delete cache[shopifyId];
        archived++;
        webflowLog("info", {
          event: "sold_retention.removed",
          vertical: "furniture",
          shopifyProductId: shopifyId,
          webflowId: pid,
          message: "delete first, archive if delete unsupported",
        });
      } catch (err) {
        webflowLog("error", {
          event: "sold_retention.remove_failed",
          vertical: "furniture",
          shopifyProductId: shopifyId,
          webflowId: pid,
          message: err.message,
        });
      }
    }
  }

  return { archived, soldBackfillArchived };
}

function firstVariantInventoryQty(product) {
  return getPrimaryVariantInventoryQuantity(product);
}

/**
 * Every Webflow listing with a Shopify product id: if Shopify says 0 inventory (first variant), mark sold.
 * If that id is not in this run's product.json crawl, GET the product once — gone/archived/draft → mark sold;
 * still active with stock → skip (id was missing from crawl for another reason).
 */
async function sweepWebflowOrphansAgainstShopifyCatalog(products, cache) {
  const productById = new Map((products || []).map((p) => [String(p.id), p]));
  /** @type {{ shopifyId: string, vertical: string, existing: object }[]} */
  const jobs = [];

  const pushJob = (shopifyId, vertical, existing) => {
    const id = shopifyId != null ? String(shopifyId).trim() : "";
    if (!id || !existing?.id) return;
    if (existing.isArchived) return;
    if (webflowListingLooksSold(existing, vertical)) return;
    jobs.push({ shopifyId: id, vertical, existing });
  };

  if (furnitureProductIndex?.byShopifyId) {
    for (const [sid, entry] of furnitureProductIndex.byShopifyId) {
      pushJob(sid, "furniture", entry);
    }
  }
  if (luxuryItemIndex?.byShopifyId) {
    for (const [sid, item] of luxuryItemIndex.byShopifyId) {
      pushJob(sid, "luxury", item);
    }
  }

  if (jobs.length === 0) {
    webflowLog("info", { event: "sync-all.webflow_sold_sweep", candidates: 0, markedSold: 0 });
    return 0;
  }

  webflowLog("info", {
    event: "sync-all.webflow_sold_sweep",
    candidates: jobs.length,
    message: "Webflow ↔ Shopify: mark sold when qty 0 or product gone/archived/draft",
  });

  const sweepConc = Math.min(10, Math.max(3, jobs.length));
  let markedSold = 0;

  for (let i = 0; i < jobs.length; i += sweepConc) {
    const chunk = jobs.slice(i, i + sweepConc);
    const results = await Promise.all(
      chunk.map(async ({ shopifyId, vertical, existing }) => {
        const config = getWebflowConfig(vertical);
        const p = productById.get(shopifyId);

        if (p) {
          const qty = firstVariantInventoryQty(p);
          if (qty !== null && qty <= 0) {
            try {
              webflowLog("info", {
                event: "sync-all.webflow_sold_sweep_qty_zero",
                shopifyProductId: shopifyId,
                webflowId: existing.id,
                vertical,
                qty,
              });
              await markAsSold(existing, vertical, config);
              const prevEntry = getCacheEntry(cache, shopifyId) || {};
              cache[shopifyId] = {
                hash: shopifyHash(p),
                contentHash: contentHashForLLM(p),
                webflowId: existing.id,
                lastQty: qty,
                vertical,
                ...cacheSyncMeta(p, prevEntry, qty),
              };
              webflowLog("info", {
                event: "cache.mutated",
                shopifyProductId: shopifyId,
                op: "sold",
                webflowId: existing.id,
                vertical,
                reason: "webflow_sold_sweep_qty_zero",
              });
              return 1;
            } catch (err) {
              webflowLog("error", {
                event: "sync-all.webflow_sold_sweep_qty_zero_failed",
                shopifyProductId: shopifyId,
                webflowId: existing.id,
                vertical,
                message: err.message,
              });
              return 0;
            }
          }
          return 0;
        }

        const confirmed = await fetchShopifyProductStatus(shopifyId);
        if (confirmed == null) {
          webflowLog("info", {
            event: "sync-all.webflow_orphan_skip_unconfirmed",
            shopifyProductId: shopifyId,
            vertical,
            webflowId: existing.id,
            reason: "fetch_failed_or_unknown",
          });
          return 0;
        }
        if (confirmed.status === "active") {
          const pq = firstVariantInventoryQty(confirmed.product);
          if (pq !== null && pq <= 0) {
            try {
              webflowLog("info", {
                event: "sync-all.webflow_sold_sweep_qty_zero",
                shopifyProductId: shopifyId,
                webflowId: existing.id,
                vertical,
                qty: pq,
                source: "shopify_fetch_one",
              });
              await markAsSold(existing, vertical, config);
              const prevEntry = getCacheEntry(cache, shopifyId) || {};
              cache[shopifyId] = {
                hash: shopifyHash(confirmed.product),
                contentHash: contentHashForLLM(confirmed.product),
                webflowId: existing.id,
                lastQty: pq,
                vertical,
                ...cacheSyncMeta(confirmed.product, prevEntry, pq),
              };
              webflowLog("info", {
                event: "cache.mutated",
                shopifyProductId: shopifyId,
                op: "sold",
                webflowId: existing.id,
                vertical,
                reason: "webflow_sold_sweep_qty_zero_not_in_bulk_list",
              });
              return 1;
            } catch (err) {
              webflowLog("error", {
                event: "sync-all.webflow_sold_sweep_qty_zero_failed",
                shopifyProductId: shopifyId,
                webflowId: existing.id,
                vertical,
                message: err.message,
              });
              return 0;
            }
          }
          webflowLog("info", {
            event: "sync-all.webflow_orphan_skip_still_active",
            shopifyProductId: shopifyId,
            vertical,
            webflowId: existing.id,
            reason: "product_still_active_in_shopify",
          });
          return 0;
        }
        if (confirmed.status !== "gone" && confirmed.status !== "archived" && confirmed.status !== "draft") {
          webflowLog("info", {
            event: "sync-all.webflow_orphan_skip_unconfirmed",
            shopifyProductId: shopifyId,
            vertical,
            webflowId: existing.id,
            status: confirmed.status,
          });
          return 0;
        }
        try {
          webflowLog("info", {
            event: "sync-all.webflow_orphan_mark_sold",
            shopifyProductId: shopifyId,
            webflowId: existing.id,
            vertical,
            shopifyStatus: confirmed.status,
          });
          await markAsSold(existing, vertical, config);
          delete cache[shopifyId];
          webflowLog("info", {
            event: "cache.mutated",
            shopifyProductId: shopifyId,
            op: "deleted",
            reason: "webflow_orphan_shopify_inactive",
          });
          return 1;
        } catch (err) {
          webflowLog("error", {
            event: "sync-all.webflow_orphan_mark_sold_failed",
            shopifyProductId: shopifyId,
            webflowId: existing.id,
            vertical,
            message: err.message,
          });
          return 0;
        }
      })
    );
    markedSold += results.reduce((a, b) => a + b, 0);
  }

  webflowLog("info", { event: "sync-all.webflow_sold_sweep_done", candidates: jobs.length, markedSold });
  return markedSold;
}

/* ======================================================
   ⭐ CORE SYNC LOGIC — DUAL PIPELINE, NO DUPLICATES ⭐
   Per–Shopify-id queue: concurrent webhook + sync-all cannot both CREATE the same Webflow product.
====================================================== */
const shopifyProductSyncChains = new Map();

function runSerializedByShopifyProductId(shopifyProductId, fn) {
  const id = String(shopifyProductId ?? "").trim();
  if (!id) return fn();
  const prev = shopifyProductSyncChains.get(id) ?? Promise.resolve();
  const next = prev.catch(() => {}).then(() => fn());
  const tail = next.catch((err) => {
    webflowLog("error", {
      event: "serialized_product_sync.failed",
      shopifyProductId: id,
      message: err?.message ?? String(err),
    });
  });
  shopifyProductSyncChains.set(id, tail);
  next.finally(() => {
    if (shopifyProductSyncChains.get(id) === tail) shopifyProductSyncChains.delete(id);
  });
  return next;
}

async function syncSingleProductCore(product, cache, options = {}) {
  rememberShopifyProductVariants(product, { source: "shopify_sync" });
  const shopifyProductId = String(product.id);

  // Image-before-downstream gate: GraphQL backfill first, then Intake → Shopify
  // when the product still has no display images. Block Webflow/Google only when
  // this looks like an Intake item waiting on photos / upload.
  // skipIntakeImageGate (sync right after our own listing / gallery write) skips
  // only the photo compare; metafields and the missing-images upload still run.
  await enrichShopifyProductImagesFromGraphql(product);
  const imageGate = await ensureShopifyProductHasIntakeImages(product, {
    log: (level, payload) => webflowLog(level, payload),
    skipGalleryCheck: options.skipIntakeImageGate === true,
  });
  if (Array.isArray(imageGate?.product?.images) && imageGate.product.images.length) {
    product.images = imageGate.product.images;
  }
  if (imageGate?.blocked) {
    webflowLog("info", {
      event: "sync_product.skip_waiting_intake_images",
      shopifyProductId,
      productTitle: product.title || "",
      intakeItemId: imageGate.intakeItemId || null,
      status: imageGate.status,
      reason: imageGate.reason,
      message: "Deferring Webflow/Google until Intake images are on Shopify",
    });
    return {
      operation: "skip_waiting_intake_images",
      id: getCacheEntry(cache, shopifyProductId)?.webflowId ?? null,
      intakeItemId: imageGate.intakeItemId || null,
    };
  }

  const cacheEntry = getCacheEntry(cache, shopifyProductId);
  const ecommerceClassification = getEcommerceClassification(product);
  const ecommerceFingerprintChanged =
    cacheEntry?.ecommerceClassificationFingerprint !== ecommerceClassification.fingerprint;
  const taggedTaxonomyNeedsInitialization =
    ecommerceClassification.tagged &&
    !ecommerceClassification.conflicts.length &&
    ecommerceFingerprintChanged;
  const duplicateEmailSentFor = options.duplicateEmailSentFor ?? null;
  const shopifyWriteEmailSentFor = options.shopifyWriteEmailSentFor ?? null;

  const currentHash = shopifyHash(product);
  const currentContentHash = contentHashForLLM(product);
  const previousContentHash = cacheEntry?.contentHash ?? null;
  const previousHashForEarlyExit = cacheEntry?.hash ?? null;
  const shopifyDataUnchangedForCache =
    previousHashForEarlyExit != null &&
    JSON.stringify(currentHash) === JSON.stringify(previousHashForEarlyExit);
  const previousQty = cacheEntry?.lastQty ?? null;
  const qty = getPrimaryVariantInventoryQuantity(product);
  // Skip LLM only when classification inputs match cache (title, body, product_type, tags + taxonomy stamps), Shopify snapshot hash matches, and evidence agrees with cached vertical.
  const nameOrDescriptionUnchanged =
    (previousContentHash && JSON.stringify(currentContentHash) === JSON.stringify(previousContentHash)) ||
    (cacheEntry?.webflowId && previousContentHash == null);
  const forceReclassify = options.forceReclassify === true;
  const forceImages = options.forceImages === true;
  const createOnly = options.createOnly === true;
  const syncTrigger =
    options.syncTrigger ||
    (options.fromWebhook === true ? "webhook" : "sync-all");
  const allowVerticalSwitch = shouldAllowVerticalSwitch(product, cacheEntry, {
    ...options,
    syncTrigger,
    forceReclassify,
  });
  const cachedVerticalForSkip = cacheEntry?.vertical ?? "luxury";
  const manualLockForSkip = getManualEcommerceVerticalLock(product);
  const evidenceVsCache = manualLockForSkip
    ? { vertical: manualLockForSkip.vertical, reason: `ecommerce_lock_${manualLockForSkip.tag}` }
    : resolveVerticalFromEvidence(product, cachedVerticalForSkip);
  const verticalNeedsCorrection =
    allowVerticalSwitch && evidenceVsCache.vertical !== cachedVerticalForSkip;

  if (ecommerceClassification.conflicts.length) {
    webflowLog("error", {
      event: "ecommerce_taxonomy.conflict",
      shopifyProductId,
      productTitle: product.title || "",
      fingerprint: ecommerceClassification.fingerprint,
      conflicts: ecommerceClassification.conflicts,
      message: "Conflicting ecommerce tags; preserving existing taxonomy",
    });
  }

  // Do NOT lock vertical from cache when webflowId is missing and qty is 0 — wrong vertical (e.g. luxury) blocked
  // Webflow index lookup + sold heuristic, causing skip_create_sold while the live listing stays on Furniture unpublished/sold.

  let recoveredFromWebflow = null;

  // Never no-touch skip when Shopify says sold out — stale cache (lastQty/hash already 0) used to skip Webflow sold repair.
  const shopifySoldBlocksNoTouch =
    shopifyQtySaysSold(qty) || shouldMarkSoldTransition(previousQty, qty);

  if (
    WEBFLOW_STRICT_NOOP_UPDATES &&
    !recoveredFromWebflow &&
    nameOrDescriptionUnchanged &&
    shopifyDataUnchangedForCache &&
    cacheEntry?.webflowId &&
    !verticalNeedsCorrection &&
    !taggedTaxonomyNeedsInitialization &&
    !forceReclassify &&
    !shopifySoldBlocksNoTouch
  ) {
    const vertical = cachedVerticalForSkip;
    cache[shopifyProductId] = {
      hash: currentHash,
      contentHash: currentContentHash,
      webflowId: cacheEntry.webflowId,
      lastQty: qty,
      vertical,
      ...cacheSyncMeta(product, cacheEntry, qty),
    };
    webflowLog("info", {
      event: "sync_product.skip_unchanged_no_touch",
      shopifyProductId,
      productTitle: product.title,
      webflowId: cacheEntry.webflowId,
      vertical,
      message: "Shopify snapshot unchanged; skipping all Webflow read/write touch",
    });
    return { operation: "skip", id: cacheEntry.webflowId };
  }

  if (
    !recoveredFromWebflow &&
    nameOrDescriptionUnchanged &&
    shopifyDataUnchangedForCache &&
    cacheEntry?.webflowId &&
    !verticalNeedsCorrection &&
    !forceReclassify
  ) {
    const vertical = cacheEntry.vertical ?? "luxury";
    const config = getWebflowConfig(vertical);
    let existing = null;
    if (vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
      existing = await getWebflowEcommerceProductById(config.siteId, cacheEntry.webflowId, config.token);
    } else if (config?.collectionId && config?.token) {
      existing = await getWebflowItemById(cacheEntry.webflowId, config);
    }
    if (existing) {
      if (vertical === "furniture" && furnitureUsesEcommerceApi(config) && existing.isArchived === true) {
        const { existing: reactivated, reactivated: didUnarchive } = await reactivateArchivedFurnitureIfNeeded({
          config,
          existing,
          shopifyProductId,
          productTitle: product.title,
          qty,
        });
        if (!didUnarchive) {
          cache[shopifyProductId] = {
            hash: currentHash,
            contentHash: currentContentHash,
            webflowId: existing.id,
            lastQty: qty,
            vertical,
            ...cacheSyncMeta(product, cacheEntry, qty),
          };
          webflowLog("info", {
            event: "sync_product.skip_unchanged_archived",
            shopifyProductId,
            productTitle: product.title,
            webflowId: existing.id,
            message: "Furniture listing is archived; no Webflow PATCH",
          });
          return { operation: "skip", id: existing.id };
        }
        existing = reactivated;
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: existing.id,
          lastQty: qty,
          vertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        return { operation: "update", id: existing.id };
      }
      const repairSold = needsWebflowSoldRepair(existing, vertical, qty);
      const repairNoLongerAvailable = needsNoLongerAvailableRepair(existing, vertical, qty);
      const mustMarkSold = shouldMarkSoldTransition(previousQty, qty) || repairSold || repairNoLongerAvailable;
      if (mustMarkSold) {
        const fromQtyDrop =
          !repairSold &&
          !repairNoLongerAvailable &&
          previousQty != null &&
          Number(previousQty) > 0 &&
          shopifyQtySaysSold(qty);
        webflowLog("info", {
          event: repairSold || repairNoLongerAvailable ? "sync_product.repair_sold" : "sync_product.newly_sold",
          shopifyProductId,
          productTitle: product.title,
          webflowId: existing.id,
          vertical,
          previousQty,
          currentQty: qty,
          ...(fromQtyDrop ? { reason: "inventory_1_to_0_or_in_stock_to_sold" } : {}),
        });
        await markAsSold(existing, vertical, config);
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: existing.id,
          lastQty: qty,
          vertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "sold", webflowId: existing.id, vertical });
        return { operation: "sold", id: existing.id };
      }
      // Already sold in Webflow + Shopify qty 0, but we never PATCH date-sold (e.g. manual SOLD toggle or pre–date-sold deploy) → retention sees no clock; fix without full LLM/write.
      if (
        vertical === "furniture" &&
        webflowListingLooksSold(existing, "furniture") &&
        shopifyQtySaysSold(qty)
      ) {
        const furnSlug = getFurnitureSoldSinceFieldSlug();
        if (parseSoldTimestampMsFromWebflowField(existing.fieldData || {}, furnSlug) == null) {
          webflowLog("info", {
            event: "sync_product.skip_unchanged.patch_missing_date_sold",
            shopifyProductId,
            productTitle: product.title,
            webflowId: existing.id,
            message: "Sold in Webflow but date-sold empty; patching for retention",
          });
          await markAsSold(existing, vertical, config);
          cache[shopifyProductId] = {
            hash: currentHash,
            contentHash: currentContentHash,
            webflowId: existing.id,
            lastQty: qty,
            vertical,
            ...cacheSyncMeta(product, cacheEntry, qty),
          };
          return { operation: "update", id: existing.id };
        }
      }
      if (vertical === "furniture" && furnitureUsesEcommerceApi(config) && furnitureEcommerceNeedsImageRepairFromShopify(product, existing)) {
        webflowLog("info", {
          event: "sync_product.skip_unchanged.repair_missing_images",
          shopifyProductId,
          productTitle: product.title,
          webflowId: existing.id,
          message: "Shopify has images but Webflow SKU has none; forcing SKU sync",
        });
        try {
          await syncFurnitureEcommerceSku(product, existing.id, config);
        } catch (err) {
          webflowLog("error", {
            event: "sync_product.skip_unchanged.repair_missing_images_failed",
            shopifyProductId,
            webflowId: existing.id,
            message: err?.message ?? String(err),
          });
          throw err;
        }
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: existing.id,
          lastQty: qty,
          vertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: existing.id, vertical });
        return { operation: "update", id: existing.id };
      }
      if (
        vertical === "furniture" &&
        furnitureUsesCmsProducts(config) &&
        (await furnitureCmsNeedsSkuImageRepairFromShopify(product, existing, config))
      ) {
        webflowLog("info", {
          event: "sync_product.skip_unchanged.repair_missing_images",
          shopifyProductId,
          productTitle: product.title,
          webflowId: existing.id,
          message: "Shopify has images but Furniture CMS SKU has none; forcing SKU sync",
        });
        try {
          await syncFurnitureSku(product, existing.id, config);
        } catch (err) {
          webflowLog("error", {
            event: "sync_product.skip_unchanged.repair_missing_images_failed",
            shopifyProductId,
            webflowId: existing.id,
            message: err?.message ?? String(err),
          });
          throw err;
        }
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: existing.id,
          lastQty: qty,
          vertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: existing.id, vertical });
        return { operation: "update", id: existing.id };
      }
      if (
        vertical === "luxury" &&
        config?.collectionId &&
        luxuryCmsNeedsImageRepairFromShopify(product, existing, { forceImages })
      ) {
        webflowLog("info", {
          event: "sync_product.skip_unchanged.repair_missing_images",
          shopifyProductId,
          productTitle: product.title,
          webflowId: existing.id,
          shopifyImageCount: (product.images || []).filter((i) => i?.src && String(i.src).trim()).length,
          webflowImageCount: luxuryCmsImageSlotCount(existing),
          forceImages,
          message: "Luxury CMS image slots missing/extra vs Shopify; patching images (clears leftovers)",
        });
        try {
          await patchLuxuryCmsImagesFromShopify(product, existing, config, {
            bustCache: forceImages,
          });
        } catch (err) {
          webflowLog("error", {
            event: "sync_product.skip_unchanged.repair_missing_images_failed",
            shopifyProductId,
            webflowId: existing.id,
            message: err?.message ?? String(err),
          });
          throw err;
        }
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: existing.id,
          lastQty: qty,
          vertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: existing.id, vertical });
        return { operation: "update", id: existing.id };
      }
      if (await repairFurnitureEcommerceSkuPriceIfNeeded(product, existing, config, "sync_product.skip_unchanged.repair_sku_price")) {
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: existing.id,
          lastQty: qty,
          vertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_sku_price", webflowId: existing.id, vertical });
        return { operation: "update", id: existing.id };
      }
      cache[shopifyProductId] = {
        hash: currentHash,
        contentHash: currentContentHash,
        webflowId: existing.id,
        lastQty: qty,
        vertical,
        ...cacheSyncMeta(product, cacheEntry, qty),
      };
      webflowLog("info", { event: "sync_product.skip_unchanged", shopifyProductId, productTitle: product.title, webflowId: existing.id, message: "Name/description/shopify snapshot unchanged; skipped LLM and write" });
      return { operation: "skip", id: existing.id };
    }
  }

  // When cache is missing (e.g. didn't persist after deploy), don't call LLM — check Webflow first. If item exists there, use it and repopulate cache.
  if (!recoveredFromWebflow) {
    const noCacheEntry = !cacheEntry?.webflowId;
    const inFurniture = noCacheEntry && !forceReclassify ? furnitureProductIndex?.byShopifyId?.get(shopifyProductId) : null;
    const inLuxury = noCacheEntry && !forceReclassify ? luxuryItemIndex?.byShopifyId?.get(shopifyProductId) : null;
    recoveredFromWebflow = inFurniture ? { vertical: "furniture", fromWebflowIndex: true } : inLuxury ? { vertical: "luxury", fromWebflowIndex: true } : null;
  }
  if (recoveredFromWebflow?.fromWebflowIndex) {
    webflowLog("info", { event: "sync_product.skip_llm_cache_missing_found_in_webflow", shopifyProductId, vertical: recoveredFromWebflow.vertical, message: "Cache missing but item exists in Webflow; skipping LLM" });
  }

  // Sold items (qty 0): never call the LLM — use product type + title hints for vertical (index lookup above may already have set it).
  if (!recoveredFromWebflow && qty !== null && qty <= 0 && !forceReclassify) {
    const verticalTag = getEcommerceVerticalOverrideFromTags(getProductTagsArray(product));
    if (verticalTag) {
      recoveredFromWebflow = {
        vertical: verticalTag.vertical,
        soldNoLlm: true,
        ecommerceVerticalTag: verticalTag.tag,
      };
      webflowLog("info", {
        event: "sync_product.skip_llm_sold.vertical_tag",
        shopifyProductId,
        vertical: verticalTag.vertical,
        tag: verticalTag.tag,
        message: "Sold item; FH/LG tag forces vertical without LLM",
      });
    } else {
    const pt = (product.product_type ?? "").toLowerCase();
    const title = (product.title ?? "").toLowerCase();
    const furnitureTitleHints = [
      "dresser",
      "chair",
      "table",
      "cabinet",
      "bed",
      "console",
      "sectional",
      "sofa",
      "loveseat",
      "ottoman",
      "credenza",
      "buffet",
      "nightstand",
      "desk",
      "hutch",
      "recliner",
      "bookcase",
      "bench",
      "chaise",
      "sideboard",
      "armoire",
      "wardrobe",
      "etagere",
      "headboard",
      "footboard",
      "vanity",
      "stool",
      "lamp",
      "lampshade",
      "chandelier",
      "sconce",
      "torchiere",
      "lighting",
    ];
    const titleLooksFurniture = furnitureTitleHints.some((w) => title.includes(w));
    const soldVertical =
      productLooksLikeWristwatchLuxury(product)
        ? "luxury"
        : pt.includes("furniture") || pt.includes("home") || titleLooksFurniture
          ? "furniture"
          : "luxury";
    recoveredFromWebflow = { vertical: soldVertical, soldNoLlm: true };
    webflowLog("info", {
      event: "sync_product.skip_llm_sold",
      shopifyProductId,
      vertical: soldVertical,
      message: "Sold item (qty 0); skipping LLM, using heuristic vertical",
    });
    }
  }

  let vertical, detectedVertical, verticalCorrected;
  const ecommerceVerticalTag = getEcommerceVerticalOverrideFromTags(getProductTagsArray(product));
  // FH/LG comes from the merchant's Traxia e-commerce tags and is absolute.
  // forceReclassify must refresh classifier-derived decisions, not bypass explicit merchant intent.
  let hardFhLgLock = getHardFhLgVerticalLock(product);
  const placedVertical = getExistingPlacedVertical(product, cacheEntry);
  const freezePlacedVertical =
    !hardFhLgLock &&
    Boolean(placedVertical) &&
    !allowVerticalSwitch;
  let manualEcommerceLock = null;

  if (hardFhLgLock) {
    vertical = hardFhLgLock.vertical;
    detectedVertical = hardFhLgLock.vertical;
    verticalCorrected = false;
    manualEcommerceLock = hardFhLgLock;
    const priorVertical = cacheEntry?.vertical || placedVertical?.vertical || null;
    webflowLog("info", {
      event: "vertical.locked_hard_ecommerce_tag",
      shopifyProductId,
      productTitle: product.title || "",
      vertical: hardFhLgLock.vertical,
      tag: hardFhLgLock.tag,
      previousVertical: priorVertical,
      message:
        hardFhLgLock.tag === ECOMMERCE_VERTICAL_TAG_LUXURY
          ? "LG tag — absolute Luxury lock; classifier and LLM skipped"
          : "FH tag — absolute Furniture lock; classifier and LLM skipped",
    });

    if (hardFhLgLock.conflict) {
      webflowLog("warn", {
        event: "vertical.conflicting_ecommerce_tags",
        shopifyProductId,
        productTitle: product.title || "",
        vertical: hardFhLgLock.vertical,
        message:
          "Both FH and LG tags present — LG (Luxury) wins by documented precedence. Fix the duplicate vertical tag in Traxia/Shopify.",
      });
    }

    // FH/LG flip vs where the item already lives → move + always email (both directions).
    if (priorVertical && priorVertical !== hardFhLgLock.vertical && cacheEntry?.webflowId) {
      const from = priorVertical;
      const to = hardFhLgLock.vertical;
      if (from === "furniture" && to === "luxury") {
        const furnitureConfig = getWebflowConfig("furniture");
        if (furnitureConfig?.siteId && furnitureConfig?.token) {
          try {
            await deleteWebflowEcommerceProduct(furnitureConfig.siteId, cacheEntry.webflowId, furnitureConfig.token);
            webflowLog("info", {
              event: "vertical.hard_tag_move.removed_furniture",
              shopifyProductId,
              webflowId: cacheEntry.webflowId,
              tag: hardFhLgLock.tag,
            });
          } catch (err) {
            webflowLog("error", {
              event: "vertical.hard_tag_move.remove_furniture_failed",
              shopifyProductId,
              webflowId: cacheEntry.webflowId,
              message: err.message,
            });
          }
        }
      } else if (from === "luxury" && to === "furniture") {
        const luxuryConfig = getWebflowConfig("luxury");
        if (luxuryConfig?.collectionId && luxuryConfig?.token) {
          try {
            await deleteWebflowCollectionItem(luxuryConfig.collectionId, cacheEntry.webflowId, luxuryConfig.token);
            webflowLog("info", {
              event: "vertical.hard_tag_move.removed_luxury",
              shopifyProductId,
              webflowId: cacheEntry.webflowId,
              tag: hardFhLgLock.tag,
            });
          } catch (err) {
            webflowLog("error", {
              event: "vertical.hard_tag_move.remove_luxury_failed",
              shopifyProductId,
              webflowId: cacheEntry.webflowId,
              message: err.message,
            });
          }
        }
      }
      const duplicateLog = {
        productTitle: product.title || "",
        shopifyProductId,
        previousVertical: from,
        detectedVertical: to,
        webflowItemIdRemoved: cacheEntry.webflowId,
      };
      delete cache[shopifyProductId];
      const result = await syncSingleProductCore(product, cache, { ...options, forceReclassify: true });
      return { ...result, duplicateCorrected: true, duplicateLog };
    }
  } else if (freezePlacedVertical) {
    vertical = placedVertical.vertical;
    detectedVertical = placedVertical.vertical;
    verticalCorrected = false;
    webflowLog("info", {
      event: "vertical.frozen_placed",
      shopifyProductId,
      productTitle: product.title || "",
      vertical,
      syncTrigger,
      placementSource: placedVertical.source,
      ecommerceTagStamp: ecommerceVerticalTagStamp(getProductTagsArray(product)) || null,
      cachedEcommerceTagStamp: cacheEntry?.ecommerceVerticalTagStamp ?? null,
      message:
        "Daily sync: keeping existing vertical unless FH/LG tag changes or a product webhook runs",
    });
  } else {
  manualEcommerceLock = getManualEcommerceVerticalLock(product);

  if (manualEcommerceLock && !forceReclassify) {
    vertical = manualEcommerceLock.vertical;
    detectedVertical = manualEcommerceLock.vertical;
    verticalCorrected = false;
    webflowLog("info", {
      event: "vertical.locked_ecommerce_tags",
      shopifyProductId,
      productTitle: product.title || "",
      vertical: manualEcommerceLock.vertical,
      tag: manualEcommerceLock.tag,
      source: manualEcommerceLock.source,
      message: "Manual ecommerce tag(s) lock vertical — skipping classifier corrections",
    });
  } else if (!recoveredFromWebflow) {
    // No FH/LG vertical tag present — heuristics (classifier, LLM, dimensions,
    // title/keyword cues) are the LAST-RESORT fallback only when the product is
    // untagged. A tagged product never reaches this branch.
    webflowLog("info", {
      event: "vertical.no_ecommerce_tag_fallback",
      shopifyProductId,
      productTitle: product.title || "",
      message: "No FH/LG tag — falling back to classifier/LLM/dimension heuristics",
    });
    const llmLogPayload = {};
    const llmResult = await classifyWithLLM(product, llmLogPayload, webflowLog);
    const llmDetectedVertical = llmResult.category === "LUXURY" ? "luxury" : "furniture";
    const evidenceVertical = resolveVerticalFromEvidence(product, llmDetectedVertical);
    detectedVertical = evidenceVertical.vertical;
    if (ecommerceVerticalTag?.vertical === "luxury") {
      detectedVertical = "luxury";
    } else if (ecommerceVerticalTag?.vertical === "furniture") {
      detectedVertical = "furniture";
    }
    if (!manualEcommerceLock && isLockedLuxuryProduct(product)) {
      detectedVertical = "luxury";
    }
    // Hard guard: wristwatches/timepieces are always Luxury (never furniture bedroom/other).
    if (!manualEcommerceLock && productLooksLikeWristwatchLuxury(product)) {
      detectedVertical = "luxury";
    }
    if (
      !manualEcommerceLock &&
      !productMustBeFurnitureVertical(product) &&
      productMustBeLuxuryVertical(product) &&
      !hasExplicitFurnitureVerticalTag(product)
    ) {
      detectedVertical = "luxury";
    }
    if (
      !manualEcommerceLock &&
      productMustBeFurnitureVertical(product) &&
      !productIsLuxuryScarf(product) &&
      !productMustStayInLuxuryVertical(product)
    ) {
      detectedVertical = "furniture";
    }
    if (!manualEcommerceLock && productIsFineArtFurnitureVertical(product) && !productIsLuxuryScarf(product)) {
      detectedVertical = "furniture";
    }
    // Hard guard: jewelry cues must always live under Luxury Goods in Shopify/Webflow (never overrides books/media, boxes, or lamps).
    if (
      !manualEcommerceLock &&
      !productLooksLikeBookFilmOrMedia(product) &&
      !productLooksLikeFurnitureHomeDecorVessel(product) &&
      !productLooksLikeLightingFixture(product) &&
      !productLooksLikeFurnitureTrap(product) &&
      !productLooksLikeHomeDecorTray(product) &&
      isJewelryProduct(product?.title || "", product?.body_html || "", product)
    ) {
      detectedVertical = "luxury";
    }
    const correctedToLuxury =
      !manualEcommerceLock &&
      !productMustBeFurnitureVertical(product) &&
      cacheEntry?.vertical === "furniture" &&
      detectedVertical === "luxury" &&
      !productLooksLikeFurnitureTrap(product) &&
      !productIsFineArtFurnitureVertical(product);
    const correctedToFurniture =
      !manualEcommerceLock &&
      !isLockedLuxuryProduct(product) &&
      !productMustStayInLuxuryVertical(product) &&
      !productIsLuxuryScarf(product) &&
      cacheEntry?.vertical === "luxury" &&
      detectedVertical === "furniture";
    vertical = correctedToLuxury
      ? "luxury"
      : correctedToFurniture
        ? "furniture"
        : productMustStayInLuxuryVertical(product)
          ? "luxury"
          : productMustBeFurnitureVertical(product) || productLooksLikeFurnitureTrap(product)
            ? "furniture"
            : (cacheEntry?.vertical ?? detectedVertical);
    verticalCorrected = correctedToLuxury;
    if (!manualEcommerceLock && productLooksLikeWristwatchLuxury(product)) {
      if (vertical !== "luxury") {
        verticalCorrected = cacheEntry?.vertical === "furniture";
        webflowLog("info", {
          event: "vertical.override_wristwatch_cache",
          shopifyProductId,
          cacheVertical: cacheEntry?.vertical ?? null,
          previousVertical: vertical,
        });
      }
      vertical = "luxury";
      detectedVertical = "luxury";
    }
    if (
      !manualEcommerceLock &&
      !productMustBeFurnitureVertical(product) &&
      productMustBeLuxuryVertical(product) &&
      !hasExplicitFurnitureVerticalTag(product)
    ) {
      if (vertical !== "luxury") {
        verticalCorrected = cacheEntry?.vertical === "furniture";
        webflowLog("info", {
          event: "vertical.override_wearable_cache",
          shopifyProductId,
          productTitle: product.title || "",
          cacheVertical: cacheEntry?.vertical ?? null,
          previousVertical: vertical,
        });
      }
      vertical = "luxury";
      detectedVertical = "luxury";
    }
    if (
      !manualEcommerceLock &&
      productMustBeFurnitureVertical(product) &&
      !productIsLuxuryScarf(product) &&
      !productMustStayInLuxuryVertical(product)
    ) {
      if (vertical !== "furniture") {
        verticalCorrected = cacheEntry?.vertical === "luxury";
        webflowLog("info", {
          event: "vertical.override_furniture_hard_guard",
          shopifyProductId,
          productTitle: product.title || "",
          cacheVertical: cacheEntry?.vertical ?? null,
          previousVertical: vertical,
        });
      }
      vertical = "furniture";
      detectedVertical = "furniture";
    }
    if (
      !manualEcommerceLock &&
      productIsFineArtFurnitureVertical(product) &&
      !productMustStayInLuxuryVertical(product)
    ) {
      if (vertical !== "furniture") {
        verticalCorrected = cacheEntry?.vertical === "luxury";
        webflowLog("info", {
          event: "vertical.override_fine_art_cache",
          shopifyProductId,
          productTitle: product.title || "",
          cacheVertical: cacheEntry?.vertical ?? null,
          previousVertical: vertical,
        });
      }
      vertical = "furniture";
      detectedVertical = "furniture";
    }
    webflowLog("info", {
    event: "vertical.resolved",
    shopifyProductId,
    detectedVertical,
    cacheVertical: cacheEntry?.vertical ?? null,
    vertical,
    corrected: verticalCorrected,
    llmConfidence: llmResult.confidence,
    llmReasoning: llmResult.reasoning?.slice(0, 120),
    llmOverride: llmLogPayload.override ?? null,
    });
    if (evidenceVertical.reason !== "llm") {
      webflowLog("info", {
        event: "vertical.override_evidence",
        shopifyProductId,
        productTitle: product.title || "",
        reason: evidenceVertical.reason,
        llmDetectedVertical,
        finalVertical: detectedVertical,
        message: "Evidence guard overrode LLM vertical using title/description/dimensions/weight",
      });
    }
    if (llmLogPayload.raw != null || llmLogPayload.override) {
      webflowLog("info", { event: "llm_vertical.audit", shopifyProductId, ...llmLogPayload });
    }

    // When we correct furniture → luxury, remove the mistaken product from Webflow (archive) and clear cache so we create in luxury.
    // If it's already archived, don't re-archive and don't send duplicate email.
    if (verticalCorrected && cacheEntry?.webflowId && vertical === "luxury") {
    const furnitureConfig = getWebflowConfig("furniture");
    let alreadyArchived = false;
    if (furnitureConfig?.siteId && furnitureConfig?.token) {
      const full = await getWebflowEcommerceProductById(furnitureConfig.siteId, cacheEntry.webflowId, furnitureConfig.token);
      alreadyArchived = full?.isArchived === true;
      if (alreadyArchived) {
        // Don't mark emailed here — staff still need the switch alert when LG/FH forces the move.
        webflowLog("info", { event: "vertical.corrected.skipped_already_archived", shopifyProductId, webflowId: cacheEntry.webflowId });
      } else {
        try {
          await deleteWebflowEcommerceProduct(furnitureConfig.siteId, cacheEntry.webflowId, furnitureConfig.token);
          webflowLog("info", { event: "vertical.corrected.removed", shopifyProductId, webflowId: cacheEntry.webflowId });
        } catch (err) {
          webflowLog("error", { event: "vertical.corrected.archive_failed", shopifyProductId, webflowId: cacheEntry.webflowId, message: err.message });
        }
      }
    }
    const duplicateLog = {
      productTitle: product.title || "",
      shopifyProductId,
      previousVertical: "furniture",
      detectedVertical: "luxury",
      webflowItemIdRemoved: cacheEntry.webflowId,
    };
    delete cache[shopifyProductId];
    // Same as luxury→furniture below: must force LLM + skip stale index recovery — otherwise
    // furnitureProductIndex still has this Shopify id and we re-sync as furniture without creating luxury.
    const result = await syncSingleProductCore(product, cache, { ...options, forceReclassify: true });
    return { ...result, duplicateCorrected: !alreadyArchived, duplicateLog };
  }

  // When we correct luxury → furniture (e.g. masquerade mask was in Luxury, classifier now says Furniture), remove from Luxury and create in Furniture.
  // FH hard-lock always wins — even if scarf/wearable heuristics still say "locked luxury".
  if (
    correctedToFurniture &&
    cacheEntry?.webflowId &&
    vertical === "furniture" &&
    (hardFhLgLock?.vertical === "furniture" || !isLockedLuxuryProduct(product))
  ) {
    const luxuryConfig = getWebflowConfig("luxury");
    if (luxuryConfig?.collectionId && luxuryConfig?.token) {
      try {
        await deleteWebflowCollectionItem(luxuryConfig.collectionId, cacheEntry.webflowId, luxuryConfig.token);
        webflowLog("info", { event: "vertical.corrected_luxury_to_furniture.removed", shopifyProductId, webflowId: cacheEntry.webflowId });
      } catch (err) {
        webflowLog("error", { event: "vertical.corrected_luxury_to_furniture.delete_failed", shopifyProductId, webflowId: cacheEntry.webflowId, message: err.message });
      }
    }
    delete cache[shopifyProductId];
    const result = await syncSingleProductCore(product, cache, { ...options, forceReclassify: true });
    return {
      ...result,
      duplicateCorrected: true,
      duplicateLog: {
        productTitle: product.title || "",
        shopifyProductId,
        previousVertical: "luxury",
        detectedVertical: "furniture",
        webflowItemIdRemoved: cacheEntry.webflowId,
      },
    };
  }

  } else {
    vertical = recoveredFromWebflow.vertical;
    detectedVertical = vertical;
    if (syncTrigger !== "sync-all" || !placedVertical) {
      const evidenceVertical = resolveVerticalFromEvidence(product, detectedVertical);
      if (evidenceVertical.vertical !== vertical) {
        vertical = evidenceVertical.vertical;
        detectedVertical = evidenceVertical.vertical;
        webflowLog("info", {
          event: "vertical.override_evidence_recovered",
          shopifyProductId,
          productTitle: product.title || "",
          reason: evidenceVertical.reason,
          message: "Recovered vertical was overridden by evidence guard",
        });
      }
    }
    if (!(syncTrigger === "sync-all" && placedVertical)) {
    if (!manualEcommerceLock && !ecommerceVerticalTag && productLooksLikeWristwatchLuxury(product)) {
      vertical = "luxury";
      detectedVertical = "luxury";
    }
    if (
      !manualEcommerceLock &&
      !productLooksLikeBookFilmOrMedia(product) &&
      !productLooksLikeFurnitureHomeDecorVessel(product) &&
      !productLooksLikeLightingFixture(product) &&
      !productLooksLikeFurnitureTrap(product) &&
      !productLooksLikeHomeDecorTray(product) &&
      isJewelryProduct(product?.title || "", product?.body_html || "", product)
    ) {
      vertical = "luxury";
      detectedVertical = "luxury";
    }
    if (!manualEcommerceLock && isLockedLuxuryProduct(product)) {
      vertical = "luxury";
      detectedVertical = "luxury";
    }
    }
  }

  } // end !freezePlacedVertical (classifier / recovered vertical resolution)

  if (!freezePlacedVertical && !hardFhLgLock) {
  if (!manualEcommerceLock && !ecommerceVerticalTag && productLooksLikeWristwatchLuxury(product) && vertical !== "luxury") {
    webflowLog("info", {
      event: "vertical.override_wristwatch_final",
      shopifyProductId,
      productTitle: product.title || "",
      previousVertical: vertical,
    });
    vertical = "luxury";
    detectedVertical = "luxury";
  }
  if (!ecommerceVerticalTag && productLooksLikeFurnitureTrap(product) && vertical !== "furniture") {
    webflowLog("info", {
      event: "vertical.override_furniture_trap_final",
      shopifyProductId,
      productTitle: product.title || "",
      previousVertical: vertical,
    });
    vertical = "furniture";
    detectedVertical = "furniture";
  }
  if (!ecommerceVerticalTag && productLooksLikeFurnitureHomeGlassware(product) && vertical !== "furniture") {
    webflowLog("info", {
      event: "vertical.override_furniture_glassware_final",
      shopifyProductId,
      productTitle: product.title || "",
      previousVertical: vertical,
    });
    vertical = "furniture";
    detectedVertical = "furniture";
  }
  if (
    !ecommerceVerticalTag &&
    (productLooksLikeHomeClock(product) ||
      productLooksLikeFurnitureCurio(product) ||
      productLooksLikeFurnitureDoll(product)) &&
    vertical !== "furniture"
  ) {
    webflowLog("info", {
      event: "vertical.override_furniture_home_goods_final",
      shopifyProductId,
      productTitle: product.title || "",
      previousVertical: vertical,
      homeClock: productLooksLikeHomeClock(product),
      curio: productLooksLikeFurnitureCurio(product),
      doll: productLooksLikeFurnitureDoll(product),
    });
    vertical = "furniture";
    detectedVertical = "furniture";
  }
  if (
    !ecommerceVerticalTag &&
    vertical === "furniture" &&
    isJewelryProduct(product?.title || "", product?.body_html || "", product) &&
    !productLooksLikeFurnitureTrap(product) &&
    !productLooksLikeHomeDecorTray(product) &&
    !productLooksLikeFurnitureHomeDecorVessel(product) &&
    !productLooksLikeLightingFixture(product) &&
    !productLooksLikeBookFilmOrMedia(product)
  ) {
    webflowLog("info", {
      event: "vertical.override_jewelry_final",
      shopifyProductId,
      productTitle: product.title || "",
      previousVertical: vertical,
      message: "Wearable jewelry in title; not Furniture & Home despite home-decor marketing copy",
    });
    vertical = "luxury";
    detectedVertical = "luxury";
  }

  if (
    productMustBeFurnitureVertical(product) &&
    !productIsLuxuryScarf(product) &&
    !hardFhLgLock &&
    !productHasLuxuryEcommerceTag(product) &&
    vertical !== "furniture"
  ) {
    webflowLog("info", {
      event: "vertical.override_furniture_hard_guard_final",
      shopifyProductId,
      productTitle: product.title || "",
      previousVertical: vertical,
      ecommerceTag: ecommerceVerticalTag?.tag ?? null,
    });
    vertical = "furniture";
    detectedVertical = "furniture";
    verticalCorrected = false;
  }

  if (ecommerceVerticalTag && !hardFhLgLock) {
    const prevVertical = vertical;
    vertical = ecommerceVerticalTag.vertical;
    detectedVertical = ecommerceVerticalTag.vertical;
    webflowLog("info", {
      event: "vertical.override_ecommerce_vertical_tag",
      shopifyProductId,
      productTitle: product.title || "",
      tag: ecommerceVerticalTag.tag,
      previousVertical: prevVertical,
      vertical: ecommerceVerticalTag.vertical,
      message:
        ecommerceVerticalTag.tag === ECOMMERCE_VERTICAL_TAG_FURNITURE
          ? "Tag FH forces Furniture & Home"
          : "Tag LG forces Luxury Goods",
    });
  }

  } // end !freezePlacedVertical && !hardFhLgLock (final vertical override pass)

  // Absolute FH/LG rail — nothing above (heuristics, ACCESSORIES, dimensions) may fight the tag.
  {
    const enforced = enforceAbsoluteFhLgVertical(product, vertical, shopifyProductId);
    vertical = enforced.vertical;
    if (enforced.lock) {
      detectedVertical = enforced.lock.vertical;
      verticalCorrected = false;
      hardFhLgLock = enforced.lock;
      manualEcommerceLock = enforced.lock;
    }
  }

  // Remove copy on the other vertical when tag or classifier places item here (incl. manual FH/LG changes).
  const slugForCleanup = product.handle || "";
  const shopifyUrlForCleanup = `https://${process.env.SHOPIFY_STORE || ""}.myshopify.com/products/${slugForCleanup}`;

  if (
    !freezePlacedVertical &&
    !hardFhLgLock &&
    !productHasLuxuryEcommerceTag(product) &&
    !hasExplicitFurnitureVerticalTag(product) &&
    vertical === "luxury" &&
    productMustBeFurnitureVertical(product) &&
    !productIsLuxuryScarf(product)
  ) {
    webflowLog("warn", {
      event: "vertical.blocked_luxury_cleanup_for_furniture",
      shopifyProductId,
      productTitle: product.title || "",
      message: "Refusing furniture→luxury cleanup for obvious home/furniture item",
    });
    vertical = "furniture";
    detectedVertical = "furniture";
    verticalCorrected = false;
  }

  // Re-enforce after cleanup guard — FH/LG still absolute.
  {
    const enforced = enforceAbsoluteFhLgVertical(product, vertical, shopifyProductId);
    vertical = enforced.vertical;
    if (enforced.lock) {
      detectedVertical = enforced.lock.vertical;
      verticalCorrected = false;
      hardFhLgLock = enforced.lock;
    }
  }

  if (!freezePlacedVertical && vertical === "luxury") {
    const furnitureConfig = getWebflowConfig("furniture");
    if (furnitureConfig?.siteId && furnitureConfig?.token) {
      const existingInFurniture = await findExistingWebflowEcommerceProduct(
        shopifyProductId,
        slugForCleanup,
        furnitureConfig,
        product.title || null
      );
      if (existingInFurniture) {
        // Keyword Luxury guess (Santa belt, etc.) must not delete Furniture or email.
        if (
          refuseFurnitureToLuxuryKeywordMove(product, {
            previousVertical: "furniture",
            detectedVertical: "luxury",
          })
        ) {
          webflowLog("warn", {
            event: "cleanup.blocked_furniture_to_luxury_keyword",
            shopifyProductId,
            webflowId: existingInFurniture.id,
            productTitle: product.title || "",
            message:
              "Keeping Furniture Webflow copy — Luxury was a keyword guess without LG tag (Intake vertical is truth)",
          });
          vertical = "furniture";
          detectedVertical = "furniture";
          verticalCorrected = false;
        } else {
        const full = await getWebflowEcommerceProductById(furnitureConfig.siteId, existingInFurniture.id, furnitureConfig.token);
        const alreadyArchived = full?.isArchived === true;
        if (alreadyArchived) {
          // Do NOT saveDuplicatePlacementSentId here — that blocked the "switched sites" email
          // when LG/FH later forced the real move and we still owed the alert.
          webflowLog("info", { event: "cleanup.skipped_already_archived", shopifyProductId, webflowId: existingInFurniture.id });
        } else {
          webflowLog("info", {
            event: "cleanup.found_in_other_vertical",
            shopifyProductId,
            currentVertical: "luxury",
            otherVertical: "furniture",
            webflowId: existingInFurniture.id,
            productTitle: product.title,
            manualTag: manualEcommerceLock?.tag ?? null,
          });
          try {
            await deleteWebflowEcommerceProduct(furnitureConfig.siteId, existingInFurniture.id, furnitureConfig.token);
            webflowLog("info", { event: "cleanup.removed_from_furniture", shopifyProductId, webflowId: existingInFurniture.id });
            if (cacheEntry?.vertical === "furniture") delete cache[shopifyProductId];
            // Email only when LG tag (or hard lock) authorized the move — not keyword guesses.
            await sendDuplicatePlacementEmail(
              {
                productTitle: product.title || "",
                shopifyProductId,
                previousVertical: "furniture",
                detectedVertical: "luxury",
                webflowItemIdRemoved: existingInFurniture.id,
                sweep: true,
              },
              duplicateEmailSentFor
            );
          } catch (err) {
            webflowLog("error", { event: "cleanup.remove_furniture_failed", shopifyProductId, webflowId: existingInFurniture.id, message: err.message });
          }
        }
        }
      }
    }
  }

  // FH tag (or any furniture placement) must clear Handbags — even for scarves/wearables.
  // isLockedLuxuryProduct alone used to block this path and kill the switch email.
  if (
    !freezePlacedVertical &&
    vertical === "furniture" &&
    (hardFhLgLock?.vertical === "furniture" || !isLockedLuxuryProduct(product))
  ) {
    const luxuryConfig = getWebflowConfig("luxury");
    if (luxuryConfig?.collectionId && luxuryConfig?.token) {
      const existingInLuxury = await findExistingWebflowItem(shopifyProductId, shopifyUrlForCleanup, slugForCleanup, luxuryConfig);
      if (existingInLuxury) {
        webflowLog("info", {
          event: "cleanup.found_in_other_vertical",
          shopifyProductId,
          currentVertical: "furniture",
          otherVertical: "luxury",
          webflowId: existingInLuxury.id,
          productTitle: product.title,
          manualTag: manualEcommerceLock?.tag ?? null,
        });
        try {
          await deleteWebflowCollectionItem(luxuryConfig.collectionId, existingInLuxury.id, luxuryConfig.token);
          webflowLog("info", { event: "cleanup.deleted_from_luxury", shopifyProductId, webflowId: existingInLuxury.id });
          if (cacheEntry?.vertical === "luxury") delete cache[shopifyProductId];
          // Always email on site switch — furniture ← handbags included.
          await sendDuplicatePlacementEmail(
            {
              productTitle: product.title || "",
              shopifyProductId,
              previousVertical: "luxury",
              detectedVertical: "furniture",
              webflowItemIdRemoved: existingInLuxury.id,
              sweep: true,
            },
            duplicateEmailSentFor
          );
        } catch (err) {
          webflowLog("error", { event: "cleanup.delete_luxury_failed", shopifyProductId, webflowId: existingInLuxury.id, message: err.message });
        }
      }
    }
  }

  // Jewelry guard can set luxury after cache still says furniture — run same move as verticalCorrected.
  if (
    !freezePlacedVertical &&
    !manualEcommerceLock &&
    vertical === "luxury" &&
    cacheEntry?.vertical === "furniture" &&
    cacheEntry?.webflowId
  ) {
    if (
      refuseFurnitureToLuxuryKeywordMove(product, {
        previousVertical: "furniture",
        detectedVertical: "luxury",
      })
    ) {
      webflowLog("warn", {
        event: "vertical.blocked_jewelry_furniture_to_luxury_keyword",
        shopifyProductId,
        webflowId: cacheEntry.webflowId,
        productTitle: product.title || "",
        message:
          "Keeping Furniture placement — Luxury was a keyword guess without LG tag (Intake vertical is truth)",
      });
      vertical = "furniture";
      detectedVertical = "furniture";
      verticalCorrected = false;
    } else {
    const furnitureConfig = getWebflowConfig("furniture");
    let alreadyArchived = false;
    if (furnitureConfig?.siteId && furnitureConfig?.token) {
      const full = await getWebflowEcommerceProductById(
        furnitureConfig.siteId,
        cacheEntry.webflowId,
        furnitureConfig.token
      );
      alreadyArchived = full?.isArchived === true;
      if (alreadyArchived) {
        webflowLog("info", {
          event: "vertical.corrected_jewelry_furniture_to_luxury.skipped_already_archived",
          shopifyProductId,
          webflowId: cacheEntry.webflowId,
        });
      } else {
        try {
          await deleteWebflowEcommerceProduct(furnitureConfig.siteId, cacheEntry.webflowId, furnitureConfig.token);
          webflowLog("info", {
            event: "vertical.corrected_jewelry_furniture_to_luxury",
            shopifyProductId,
            webflowId: cacheEntry.webflowId,
          });
        } catch (err) {
          webflowLog("error", {
            event: "vertical.corrected_jewelry_furniture_to_luxury_failed",
            shopifyProductId,
            webflowId: cacheEntry.webflowId,
            message: err.message,
          });
        }
      }
    }
    delete cache[shopifyProductId];
    const duplicateLog = {
      productTitle: product.title || "",
      shopifyProductId,
      previousVertical: "furniture",
      detectedVertical: "luxury",
      webflowItemIdRemoved: cacheEntry.webflowId,
    };
    const result = await syncSingleProductCore(product, cache, { ...options, forceReclassify: true });
    return { ...result, duplicateCorrected: !alreadyArchived, duplicateLog };
    }
  }

  let config = getWebflowConfig(vertical);

  // Use name + description FROM Shopify to decide; then write our decision back to Shopify and update the correct Webflow collection (Luxury or Furniture).
  let name = product.title;
  let description = product.body_html;
  let price = product.variants?.[0]?.price || null;
  let slug = product.handle;

  let detectedBrand =
    vertical === "furniture"
      ? detectBrandFromProductFurniture(product.title, product.body_html, product.vendor)
      : detectBrandFromProduct(product.title, product.vendor);
  const brand = detectedBrand || "Unknown";

  const allImages = (product.images || []).map((img) => img.src);
  const featuredImage = allImages[0] || null;
  const gallery = allImages.slice(1);

  const soldNow = shopifyQtySaysSold(qty);

  // Single source of truth: resolved VERTICAL. Department and category are derived from it everywhere (Webflow + Shopify).
  const productType = (product.product_type ?? "").trim();
  const department = vertical === "furniture" ? "Furniture & Home" : "Luxury Goods";
  let dimensionsStatus = null;
  const dimensions = getDimensionsFromProduct(product);
  const productTags = getProductTagsArray(product);
  const furnitureCategoryManualOverride = vertical === "furniture"
    ? getFurnitureCategoryManualOverride(productTags, product)
    : null;
  const luxuryEcommerceOverride = vertical === "luxury"
    ? getLuxuryCategoryOverrideFromEcommerceTags(productTags)
    : null;
  const categoryConfidenceThresholdRaw = parseFloat(process.env.LLM_CATEGORY_CONFIDENCE_THRESHOLD ?? "0.8");
  const categoryConfidenceThreshold = Number.isFinite(categoryConfidenceThresholdRaw)
    ? Math.min(1, Math.max(0, categoryConfidenceThresholdRaw))
    : 0.8;
  let categoryForMetafield;
  if (recoveredFromWebflow) {
    // Cache-missing path: no LLM; use keyword-only category.
    if (vertical === "furniture") {
      if (isWristwatchProduct(name, description, product)) {
        categoryForMetafield = "Accessories";
        webflowLog("warn", {
          event: "furniture_category.blocked_wristwatch",
          shopifyProductId,
          message: "Wristwatch must not use furniture category; forcing Accessories",
        });
      } else if (furnitureCategoryManualOverride) {
        categoryForMetafield = furnitureCategoryManualOverride.category;
        webflowLog("info", {
          event: "furniture_category.override_tag",
          shopifyProductId,
          letter: furnitureCategoryManualOverride.letter,
          source: furnitureCategoryManualOverride.source,
          resolved: categoryForMetafield,
        });
      } else {
        const forcedCat = furnitureAccessoryCategoryOverrideTitle(name);
        let resolved = forcedCat ?? detectCategoryFurniture(name, description, productTags, dimensions);
        resolved = applyFurnitureSubcategoryPostOverrides({
          name,
          description,
          productTags,
          product,
          resolved,
        });
        categoryForMetafield = mapFurnitureCategoryForShopify(resolved);
      }
    } else {
      if (soldNow) categoryForMetafield = "Recently Sold";
      else if (isWristwatchProduct(name, description, product)) {
        categoryForMetafield = "Accessories";
        webflowLog("info", {
          event: "luxury_category.override_wristwatch",
          shopifyProductId,
          resolved: categoryForMetafield,
        });
      } else {
        if (luxuryEcommerceOverride) {
          categoryForMetafield = luxuryEcommerceOverride.category;
          webflowLog("info", {
            event: "luxury_category.override_tag",
            shopifyProductId,
            letter: luxuryEcommerceOverride.letter,
            resolved: categoryForMetafield,
          });
        } else {
          if (isShoeProduct(name, description)) categoryForMetafield = "Other ";
          else categoryForMetafield = detectLuxuryCategoryFromTitle(name, description, product) ?? "Other ";
          if (isJewelryProduct(name, description, product) && !isBagOrAgendaProduct(name, description)) {
            categoryForMetafield = detectLuxuryJewelrySubcategory(name, description, product) ?? "Other Jewelry";
          }
          else if (isAccessoryProduct(name, description) && !isBagOrAgendaProduct(name, description)) categoryForMetafield = "Accessories";
          if (isBeltProduct(name, description)) categoryForMetafield = "Belts";
          if (categoryForMetafield === "Accessories" && isBagOrAgendaProduct(name, description)) categoryForMetafield = detectLuxuryCategoryFromTitle(name, description, product) ?? "Other ";
        }
      }
    }
  } else if (vertical === "furniture") {
    if (isWristwatchProduct(name, description, product)) {
      categoryForMetafield = "Accessories";
      webflowLog("warn", {
        event: "furniture_category.blocked_wristwatch",
        shopifyProductId,
        message: "Wristwatch must not use furniture category; forcing Accessories",
      });
    } else if (furnitureCategoryManualOverride) {
      categoryForMetafield = furnitureCategoryManualOverride.category;
      webflowLog("info", {
        event: "furniture_category.override_tag",
        shopifyProductId,
        letter: furnitureCategoryManualOverride.letter,
        source: furnitureCategoryManualOverride.source,
        resolved: categoryForMetafield,
      });
    } else {
      const evidence = detectCategoryFurnitureEvidence(name, description, productTags, dimensions);
      let resolved = evidence.category;
      if (evidence.confidence < categoryConfidenceThreshold) {
        const llmPayload = {};
        const llmCategory = await classifyCategoryWithLLM(product, "furniture", llmPayload, webflowLog);
        if (llmCategory?.category) resolved = llmCategory.category;
        webflowLog("info", {
          event: "furniture_category.subcategory",
          shopifyProductId,
          evidenceConfidence: evidence.confidence,
          evidenceReason: evidence.reason,
          threshold: categoryConfidenceThreshold,
          bestScore: evidence.bestScore,
          secondBest: evidence.secondBest,
          usedLlm: true,
          resolved,
        });
      } else {
        webflowLog("info", {
          event: "furniture_category.subcategory",
          shopifyProductId,
          evidenceConfidence: evidence.confidence,
          evidenceReason: evidence.reason,
          threshold: categoryConfidenceThreshold,
          bestScore: evidence.bestScore,
          secondBest: evidence.secondBest,
          usedLlm: false,
          resolved,
        });
      }
      resolved = applyFurnitureSubcategoryPostOverrides({
        name,
        description,
        productTags,
        product,
        resolved,
      });
      categoryForMetafield = mapFurnitureCategoryForShopify(resolved);
    }
  } else {
    if (soldNow) {
      categoryForMetafield = "Recently Sold";
    } else if (isWristwatchProduct(name, description, product)) {
      categoryForMetafield = "Accessories";
      webflowLog("info", {
        event: "luxury_category.override_wristwatch",
        shopifyProductId,
        resolved: categoryForMetafield,
      });
    } else {
      if (luxuryEcommerceOverride) {
        categoryForMetafield = luxuryEcommerceOverride.category;
        webflowLog("info", {
          event: "luxury_category.override_tag",
          shopifyProductId,
          letter: luxuryEcommerceOverride.letter,
          resolved: categoryForMetafield,
        });
      } else {
        const luxuryEvidence = detectLuxuryCategoryEvidence(name, description, product);
        let resolvedLux = luxuryEvidence.category;
        const needLuxuryLlm =
          luxuryEvidence.confidence < categoryConfidenceThreshold || luxuryEvidence.category == null;

        if (needLuxuryLlm) {
          const llmPayload = {};
          const llmCategory = await classifyCategoryWithLLM(product, "luxury", llmPayload, webflowLog);
          if (llmCategory?.category) {
            resolvedLux = llmCategory.category;
          } else if (!resolvedLux) {
            if (isShoeProduct(name, description)) resolvedLux = "Other ";
            else resolvedLux = detectLuxuryCategoryFromTitle(name, description, product) ?? "Other ";
          }
          webflowLog("info", {
            event: "luxury_category.subcategory",
            shopifyProductId,
            evidenceConfidence: luxuryEvidence.confidence,
            evidenceReason: luxuryEvidence.reason,
            threshold: categoryConfidenceThreshold,
            usedLlm: true,
            resolved: resolvedLux,
          });
        } else {
          webflowLog("info", {
            event: "luxury_category.subcategory",
            shopifyProductId,
            evidenceConfidence: luxuryEvidence.confidence,
            evidenceReason: luxuryEvidence.reason,
            threshold: categoryConfidenceThreshold,
            usedLlm: false,
            resolved: resolvedLux,
          });
        }

        categoryForMetafield = mapCategoryForShopify(resolvedLux);
        if (
          isJewelryProduct(name, description, product) &&
          !isBagOrAgendaProduct(name, description)
        ) {
          categoryForMetafield = detectLuxuryJewelrySubcategory(name, description, product) ?? "Other Jewelry";
        }
        else if (isAccessoryProduct(name, description) && !isBagOrAgendaProduct(name, description)) categoryForMetafield = "Accessories";
        if (isBeltProduct(name, description)) categoryForMetafield = "Belts";
        if (categoryForMetafield === "Accessories" && isBagOrAgendaProduct(name, description)) {
          const fromTitle = detectLuxuryCategoryFromTitle(name, description, product);
          categoryForMetafield = fromTitle ?? "Other ";
        }
      }
    }
  }
  if (isWristwatchProduct(name, description, product)) {
    categoryForMetafield = "Accessories";
  }
  const authoritativeCategory =
    vertical === "furniture"
      ? getFurnitureCategoryOverrideFromEcommerceTags(productTags)?.category
      : getLuxuryCategoryOverrideFromEcommerceTags(productTags)?.category;
  const preservedTaggedCategory =
    cacheEntry?.resolvedCategory || getExistingPlacedCategory(product, vertical);
  const cachedFingerprintKnown = Object.prototype.hasOwnProperty.call(
    cacheEntry || {},
    "ecommerceClassificationFingerprint"
  );
  if (
    ecommerceClassification.tagged &&
    !ecommerceClassification.conflicts.length &&
    authoritativeCategory
  ) {
    categoryForMetafield = authoritativeCategory;
  } else if (
    ecommerceClassification.tagged &&
    (!ecommerceFingerprintChanged || !cachedFingerprintKnown) &&
    preservedTaggedCategory
  ) {
    categoryForMetafield = preservedTaggedCategory;
  } else if (ecommerceClassification.conflicts.length && preservedTaggedCategory) {
    categoryForMetafield = preservedTaggedCategory;
  }
  const shopifyDepartment = department;
  const shopifyCategoryValue = categoryForMetafield;
  const category = shopifyCategoryValue;
  product[RESOLVED_ECOMMERCE_TAXONOMY] = {
    fingerprint: ecommerceClassification.fingerprint,
    vertical,
    category,
  };

  const showOnWebflow = vertical === "luxury" ? !soldNow : true;
  const shopifyUrl = `https://${process.env.SHOPIFY_STORE}.myshopify.com/products/${slug}`;

  // Dimensions status + append to description when present (never append Shopify tag lists — Tags: legacy is stripped below always).
  const originalDescription = product.body_html || "";
  let descriptionChanged = false;

  const descWithoutLegacyTags = stripLegacyAutomatedTagsParagraph(description || "");
  if (descWithoutLegacyTags !== (description || "")) {
    description = descWithoutLegacyTags;
    descriptionChanged = true;
  }

  if (vertical === "furniture") {
    dimensionsStatus = hasAnyDimensions(dimensions) ? "present" : "missing";
  }
  if (hasAnyDimensions(dimensions)) {
    const dimStr = formatDimensionsForDescription(dimensions);
    if (dimStr) {
      const body = stripAppendedSyncFooter(description || "").trim();
      // Never write dims-only stubs — Helper prose must already be present.
      // Empty body after strip means listing-update has not landed yet; leave body alone.
      if (body) {
        const dimLine = String(dimStr).replace(/\s*\n+\s*/g, " ").replace(/\s{2,}/g, " ").trim();
        const base = body.replace(/(?:<br\s*\/?>\s*)+$/i, "").trim();
        // Keep the footer in the last paragraph. <br><br> after </p> plus
        // the paragraph margin is the large gap above Dimensions.
        const newDescription = /<\/p>\s*$/i.test(base)
          ? base.replace(/(?:<br\s*\/?>\s*)*<\/p>\s*$/i, `<br><br>${dimLine}</p>`)
          : `${base}<br><br>${dimLine}`;
        if (newDescription !== originalDescription) {
          description = newDescription;
          descriptionChanged = true;
        }
      }
    }
  }

  // Furniture only: missing width/height/length/weight — email once per missing set; append validation note to description.
  // Luxury: no dimension alert emails or notes; strip any legacy note and clear dedupe id so a future furniture sync can alert if reclassified.
  const missingDimensionKeys = getMissingFurnitureDimensionKeys(dimensions);
  const dimensionsIncomplete = missingDimensionKeys.length > 0;
  const notSold = !soldNow && shopifyCategoryValue !== "Recently Sold";
  const trackMissingDimensions =
    notSold &&
    vertical === "furniture" &&
    !isJewelryProduct(product?.title || "", product?.body_html || "", product);

  if (soldNow || shopifyCategoryValue === "Recently Sold") {
    const cleaned = stripWeightValidateNote(description || "").trimEnd();
    if (cleaned !== (description || "")) {
      description = cleaned;
      descriptionChanged = cleaned !== originalDescription;
    }
  }

  if (vertical === "luxury") {
    clearWeightMissingEmailSentId(shopifyProductId);
    const cleanedLux = stripWeightValidateNote(description || "").trimEnd();
    if (cleanedLux !== (description || "")) {
      description = cleanedLux;
      descriptionChanged = cleanedLux !== originalDescription || descriptionChanged;
    }
  }

  if (trackMissingDimensions) {
    if (dimensionsIncomplete) {
      const alertNewListingOnly = shouldEmailMissingFieldsForProduct(shopifyProductId, cacheEntry, vertical, options);
      if (alertNewListingOnly) {
        await sendMissingDimensionsAlertEmail(product, dimensions, "Furniture & Home", missingDimensionKeys);
        const withoutNote = stripWeightValidateNote(description || "").trimEnd();
        const withNote = withoutNote + buildDimensionsValidateNoteHtml(missingDimensionKeys);
        if (withNote !== (description || "")) {
          description = withNote;
          descriptionChanged = withNote !== originalDescription;
        }
      } else {
        webflowLog("info", {
          event: "dimensions_missing.email_skipped",
          reason: options.skipMissingFieldsAlert
            ? "sync_all_or_bulk"
            : options.allowMissingFieldsAlert !== true
              ? "automated_sync_opt_in_required"
              : "existing_listing_not_new",
          shopifyProductId,
          missing: missingDimensionKeys,
        });
      }
    } else {
      clearWeightMissingEmailSentId(shopifyProductId);
      const cleaned = stripWeightValidateNote(description || "").trimEnd();
      if (cleaned !== (description || "")) {
        description = cleaned;
        descriptionChanged = cleaned !== originalDescription;
      }
    }
  }

  let skipShopifyWrites = shopifyCategoryValue === "Recently Sold";
  // forceReclassify / sync-by-ids: still push department + tags when correcting vertical (e.g. sold qty 0 brooch).
  if (options.forceReclassify === true) skipShopifyWrites = false;
  if (!skipShopifyWrites) {
    const preWriteStatus = await fetchShopifyProductStatus(shopifyProductId);
    if (preWriteStatus?.status === "gone") {
      skipShopifyWrites = true;
      webflowLog("info", {
        event: "sync_product.shopify_write_skipped_gone",
        shopifyProductId,
        productTitle: name,
        vertical,
        message: "Shopify product no longer exists; skipping metafield/product writes",
      });
      await processDisappearedShopifyProduct(shopifyProductId, cache, {
        trigger: "sync.shopify_gone_pre_write",
      });
    }
  }

  try {
    if (!skipShopifyWrites) {
      // Remove "Condition" option only for products we're actually syncing as Furniture.
      if (vertical === "furniture") {
        await removeConditionOptionIfFurniture(product);
      }

      // Ecommerce tags decide taxonomy; write the resolved taxonomy to Shopify so it matches Webflow.
      await updateShopifyMetafields(shopifyProductId, {
        department: shopifyDepartment,
        category: shopifyCategoryValue,
        vertical: vertical === "furniture" ? "furniture" : "luxury",
        dimensionsStatus: vertical === "furniture" ? dimensionsStatus : undefined,
      });
      // Only pass description if it changed
      const published = await publishShopifyProductIfDraft(product, {
        log: (level, data) => webflowLog(level, data),
      });
      if (published?.published) {
        suppressWebhookSyncForProduct(shopifyProductId, INTAKE_WRITE_WEBHOOK_SUPPRESS_MS);
      }
      await updateShopifyVendorAndType(
        shopifyProductId,
        brand,
        shopifyCategoryValue,
        getProductTagsArray(product),
        shopifyDepartment,
        shopifyCategoryValue,
        descriptionChanged ? description : null,
        product.status
      );
    }
  } catch (err) {
    // Sold/deleted SKU: no alert email; run disappeared handling and continue Webflow sync.
    if (isShopifyProductGoneError(err)) {
      webflowLog("info", {
        event: "sync_product.shopify_write_skipped_gone_error",
        shopifyProductId,
        productTitle: name,
        vertical,
        message: err?.message ?? String(err),
      });
      await processDisappearedShopifyProduct(shopifyProductId, cache, {
        trigger: "sync.shopify_gone_write_error",
      });
    } else {
      // Do not fail the whole product sync on transient Shopify write errors; continue to Webflow + cache update.
      const detail = shopifyWriteFailureEmailText(err);
      await sendShopifyWriteFailureEmail(
        {
          op: "shopify_metafields_or_product_update",
          shopifyProductId,
          productTitle: name,
          vertical,
          attempts: err?._retryAttempts ?? 1,
          ...detail,
        },
        shopifyWriteEmailSentFor
      );
      webflowLog("error", {
        event: "sync_product.shopify_write_failed_continue",
        shopifyProductId,
        productTitle: name,
        vertical,
        message: err?.message ?? String(err),
        status: err?.response?.status ?? null,
        url: err?.config?.url ?? null,
        method: err?.config?.method ?? null,
      });
    }
  }

  // RULE: Only touch Webflow when (1) item removed from Shopify, or (2) item changed in Shopify from previous run.
  // Otherwise we do not call Webflow at all. When we do go to Webflow we retrieve the item, compare to what we'd send, and only update if there is a difference.
  const previousHash = cacheEntry?.hash || null;
  const hashUnchanged = previousHash && JSON.stringify(currentHash) === JSON.stringify(previousHash);
  const newlySoldCheck = shouldMarkSoldTransition(previousQty, qty);
  const shopifyQtySoldBlocksEarlySkip = shopifyQtySaysSold(qty);
  if (cacheEntry?.webflowId && hashUnchanged && !newlySoldCheck && !shopifyQtySoldBlocksEarlySkip) {
    // Verify cached item still exists in this vertical (fixes stale cache when item was archived or ID was wrong vertical)
    let cachedExists = false;
    let cachedFurnitureProduct = null;
    let cachedLuxuryItem = null;
    if (vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
      cachedFurnitureProduct = await getWebflowEcommerceProductById(config.siteId, cacheEntry.webflowId, config.token);
      cachedExists = cachedFurnitureProduct != null && !cachedFurnitureProduct.isArchived;
    } else if (vertical === "furniture" && furnitureUsesCmsProducts(config)) {
      cachedFurnitureProduct = await getWebflowItemById(cacheEntry.webflowId, config);
      cachedExists = cachedFurnitureProduct != null;
    } else if (vertical === "luxury" && config?.collectionId) {
      cachedLuxuryItem = await getWebflowItemById(cacheEntry.webflowId, config);
      cachedExists = cachedLuxuryItem != null;
    }
    if (!cachedExists) {
      webflowLog("info", {
        event: "sync_product.cache_stale",
        shopifyProductId,
        productTitle: name,
        webflowId: cacheEntry.webflowId,
        vertical,
        reason: "item_not_found_or_archived",
      });
      delete cache[shopifyProductId];
      // fall through to normal lookup/create
    } else {
      if (
        vertical === "furniture" &&
        cachedFurnitureProduct &&
        furnitureUsesEcommerceApi(config) &&
        furnitureEcommerceNeedsImageRepairFromShopify(product, cachedFurnitureProduct)
      ) {
        webflowLog("info", {
          event: "sync_product.skip_early.repair_missing_images",
          shopifyProductId,
          productTitle: name,
          webflowId: cacheEntry.webflowId,
          message: "Shopify has images but Webflow SKU has none; forcing SKU sync",
        });
        await syncFurnitureEcommerceSku(product, cachedFurnitureProduct.id, config);
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: cacheEntry.webflowId,
          lastQty: qty,
          vertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: cacheEntry.webflowId, vertical });
        return { operation: "update", id: cacheEntry.webflowId };
      }
      if (
        vertical === "furniture" &&
        cachedFurnitureProduct &&
        furnitureUsesCmsProducts(config) &&
        (await furnitureCmsNeedsSkuImageRepairFromShopify(product, cachedFurnitureProduct, config))
      ) {
        webflowLog("info", {
          event: "sync_product.skip_early.repair_missing_images",
          shopifyProductId,
          productTitle: name,
          webflowId: cacheEntry.webflowId,
          message: "Shopify has images but Furniture CMS SKU has none; forcing SKU sync",
        });
        await syncFurnitureSku(product, cachedFurnitureProduct.id, config);
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: cacheEntry.webflowId,
          lastQty: qty,
          vertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: cacheEntry.webflowId, vertical });
        return { operation: "update", id: cacheEntry.webflowId };
      }
      if (
        vertical === "luxury" &&
        cachedLuxuryItem &&
        luxuryCmsNeedsImageRepairFromShopify(product, cachedLuxuryItem, { forceImages })
      ) {
        webflowLog("info", {
          event: "sync_product.skip_early.repair_missing_images",
          shopifyProductId,
          productTitle: name,
          webflowId: cacheEntry.webflowId,
          shopifyImageCount: (product.images || []).filter((i) => i?.src && String(i.src).trim()).length,
          webflowImageCount: luxuryCmsImageSlotCount(cachedLuxuryItem),
          forceImages,
          message: "Luxury CMS image slots missing/extra vs Shopify; patching images",
        });
        await patchLuxuryCmsImagesFromShopify(product, cachedLuxuryItem, config, {
          bustCache: forceImages,
        });
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: cacheEntry.webflowId,
          lastQty: qty,
          vertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: cacheEntry.webflowId, vertical });
        return { operation: "update", id: cacheEntry.webflowId };
      }
      webflowLog("info", { event: "sync_product.skip_early_no_webflow", shopifyProductId, productTitle: name, webflowId: cacheEntry.webflowId, reason: "shopify_unchanged" });
      cache[shopifyProductId] = {
        hash: currentHash,
        contentHash: currentContentHash,
        webflowId: cacheEntry.webflowId,
        lastQty: qty,
        vertical,
        ...cacheSyncMeta(product, cacheEntry, qty),
      };
      webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "skip", webflowId: cacheEntry.webflowId, vertical });
      return { operation: "skip", id: cacheEntry.webflowId };
    }
  }

  webflowLog("info", {
    event: "sync_product.entry",
    shopifyProductId,
    productTitle: name,
    vertical,
    cacheWebflowId: cacheEntry?.webflowId ?? null,
    previousQty,
    currentQty: qty,
    department: shopifyDepartment,
    category,
    categoryChild: shopifyCategoryValue,
    soldNow,
    shopifyStatus: product?.status || null,
    imageCount: Array.isArray(product?.images) ? product.images.filter((i) => i?.src).length : 0,
    shopifyUrl,
    slug,
    ...(vertical === "furniture" && { dimensionsStatus }),
  });

  // Retrieve from Webflow only when we might need to update (hash changed or no cache). Then compare; only PATCH if different.
  let existing = null;
  if (vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
    if (cacheEntry?.webflowId) {
      webflowLog("info", { event: "sync_product.try_cache", shopifyProductId, cacheWebflowId: cacheEntry.webflowId, target: "ecommerce" });
      existing = await getWebflowEcommerceProductById(config.siteId, cacheEntry.webflowId, config.token);
      if (!existing) webflowLog("info", { event: "sync_product.cache_miss", shopifyProductId, reason: "ecommerce_not_found" });
    }
    if (!existing) {
      existing = await findExistingWebflowEcommerceProduct(shopifyProductId, slug, config, name);
    }
  } else {
    if (cacheEntry?.webflowId) {
      webflowLog("info", { event: "sync_product.try_cache", shopifyProductId, cacheWebflowId: cacheEntry.webflowId, target: "cms" });
      existing = await getWebflowItemById(cacheEntry.webflowId, config);
      if (!existing) webflowLog("info", { event: "sync_product.cache_miss", shopifyProductId, reason: "cms_not_found" });
    }
    if (!existing) {
      existing = await findExistingWebflowItem(shopifyProductId, shopifyUrl, slug, config);
    }
  }

  // RULE: If an item exists in Webflow with this Shopify product ID anywhere, never create a new one.
  // Final lookup by Shopify ID across both verticals so we never duplicate (e.g. cache/slug mismatch).
  if (!existing) {
    const inFurniture = furnitureProductIndex?.byShopifyId?.get(String(shopifyProductId));
    const inLuxury = luxuryItemIndex?.byShopifyId?.get(String(shopifyProductId));
    if (vertical === "furniture" && inFurniture) {
      existing = inFurniture;
      webflowLog("info", { event: "sync_product.found_by_shopify_id", shopifyProductId, productTitle: name, webflowId: existing.id, vertical, source: "furniture_index" });
    } else if (vertical === "luxury" && inLuxury) {
      existing = inLuxury;
      webflowLog("info", { event: "sync_product.found_by_shopify_id", shopifyProductId, productTitle: name, webflowId: existing.id, vertical, source: "luxury_index" });
    }
  }

  if (existing) {
    const indexedDupes = indexedItemsForShopifyId(
      vertical === "luxury" ? luxuryItemIndex : furnitureProductIndex,
      shopifyProductId
    );
    if (indexedDupes.length > 1) {
      const healed = await collapseDuplicateItemsForShopifyProduct({
        config,
        vertical,
        shopifyProductId,
        preferredName: name,
        forceScan: false,
        dryRun: false,
      });
      if (healed.kept && healed.kept !== existing.id) {
        const reloaded =
          vertical === "furniture" && furnitureUsesEcommerceApi(config)
            ? await getWebflowEcommerceProductById(config.siteId, healed.kept, config.token)
            : await getWebflowItemById(healed.kept, config);
        if (reloaded) existing = reloaded;
      }
    }
    webflowLog("info", { event: "sync_product.linked", shopifyProductId, productTitle: name, webflowId: existing.id });

    if (createOnly) {
      cache[shopifyProductId] = cacheEntryAfterCreateOnlySkip(
        product,
        cacheEntry,
        currentHash,
        currentContentHash,
        shopifyProductId,
        existing.id,
        vertical,
        qty
      );
      webflowLog("info", {
        event: "sync_product.create_only.skip_existing",
        shopifyProductId,
        productTitle: name,
        webflowId: existing.id,
        vertical,
        message: "createOnly: item already in Webflow; no PATCH",
      });
      return { operation: "skip", id: existing.id };
    }

    if (vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
      if (!Object.prototype.hasOwnProperty.call(existing, "isArchived")) {
        const live = await getWebflowEcommerceProductById(config.siteId, existing.id, config.token);
        if (live) existing = live;
      }
      if (existing.isArchived === true) {
        const luxuryHit = luxuryItemIndex?.byShopifyId?.get(String(shopifyProductId));
        if (
          options.forceReclassify === true &&
          luxuryHit?.id &&
          !getManualEcommerceVerticalLock(product)
        ) {
          webflowLog("info", {
            event: "sync_product.archived_furniture_redirect_luxury",
            shopifyProductId,
            productTitle: name,
            furnitureWebflowId: existing.id,
            luxuryWebflowId: luxuryHit.id,
            message: "Furniture copy archived; forceReclassify linking cache to Luxury CMS",
          });
          existing = luxuryHit;
          vertical = "luxury";
          detectedVertical = "luxury";
          config = getWebflowConfig("luxury");
        } else {
          const { existing: reactivated, reactivated: didUnarchive } = await reactivateArchivedFurnitureIfNeeded({
            config,
            existing,
            shopifyProductId,
            productTitle: name,
            qty,
          });
          if (!didUnarchive) {
            cache[shopifyProductId] = {
              hash: currentHash,
              contentHash: currentContentHash,
              webflowId: existing.id,
              lastQty: qty,
              vertical,
              ...cacheSyncMeta(product, cacheEntry, qty),
            };
            webflowLog("info", {
              event: "sync_product.skip_archived_furniture",
              shopifyProductId,
              productTitle: name,
              webflowId: existing.id,
              message: "Listing archived; skipping mark-sold and product updates",
            });
            return { operation: "skip", id: existing.id };
          }
          existing = reactivated;
        }
      }
    }

    const repairSold = needsWebflowSoldRepair(existing, vertical, qty);
    const repairNoLongerAvailable = needsNoLongerAvailableRepair(existing, vertical, qty);
    const mustMarkSold =
      shouldMarkSoldTransition(previousQty, qty) || repairSold || repairNoLongerAvailable;

    if (mustMarkSold) {
      const fromQtyDrop =
        !repairSold &&
        !repairNoLongerAvailable &&
        previousQty != null &&
        Number(previousQty) > 0 &&
        shopifyQtySaysSold(qty);
      webflowLog("info", {
        event: repairSold || repairNoLongerAvailable ? "sync_product.repair_sold" : "sync_product.newly_sold",
        shopifyProductId,
        productTitle: name,
        webflowId: existing.id,
        vertical,
        previousQty,
        currentQty: qty,
        ...(fromQtyDrop ? { reason: "inventory_1_to_0_or_in_stock_to_sold" } : {}),
      });
      await markAsSold(existing, vertical, config);
      cache[shopifyProductId] = {
        hash: currentHash,
        contentHash: currentContentHash,
        webflowId: existing.id,
        lastQty: qty,
        vertical,
        ...cacheSyncMeta(product, cacheEntry, qty),
      };
      webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "sold", webflowId: existing.id, vertical });
      return { operation: "sold", id: existing.id };
    }

    const previousHash = cacheEntry?.hash || null;
    const changed =
      !previousHash ||
      JSON.stringify(currentHash) !== JSON.stringify(previousHash);

    if (changed) {
      const fieldData = buildWebflowFieldData({
        vertical,
        name,
        brand,
        price,
        description,
        shopifyProductId,
        shopifyUrl,
        shopifySlug: slug,
        productType: product.product_type,
        category,
        featuredImage,
        gallery,
        showOnWebflow,
        soldNow,
        dimensions,
        dimensionsStatus,
        existingSlug: existing.fieldData?.slug,
        newSlug: slug,
        existingFieldData: existing.fieldData || null,
      });
      const existingFD = existing.fieldData || {};
      if (fieldDataEffectivelyEqual(fieldData, existingFD)) {
        if (vertical === "furniture" && furnitureUsesEcommerceApi(config) && furnitureEcommerceNeedsImageRepairFromShopify(product, existing)) {
          webflowLog("info", {
            event: "sync_product.skip_webflow_unchanged.repair_missing_images",
            shopifyProductId,
            productTitle: name,
            webflowId: existing.id,
            message: "Product fieldData matches but Webflow SKU has no images; forcing SKU sync",
          });
          await syncFurnitureEcommerceSku(product, existing.id, config);
          cache[shopifyProductId] = {
            hash: currentHash,
            contentHash: currentContentHash,
            webflowId: existing.id,
            lastQty: qty,
            vertical,
            ...cacheSyncMeta(product, cacheEntry, qty),
          };
          webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: existing.id, vertical });
          return { operation: "update", id: existing.id };
        }
        if (
          vertical === "furniture" &&
          furnitureUsesCmsProducts(config) &&
          (await furnitureCmsNeedsSkuImageRepairFromShopify(product, existing, config))
        ) {
          webflowLog("info", {
            event: "sync_product.skip_webflow_unchanged.repair_missing_images",
            shopifyProductId,
            productTitle: name,
            webflowId: existing.id,
            message: "Product fieldData matches but Furniture CMS SKU has no images; forcing SKU sync",
          });
          await syncFurnitureSku(product, existing.id, config);
          cache[shopifyProductId] = {
            hash: currentHash,
            contentHash: currentContentHash,
            webflowId: existing.id,
            lastQty: qty,
            vertical,
            ...cacheSyncMeta(product, cacheEntry, qty),
          };
          webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: existing.id, vertical });
          return { operation: "update", id: existing.id };
        }
        if (
          vertical === "luxury" &&
          config?.collectionId &&
          luxuryCmsNeedsImageRepairFromShopify(product, existing, { forceImages })
        ) {
          webflowLog("info", {
            event: "sync_product.skip_webflow_unchanged.repair_missing_images",
            shopifyProductId,
            productTitle: name,
            webflowId: existing.id,
            shopifyImageCount: (product.images || []).filter((i) => i?.src && String(i.src).trim()).length,
            webflowImageCount: luxuryCmsImageSlotCount(existing),
            forceImages,
            message: "CMS text matches but image slots missing/extra vs Shopify; patching images",
          });
          await patchLuxuryCmsImagesFromShopify(product, existing, config, {
            bustCache: forceImages,
          });
          cache[shopifyProductId] = {
            hash: currentHash,
            contentHash: currentContentHash,
            webflowId: existing.id,
            lastQty: qty,
            vertical,
            ...cacheSyncMeta(product, cacheEntry, qty),
          };
          webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: existing.id, vertical });
          return { operation: "update", id: existing.id };
        }
        // Price/compare-at/images live on the ecommerce SKU, not product fieldData.
        if (vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
          webflowLog("info", {
            event: "sync_product.skip_webflow_unchanged.sync_ecommerce_sku",
            shopifyProductId,
            productTitle: name,
            webflowId: existing.id,
            message: "Product fieldData matches but Shopify snapshot changed; syncing SKU (price/markdown/images)",
          });
          const skuPricing = await syncFurnitureEcommerceSku(product, existing.id, config);
          if (!soldNow) {
            try {
              await syncGoogleMerchantFurnitureFromShopifyProduct(
                product,
                "in stock",
                "furniture_sku_only_update",
                cache,
                skuPricing || null
              );
            } catch (err) {
              webflowLog("error", {
                event: "google_merchant.sync_unhandled_error",
                reason: "furniture_sku_only_update",
                shopifyProductId,
                message: err?.message || String(err),
                status: err?.response?.status ?? null,
              });
            }
          } else {
            webflowLog("info", {
              event: "google_merchant.skipped_sold",
              reason: "furniture_sku_only_update",
              shopifyProductId,
            });
          }
          cache[shopifyProductId] = {
            hash: currentHash,
            contentHash: currentContentHash,
            webflowId: existing.id,
            lastQty: qty,
            vertical,
            ...cacheSyncMeta(product, cacheEntry, qty),
          };
          webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "update_sku", webflowId: existing.id, vertical });
          return { operation: "update", id: existing.id };
        }
        webflowLog("info", { event: "sync_product.skip_webflow_unchanged", shopifyProductId, productTitle: name, webflowId: existing.id, message: "Retrieved from Webflow; same as Shopify would send; not touching" });
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: existing.id,
          lastQty: qty,
          vertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "skip", webflowId: existing.id, vertical });
        return { operation: "skip", id: existing.id };
      }
      webflowLog("info", { event: "sync_product.updating", shopifyProductId, productTitle: name, webflowId: existing.id, reason: "shopify_changed_and_webflow_differs" });
      if (vertical === "furniture" && furnitureUsesEcommerceApi(config)) {
        await updateWebflowEcommerceProduct(config.siteId, existing.id, fieldData, config.token, existing);
        const skuPricing = await syncFurnitureEcommerceSku(product, existing.id, config);
        try {
          await syncGoogleMerchantFurnitureFromShopifyProduct(
            product,
            "in stock",
            "furniture_update",
            cache,
            skuPricing || null
          );
        } catch (err) {
          webflowLog("error", {
            event: "google_merchant.sync_unhandled_error",
            reason: "furniture_update",
            shopifyProductId,
            message: err?.message || String(err),
            status: err?.response?.status ?? null,
          });
        }
      } else if (vertical === "luxury") {
        // Use image-safe PATCH — raw axios 400s on Shopify CDN import kill the whole sync
        // even when the Handbags row already exists and is live.
        await patchLuxuryCmsItemFieldData(config, existing.id, fieldData, { existing });
      } else {
        await axios.patch(
          `https://api.webflow.com/v2/collections/${config.collectionId}/items/${existing.id}`,
          { fieldData },
          {
            headers: {
              Authorization: `Bearer ${config.token}`,
              "Content-Type": "application/json",
            },
          }
        );
        if (vertical === "furniture" && furnitureUsesCmsProducts(config)) {
          await syncFurnitureSku(product, existing.id, config);
          await syncGoogleMerchantFurnitureFromShopifyProduct(
            product,
            soldNow ? "out of stock" : "in stock",
            "furniture_update",
            cache
          );
        }
      }
      cache[shopifyProductId] = {
        hash: currentHash,
        contentHash: currentContentHash,
        webflowId: existing.id,
        lastQty: qty,
        vertical,
        ...cacheSyncMeta(product, cacheEntry, qty),
      };
      webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "update", webflowId: existing.id, vertical });
      return { operation: "update", id: existing.id };
    }

    if (!changed && WEBFLOW_STRICT_NOOP_UPDATES) {
      webflowLog("info", {
        event: "sync_product.skip_no_changes_no_touch",
        shopifyProductId,
        productTitle: name,
        webflowId: existing.id,
        vertical,
        message: "No Shopify changes and strict no-op mode enabled; skipping image/sync repair touches",
      });
      cache[shopifyProductId] = {
        hash: currentHash,
        contentHash: currentContentHash,
        webflowId: existing.id,
        lastQty: qty,
        vertical,
        ...cacheSyncMeta(product, cacheEntry, qty),
      };
      webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "skip", webflowId: existing.id, vertical });
      return { operation: "skip", id: existing.id };
    }

    if (!changed && vertical === "furniture" && furnitureUsesEcommerceApi(config) && furnitureEcommerceNeedsImageRepairFromShopify(product, existing)) {
      webflowLog("info", {
        event: "sync_product.skip_no_changes.repair_missing_images",
        shopifyProductId,
        productTitle: name,
        webflowId: existing.id,
        message: "Shopify snapshot unchanged but Webflow SKU has no images; forcing SKU sync",
      });
      await syncFurnitureEcommerceSku(product, existing.id, config);
      cache[shopifyProductId] = {
        hash: currentHash,
        contentHash: currentContentHash,
        webflowId: existing.id,
        lastQty: qty,
        vertical,
        ...cacheSyncMeta(product, cacheEntry, qty),
      };
      webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: existing.id, vertical });
      return { operation: "update", id: existing.id };
    }
    if (
      !changed &&
      vertical === "furniture" &&
      furnitureUsesCmsProducts(config) &&
      (await furnitureCmsNeedsSkuImageRepairFromShopify(product, existing, config))
    ) {
      webflowLog("info", {
        event: "sync_product.skip_no_changes.repair_missing_images",
        shopifyProductId,
        productTitle: name,
        webflowId: existing.id,
        message: "Shopify snapshot unchanged but Furniture CMS SKU has no images; forcing SKU sync",
      });
      await syncFurnitureSku(product, existing.id, config);
      cache[shopifyProductId] = {
        hash: currentHash,
        contentHash: currentContentHash,
        webflowId: existing.id,
        lastQty: qty,
        vertical,
        ...cacheSyncMeta(product, cacheEntry, qty),
      };
      webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: existing.id, vertical });
      return { operation: "update", id: existing.id };
    }
    if (
      !changed &&
      vertical === "luxury" &&
      config?.collectionId &&
      luxuryCmsNeedsImageRepairFromShopify(product, existing, { forceImages })
    ) {
      webflowLog("info", {
        event: "sync_product.skip_no_changes.repair_missing_images",
        shopifyProductId,
        productTitle: name,
        webflowId: existing.id,
        shopifyImageCount: (product.images || []).filter((i) => i?.src && String(i.src).trim()).length,
        webflowImageCount: luxuryCmsImageSlotCount(existing),
        forceImages,
        message: "Shopify snapshot unchanged but Luxury CMS image slots missing/extra; patching images",
      });
      await patchLuxuryCmsImagesFromShopify(product, existing, config, {
        bustCache: forceImages,
      });
      cache[shopifyProductId] = {
        hash: currentHash,
        contentHash: currentContentHash,
        webflowId: existing.id,
        lastQty: qty,
        vertical,
        ...cacheSyncMeta(product, cacheEntry, qty),
      };
      webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "repair_images", webflowId: existing.id, vertical });
      return { operation: "update", id: existing.id };
    }

    webflowLog("info", { event: "sync_product.skip_no_changes", shopifyProductId, productTitle: name, webflowId: existing.id });
    cache[shopifyProductId] = {
      hash: currentHash,
      contentHash: currentContentHash,
      webflowId: existing.id,
      lastQty: qty,
      vertical,
      ...cacheSyncMeta(product, cacheEntry, qty),
    };
    webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "skip", webflowId: existing.id, vertical });
    return { operation: "skip", id: existing.id };
  }

  // Create when no existing item found — either no cache, or cache pointed to deleted Webflow item
  if (!existing) {
    // Don't recreate sold items (qty 0). If you deleted them from Webflow, we won't push them back.
    // forceReclassify + luxury: allow CMS create (Recently Sold) so recovery syncs can fix deleted/stuck listings.
    const allowLuxurySoldCreate = soldNow && options.forceReclassify === true && vertical === "luxury";
    if (soldNow && !allowLuxurySoldCreate) {
      if (vertical === "furniture") {
        await syncGoogleMerchantFurnitureFromShopifyProduct(product, "out of stock", "skip_create_sold", cache);
      }
      // Write cache so next run skips LLM for this already-classified sold item.
      cache[shopifyProductId] = {
        hash: currentHash,
        contentHash: currentContentHash,
        webflowId: null,
        lastQty: 0,
        vertical,
        ...soldMarkedAtPayload(cacheEntry, 0),
      };
      webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "skip_sold", webflowId: null, vertical });
      webflowLog("info", {
        event: "sync_product.skip_create_sold",
        shopifyProductId,
        productTitle: name,
        reason: "qty 0 — not recreating deleted sold items",
      });
      return { operation: "skip", id: null };
    }
    if (allowLuxurySoldCreate) {
      webflowLog("info", {
        event: "sync_product.create_sold_luxury_force",
        shopifyProductId,
        productTitle: name,
        message: "qty 0 but forceReclassify luxury — creating/updating CMS (Recently Sold)",
      });
    }

    webflowLog("info", {
      event: "sync_product.create_path",
      shopifyProductId,
      productTitle: name,
      message: cacheEntry ? "CACHE MISS (Webflow item deleted) → Creating new" : "NO CACHE + NO MATCH → Creating new Webflow item",
    });

    // RULE: Never create if an item with this Shopify product ID already exists in the TARGET vertical. Update the existing one; only PATCH if something changed.
    const guardFurnitureCfg = getWebflowConfig("furniture");
    const guardLuxuryCfg = getWebflowConfig("luxury");
    let alreadyInFurniture = furnitureProductIndex?.byShopifyId?.get(String(shopifyProductId)) ?? null;
    let alreadyInLuxury = luxuryItemIndex?.byShopifyId?.get(String(shopifyProductId)) ?? null;
    if (!alreadyInFurniture && guardFurnitureCfg?.token) {
      alreadyInFurniture = await findExistingFurnitureItem(
        shopifyProductId,
        shopifyUrl,
        slug,
        guardFurnitureCfg,
        name,
        { scanByShopifyId: true }
      );
    }
    if (!alreadyInLuxury && guardLuxuryCfg?.collectionId && guardLuxuryCfg?.token) {
      alreadyInLuxury = await findExistingWebflowItem(shopifyProductId, shopifyUrl, slug, guardLuxuryCfg, {
        scanByShopifyId: true,
      });
    }
    const existingFromGuard = (detectedVertical === "furniture" && alreadyInFurniture) ? alreadyInFurniture : (detectedVertical === "luxury" && alreadyInLuxury) ? alreadyInLuxury : null;
    if (existingFromGuard) {
      if (createOnly) {
        cache[shopifyProductId] = cacheEntryAfterCreateOnlySkip(
          product,
          cacheEntry,
          currentHash,
          currentContentHash,
          shopifyProductId,
          existingFromGuard.id,
          detectedVertical,
          qty
        );
        webflowLog("info", {
          event: "sync_product.create_only.skip_existing",
          shopifyProductId,
          productTitle: name,
          webflowId: existingFromGuard.id,
          vertical: detectedVertical,
          source: "create_guard",
          message: "createOnly: item already in Webflow; no create or PATCH",
        });
        return { operation: "skip", id: existingFromGuard.id };
      }
      webflowLog("info", {
        event: "sync_product.found_existing_by_shopify_id",
        shopifyProductId,
        productTitle: name,
        webflowId: existingFromGuard.id,
        vertical: detectedVertical,
        message: "Item already exists; updating instead of creating. Will only PATCH if data differs.",
      });
      const guardConfig = getWebflowConfig(detectedVertical);
      let guardExisting = existingFromGuard;
      const guardDupes = indexedItemsForShopifyId(
        detectedVertical === "luxury" ? luxuryItemIndex : furnitureProductIndex,
        shopifyProductId
      );
      if (guardDupes.length > 1) {
        const healed = await collapseDuplicateItemsForShopifyProduct({
          config: guardConfig,
          vertical: detectedVertical,
          shopifyProductId,
          preferredName: name,
          forceScan: false,
          dryRun: false,
        });
        if (healed.kept && healed.kept !== guardExisting.id) {
          const reloaded =
            detectedVertical === "furniture" && furnitureUsesEcommerceApi(guardConfig)
              ? await getWebflowEcommerceProductById(guardConfig.siteId, healed.kept, guardConfig.token)
              : await getWebflowItemById(healed.kept, guardConfig);
          if (reloaded) guardExisting = reloaded;
        }
      }
      if (detectedVertical === "furniture" && furnitureUsesEcommerceApi(guardConfig)) {
        if (!Object.prototype.hasOwnProperty.call(guardExisting, "isArchived")) {
          const live = await getWebflowEcommerceProductById(guardConfig.siteId, guardExisting.id, guardConfig.token);
          if (live) guardExisting = live;
        }
        if (guardExisting.isArchived === true) {
          cache[shopifyProductId] = {
            hash: currentHash,
            contentHash: currentContentHash,
            webflowId: guardExisting.id,
            lastQty: qty,
            vertical: detectedVertical,
            ...cacheSyncMeta(product, cacheEntry, qty),
          };
          webflowLog("info", {
            event: "sync_product.skip_create_guard_archived",
            shopifyProductId,
            productTitle: name,
            webflowId: guardExisting.id,
            message: "Furniture listing is archived; no create-guard PATCH",
          });
          return { operation: "skip", id: guardExisting.id };
        }
      }
      const guardRepair = needsWebflowSoldRepair(guardExisting, detectedVertical, qty);
      const guardNoLongerAvailableRepair = needsNoLongerAvailableRepair(guardExisting, detectedVertical, qty);
      const guardMustSold = shouldMarkSoldTransition(previousQty, qty) || guardRepair || guardNoLongerAvailableRepair;
      if (guardMustSold) {
        const fromQtyDrop =
          !guardRepair &&
          !guardNoLongerAvailableRepair &&
          previousQty != null &&
          Number(previousQty) > 0 &&
          shopifyQtySaysSold(qty);
        webflowLog("info", {
          event: guardRepair || guardNoLongerAvailableRepair ? "sync_product.repair_sold" : "sync_product.newly_sold",
          shopifyProductId,
          productTitle: name,
          webflowId: guardExisting.id,
          vertical: detectedVertical,
          source: "create_guard",
          previousQty,
          currentQty: qty,
          ...(fromQtyDrop ? { reason: "inventory_1_to_0_or_in_stock_to_sold" } : {}),
        });
        await markAsSold(guardExisting, detectedVertical, guardConfig);
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: guardExisting.id,
          lastQty: qty,
          vertical: detectedVertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "sold", webflowId: guardExisting.id, vertical: detectedVertical });
        return { operation: "sold", id: guardExisting.id };
      }
      const fieldData = buildWebflowFieldData({
        vertical: detectedVertical,
        name,
        brand,
        price,
        description,
        shopifyProductId,
        shopifyUrl,
        shopifySlug: slug,
        productType: product.product_type,
        category,
        featuredImage,
        gallery,
        showOnWebflow,
        soldNow,
        dimensions,
        dimensionsStatus,
        existingSlug: guardExisting.fieldData?.slug,
        newSlug: slug,
        existingFieldData: guardExisting.fieldData || null,
      });
      const existingFD = guardExisting.fieldData || {};
      if (fieldDataEffectivelyEqual(fieldData, existingFD)) {
        webflowLog("info", { event: "sync_product.skip_webflow_unchanged", shopifyProductId, productTitle: name, webflowId: guardExisting.id, message: "Existing item matches; not touching" });
        cache[shopifyProductId] = {
          hash: currentHash,
          contentHash: currentContentHash,
          webflowId: guardExisting.id,
          lastQty: qty,
          vertical: detectedVertical,
          ...cacheSyncMeta(product, cacheEntry, qty),
        };
        webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "skip", webflowId: guardExisting.id, vertical: detectedVertical });
        return { operation: "skip", id: guardExisting.id };
      }
      webflowLog("info", { event: "sync_product.updating", shopifyProductId, productTitle: name, webflowId: guardExisting.id, reason: "shopify_changed_and_webflow_differs" });
      let guardSkuPricing = null;
      if (detectedVertical === "furniture" && furnitureUsesEcommerceApi(guardConfig)) {
        await updateWebflowEcommerceProduct(guardConfig.siteId, guardExisting.id, fieldData, guardConfig.token, guardExisting);
        guardSkuPricing = await syncFurnitureEcommerceSku(product, guardExisting.id, guardConfig);
      } else if (detectedVertical === "luxury") {
        await patchLuxuryCmsItemFieldData(guardConfig, guardExisting.id, fieldData, { existing: guardExisting });
      } else {
        await axios.patch(
          `https://api.webflow.com/v2/collections/${guardConfig.collectionId}/items/${guardExisting.id}`,
          { fieldData },
          {
            headers: {
              Authorization: `Bearer ${guardConfig.token}`,
              "Content-Type": "application/json",
            },
          }
        );
        if (detectedVertical === "furniture" && furnitureUsesCmsProducts(guardConfig)) {
          await syncFurnitureSku(product, guardExisting.id, guardConfig);
        }
      }
      cache[shopifyProductId] = {
        hash: currentHash,
        contentHash: currentContentHash,
        webflowId: guardExisting.id,
        lastQty: qty,
        vertical: detectedVertical,
        ...cacheSyncMeta(product, cacheEntry, qty),
      };
      if (detectedVertical === "furniture") {
        await syncGoogleMerchantFurnitureFromShopifyProduct(
          product,
          "in stock",
          "furniture_guard_update",
          cache,
          guardSkuPricing || null
        );
      }
      webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "update", webflowId: guardExisting.id, vertical: detectedVertical });
      return { operation: "update", id: guardExisting.id };
    }

    // Sweep: if we're creating in Furniture, remove from Luxury so we never have the same Shopify ID in both.
    if (detectedVertical === "furniture" && alreadyInLuxury) {
      const luxuryConfig = getWebflowConfig("luxury");
      if (luxuryConfig?.collectionId && luxuryConfig?.token) {
        try {
          await deleteWebflowCollectionItem(luxuryConfig.collectionId, alreadyInLuxury.id, luxuryConfig.token);
          webflowLog("info", { event: "sweep.removed_from_luxury", shopifyProductId, webflowId: alreadyInLuxury.id, productTitle: name });
          // Always email handbags → furniture (vice versa of the LG move alert).
          await sendDuplicatePlacementEmail(
            {
              productTitle: name,
              shopifyProductId,
              previousVertical: "luxury",
              detectedVertical: "furniture",
              webflowItemIdRemoved: alreadyInLuxury.id,
              sweep: true,
            },
            duplicateEmailSentFor
          );
        } catch (err) {
          webflowLog("error", { event: "sweep.remove_luxury_failed", shopifyProductId, webflowId: alreadyInLuxury.id, message: err.message });
        }
      }
    }

    // Sweep: if we're creating in Luxury, remove stray Furniture copy (including after manual LG tag).
    if (detectedVertical === "luxury") {
      const furnitureConfig = getWebflowConfig("furniture");
      const manualLock = getManualEcommerceVerticalLock(product);
      if (furnitureConfig?.token) {
        const existingInFurniture = await findExistingFurnitureItem(shopifyProductId, shopifyUrl, slug, furnitureConfig, name);
        if (existingInFurniture) {
          if (
            refuseFurnitureToLuxuryKeywordMove(product, {
              previousVertical: "furniture",
              detectedVertical: "luxury",
            })
          ) {
            webflowLog("warn", {
              event: "sweep.blocked_furniture_to_luxury_keyword",
              shopifyProductId,
              webflowId: existingInFurniture.id,
              productTitle: name,
              message:
                "Keeping Furniture Webflow copy — Luxury was a keyword guess without LG tag (Intake vertical is truth)",
            });
            detectedVertical = "furniture";
            vertical = "furniture";
          } else {
          let alreadyArchived = false;
          if (furnitureUsesEcommerceApi(furnitureConfig)) {
            const full = await getWebflowEcommerceProductById(furnitureConfig.siteId, existingInFurniture.id, furnitureConfig.token);
            alreadyArchived = full?.isArchived === true;
          }
          if (alreadyArchived) {
            webflowLog("info", { event: "sweep.skipped_already_archived", shopifyProductId, webflowId: existingInFurniture.id });
          } else {
            webflowLog("info", {
              event: "sweep.found_in_furniture",
              shopifyProductId,
              webflowId: existingInFurniture.id,
              productTitle: name,
              message: "Archiving from Furniture before creating in Luxury",
              manualTag: manualLock?.tag ?? null,
            });
            try {
              await removeFurnitureWebflowItem(furnitureConfig, existingInFurniture.id);
              webflowLog("info", { event: "sweep.removed_from_furniture", shopifyProductId, webflowId: existingInFurniture.id });
              // Email only when LG tag authorized the move.
              await sendDuplicatePlacementEmail(
                {
                  productTitle: name,
                  shopifyProductId,
                  previousVertical: "furniture",
                  detectedVertical: "luxury",
                  webflowItemIdRemoved: existingInFurniture.id,
                  sweep: true,
                },
                duplicateEmailSentFor
              );
            } catch (err) {
              webflowLog("error", { event: "sweep.remove_furniture_failed", shopifyProductId, webflowId: existingInFurniture.id, message: err.message });
            }
          }
          }
        }
      }
    }

    const createConfig = getWebflowConfig(detectedVertical);
    const productFieldData = buildWebflowFieldData({
      vertical: detectedVertical,
      name,
      brand,
      price,
      description,
      shopifyProductId,
      shopifyUrl,
      shopifySlug: slug,
      productType: product.product_type,
      category,
      featuredImage,
      gallery,
      showOnWebflow,
      soldNow,
      dimensions,
      dimensionsStatus,
      existingSlug: null,
      newSlug: slug,
      existingFieldData: null,
    });

    let newId;

    if (detectedVertical === "furniture" && furnitureUsesEcommerceApi(createConfig)) {
      const priceCents = price != null && price !== "" ? Math.round(parseFloat(price) * 100) : null;
      const dims = dimensions || getDimensionsFromProduct(product);
      const skuFieldData = {
        name: name ? `${name} - Default` : "Default SKU",
        slug: slug ? `${slug}-default-sku` : `sku-${shopifyProductId}`,
        price: priceCents != null ? { value: priceCents, unit: "USD" } : null,
        ...skuDimensionFields(dims),
        "main-image": featuredImage ? { url: featuredImage } : null,
        "more-images": (gallery || []).slice(0, 10).map((url) => (url ? { url } : null)).filter(Boolean),
      };
      webflowLog("info", { event: "create.ecommerce.start", shopifyProductId, productTitle: name, siteId: createConfig.siteId });
      try {
        const createResp = await createWebflowEcommerceProduct(
          createConfig.siteId,
          productFieldData,
          skuFieldData,
          createConfig.token
        );
        newId = createResp.product?.id;
        if (!newId) throw new Error("No product.id in ecommerce create response");
        webflowLog("info", { event: "create.ecommerce.ok", shopifyProductId, productTitle: name, webflowId: newId });
      } catch (createErr) {
        webflowLog("error", {
          event: "create.ecommerce.failed",
          shopifyProductId,
          productTitle: name,
          message: createErr.message,
          status: createErr.response?.status,
          responseBody: createErr.response?.data,
        });
        if (isWebflowDuplicateSlugError(createErr)) {
          const existingBySlug = await findExistingWebflowEcommerceProduct(
            shopifyProductId,
            slug,
            createConfig,
            name,
            { forceLiveScan: true }
          );
          if (existingBySlug?.id) {
            newId = existingBySlug.id;
            webflowLog("warn", {
              event: "create.ecommerce.slug_collision_recovered",
              shopifyProductId,
              productTitle: name,
              slug,
              recoveredWebflowId: newId,
              message:
                "Create hit duplicate slug; recovered by linking to existing ecommerce product",
            });
          } else {
            throw createErr;
          }
        } else {
          throw createErr;
        }
      }
    } else {
      webflowLog("info", { event: "create.cms.start", shopifyProductId, productTitle: name, collectionId: createConfig.collectionId });
      let lastCreateErr = null;
      for (let attempt = 1; attempt <= 2; attempt++) {
        try {
          const cmsResult = await createOrLinkLuxuryCmsItem({
            config: createConfig,
            productFieldData,
            shopifyProductId,
            shopifyUrl,
            slug,
            productTitle: name,
          });
          newId = cmsResult.id;
          webflowLog("info", {
            event: cmsResult.linked ? "create.cms.ok_linked" : "create.cms.ok",
            shopifyProductId,
            productTitle: name,
            webflowId: newId,
            linked: cmsResult.linked,
            attempt,
          });
          lastCreateErr = null;
          break;
        } catch (createErr) {
          lastCreateErr = createErr;
          webflowLog("error", {
            event: "create.cms.failed",
            shopifyProductId,
            productTitle: name,
            message: createErr.message,
            status: createErr.response?.status,
            responseBody: createErr.response?.data,
            attempt,
          });
          if (attempt < 2) {
            await new Promise((r) => setTimeout(r, 1500));
          }
        }
      }
      if (lastCreateErr) throw lastCreateErr;
    }
    if (detectedVertical === "furniture" && furnitureUsesCmsProducts(createConfig)) {
      await syncFurnitureSku(product, newId, createConfig);
    }
    cache[shopifyProductId] = {
      hash: currentHash,
      contentHash: currentContentHash,
      webflowId: newId,
      lastQty: qty,
      vertical: detectedVertical,
      ...cacheSyncMeta(product, cacheEntry, qty),
    };
    if (detectedVertical === "furniture" && furnitureUsesEcommerceApi(createConfig) && newId) {
      registerFurnitureEcommerceProductInIndex({
        id: newId,
        fieldData: productFieldData,
      });
    } else if (detectedVertical === "luxury" || (detectedVertical === "furniture" && furnitureUsesCmsProducts(createConfig))) {
      registerCmsItemInRunIndex(createConfig, { id: newId, fieldData: productFieldData });
    }
    if (detectedVertical === "furniture") {
      await syncGoogleMerchantFurnitureFromShopifyProduct(product, soldNow ? "out of stock" : "in stock", "furniture_create", cache);
    }
    webflowLog("info", { event: "cache.mutated", shopifyProductId, op: "create", webflowId: newId, vertical: detectedVertical });
    return { operation: "create", id: newId };
  }

  // Should not reach: existing was non-null but we didn't update/skip/sold
  return { operation: "skip", id: null };
}

async function syncSingleProduct(product, cache, options = {}) {
  const id = String(product?.id ?? "").trim();
  const run = () => syncSingleProductCore(product, cache, options);
  try {
    if (!id) return await run();
    return await runSerializedByShopifyProductId(id, run);
  } catch (err) {
    webflowLog("error", {
      event: "sync_product.failed",
      shopifyProductId: id || null,
      productTitle: product?.title ?? null,
      message: err?.message || String(err),
      status: err?.response?.status ?? null,
      responseBody: err?.response?.data ?? null,
    });
    let responseBody = err?.response?.data;
    if (responseBody != null && typeof responseBody !== "string") {
      try {
        responseBody = JSON.stringify(responseBody);
      } catch {
        responseBody = String(responseBody);
      }
    }
    return {
      operation: "failed",
      id: null,
      error: err?.message || String(err),
      status: err?.response?.status ?? null,
      responseBody: responseBody ? String(responseBody).slice(0, 1500) : null,
    };
  }
}

/**
 * One-product sync with the same indexes + cache as sync-all (webhooks: create/update).
 * ACK HTTP before calling; this can take tens of seconds (LLM, Webflow).
 */
async function runWebhookSingleProductSync(shopifyProductId, triggerPath, { skipIntakeImageGate = false } = {}) {
  const id = String(shopifyProductId ?? "").trim();
  if (!id) return;
  // Shopify webhook echoes skip the immediate pass but MUST still align (never dropped).
  const fromShopifyWebhook = /\/webhook\//i.test(String(triggerPath || ""));
  if (fromShopifyWebhook && intakeGalleryBusyForProduct(id)) {
    scheduleDeferredWebhookProductSync(
      id,
      triggerPath,
      INTAKE_GALLERY_SETTLE_MS + INTAKE_GALLERY_FINAL_ALIGN_MS,
      "gallery_in_flight"
    );
    return;
  }
  if (fromShopifyWebhook && isWebhookSyncSuppressed(id)) {
    const remaining = webhookSuppressRemainingMs(id);
    scheduleDeferredWebhookProductSync(
      id,
      triggerPath,
      Math.min(remaining + 300, WEBHOOK_DEFER_MAX_MS),
      "echo_suppress"
    );
    return;
  }
  syncRequestId = crypto.randomUUID().slice(0, 8);
  syncStartTime = Date.now();
  try {
    await loadFurnitureCategoryMap();
    // Reuse warm indexes across webhooks (TTL); coalesce concurrent loads.
    await Promise.all([
      loadLuxuryItemIndex(),
      loadFurnitureProductIndex(),
      loadFurnitureSkuIndex(),
    ]);
    const cache = loadCache();
    const product = await fetchShopifyProductById(id);
    if (!product) {
      const disappeared = await processDisappearedShopifyProduct(id, cache, { trigger: triggerPath });
      saveCache(cache);
      webflowLog("info", {
        event: "shopify.webhook.sync_skip",
        path: triggerPath,
        shopifyProductId: id,
        reason: "product_not_found_or_fetch_failed",
        disappeared,
      });
      return;
    }
    // Webhook product sync publishes. A payload that still says draft is not left draft.
    const published = await publishShopifyProductIfDraft(product, {
      log: (level, data) => webflowLog(level, data),
    });
    if (published?.published) {
      suppressWebhookSyncForProduct(id, INTAKE_WRITE_WEBHOOK_SUPPRESS_MS);
    }
    // Traxia name/SKU → Shopify → Intake: stamp Intake name + traxiaSku + shopifyProductId.
    // Match via External Link / intake-uuid tag / prior shopifyProductId / exact title.
    // probeNotes: note-only Traxia Extra Information edits still reach Intake.
    try {
      if (intakeShopifyImagesConfigured()) {
        await mirrorShopifyProductToIntake(product, {
          log: (level, data) => webflowLog(level, data),
          probeNotes: true,
        });
      }
    } catch (mirrorErr) {
      webflowLog("warn", {
        event: "shopify.intake_mirror.error",
        path: triggerPath,
        shopifyProductId: id,
        message: mirrorErr?.message || String(mirrorErr),
      });
    }
    const duplicateEmailSentFor = new Set();
    const shopifyWriteEmailSentFor = new Set();
    const result = await syncSingleProduct(product, cache, {
      duplicateEmailSentFor,
      shopifyWriteEmailSentFor,
      skipMissingFieldsAlert: true,
      syncTrigger: "webhook",
      fromWebhook: true,
      skipIntakeImageGate: skipIntakeImageGate === true,
    });
    saveCache(cache);
    if (result?.duplicateCorrected && result?.duplicateLog) {
      await sendDuplicatePlacementEmail(result.duplicateLog, duplicateEmailSentFor);
    }
    webflowLog("info", {
      event: "shopify.webhook.sync_done",
      path: triggerPath,
      shopifyProductId: id,
      operation: result?.operation ?? null,
      webflowId: result?.id ?? null,
      ...(result?.duplicateCorrected && { duplicateCorrected: true }),
    });
  } catch (err) {
    webflowLog("error", {
      event: "shopify.webhook.sync_error",
      path: triggerPath,
      shopifyProductId: id,
      message: err.message,
    });
  } finally {
    flushGoogleMerchantPriceState();
    syncRequestId = null;
    syncStartTime = null;
  }
}

/* ======================================================
   COMPARE FIELD DATA — skip PATCH when nothing actually changed
   Avoids touching Webflow (no Modified bump, no unpublished changes).
====================================================== */
function fieldDataEffectivelyEqual(newFD, existingFD) {
  if (!newFD || typeof newFD !== "object") return !existingFD;
  if (!existingFD || typeof existingFD !== "object") return false;
  const strNorm = (v) => (v == null ? "" : String(v).replace(/\s+/g, " ").trim());
  const priceNorm = (v) => {
    if (v == null) return null;
    const num = parseFloat(String(v).replace(/[^0-9.-]/g, ""));
    return Number.isNaN(num) ? String(v) : num;
  };
  for (const key of Object.keys(newFD)) {
    let n = newFD[key];
    let e = existingFD[key];
    if (n === e) continue;
    if (n == null && e == null) continue;
    if (typeof n === "object" && n !== null && typeof e === "object" && e !== null) {
      if (n.url != null && e.url != null && n.url === e.url) continue;
      if (JSON.stringify(n) === JSON.stringify(e)) continue;
    }
    if (key === "description" || key === "body_html" || key === "main-description-2") {
      if (strNorm(n) === strNorm(e)) continue;
    }
    if (key === "price" && priceNorm(n) === priceNorm(e)) continue;
    if (
      ["name", "brand", "slug", "shopify-product-id", "shopify-url", "shopify-slug-2", "ec-product-type"].includes(key) &&
      strNorm(n) === strNorm(e)
    ) {
      continue;
    }
    if (key === "category") {
      const nRef = typeof n === "string" && WEBFLOW_ITEM_REF_REGEX.test(n);
      const eRef = typeof e === "string" && WEBFLOW_ITEM_REF_REGEX.test(e);
      if (nRef && eRef && n === e) continue;
      if ((nRef && typeof e === "string" && e.trim()) || (eRef && typeof n === "string" && n.trim())) continue;
    }
    if (key === getFurnitureSoldSinceFieldSlug()) {
      const tn = coerceWebflowDateTimeToMs(n);
      const te = coerceWebflowDateTimeToMs(e);
      if (tn != null && te != null && Math.abs(tn - te) < 2000) continue;
      if (tn == null && te == null) continue;
    }
    if (String(n) === String(e)) continue;
    return false;
  }
  return true;
}

/** Luxury CMS: featured-image + gallery slots (Webflow L+F Handbags). Slot 6 slug is image-6-2 in Webflow. */
const LUXURY_CMS_GALLERY_IMAGE_COUNT = 12;
const LUXURY_CMS_GALLERY_IMAGE_SLUG_DEFAULTS = [
  "image-1",
  "image-2",
  "image-3",
  "image-4",
  "image-5",
  "image-6-2",
  "image-7",
  "image-8",
  "image-9",
  "image-10",
  "image-11",
  "image-12",
];

/** @type {string[] | null} Actual CMS field slugs for gallery slots 1..12 (from collection schema). */
let luxuryCmsGalleryImageSlugs = null;

function luxuryCmsGalleryImageSlug(slotIndex) {
  const i = slotIndex - 1;
  const slugs = luxuryCmsGalleryImageSlugs?.length
    ? luxuryCmsGalleryImageSlugs
    : LUXURY_CMS_GALLERY_IMAGE_SLUG_DEFAULTS;
  return slugs[i] || `image-${slotIndex}`;
}

function parseLuxuryGalleryImageSlugsFromCollectionFields(fields) {
  const rows = [];
  for (const f of fields || []) {
    const slug = f?.slug;
    if (!slug || slug === "featured-image") continue;
    const m = String(slug).match(/^image-(\d+)/i);
    if (!m) continue;
    const num = parseInt(m[1], 10);
    if (!Number.isFinite(num)) continue;
    rows.push({ num, slug: String(slug) });
  }
  rows.sort((a, b) => a.num - b.num || a.slug.localeCompare(b.slug));
  return rows.slice(0, LUXURY_CMS_GALLERY_IMAGE_COUNT).map((r) => r.slug);
}

async function loadLuxuryCmsGalleryImageFieldSlugs() {
  const config = getWebflowConfig("luxury");
  if (!config?.collectionId || !config?.token) return;
  try {
    const resp = await axios.get(`https://api.webflow.com/v2/collections/${config.collectionId}`, {
      headers: { Authorization: `Bearer ${config.token}`, accept: "application/json" },
    });
    const slugs = parseLuxuryGalleryImageSlugsFromCollectionFields(resp.data?.fields);
    if (slugs.length) {
      luxuryCmsGalleryImageSlugs = slugs;
      webflowLog("info", {
        event: "luxury_cms_image_slugs.loaded",
        collectionId: config.collectionId,
        slugs,
      });
    }
  } catch (err) {
    luxuryCmsGalleryImageSlugs = [...LUXURY_CMS_GALLERY_IMAGE_SLUG_DEFAULTS];
    webflowLog("warn", {
      event: "luxury_cms_image_slugs.load_failed",
      collectionId: config.collectionId,
      message: err.message,
      fallback: luxuryCmsGalleryImageSlugs,
    });
  }
}

function luxuryCmsImageFieldsFromShopifyImages(featuredImage, gallery, { clearEmpty = false } = {}) {
  const fields = {};
  if (featuredImage) fields["featured-image"] = { url: featuredImage };
  else if (clearEmpty) fields["featured-image"] = null;
  for (let i = 0; i < LUXURY_CMS_GALLERY_IMAGE_COUNT; i++) {
    const slug = luxuryCmsGalleryImageSlug(i + 1);
    const url = gallery?.[i];
    if (url) fields[slug] = { url };
    else if (clearEmpty) fields[slug] = null;
  }
  return fields;
}

const LUXURY_CMS_REMOTE_IMAGE_KEYS = ["featured-image"];

function luxuryCmsRemoteImageFieldSlugs() {
  const gallery = luxuryCmsGalleryImageSlugs?.length
    ? luxuryCmsGalleryImageSlugs
    : LUXURY_CMS_GALLERY_IMAGE_SLUG_DEFAULTS;
  return [...LUXURY_CMS_REMOTE_IMAGE_KEYS, ...gallery];
}

function stripLuxuryCmsImageFieldsFromFieldData(fieldData) {
  if (!fieldData || typeof fieldData !== "object") return fieldData;
  const out = { ...fieldData };
  for (const key of luxuryCmsRemoteImageFieldSlugs()) {
    delete out[key];
  }
  return out;
}

function luxuryCmsFieldDataHasRemoteImageFields(fieldData) {
  if (!fieldData || typeof fieldData !== "object") return false;
  return luxuryCmsRemoteImageFieldSlugs().some((k) => fieldData[k] != null);
}

async function patchLuxuryCmsItemFieldData(config, itemId, fieldData, { existing = null } = {}) {
  const url = `https://api.webflow.com/v2/collections/${config.collectionId}/items/${itemId}`;
  const payload = stripNullFieldDataValues(fieldData);
  const headers = {
    Authorization: `Bearer ${config.token}`,
    "Content-Type": "application/json",
  };
  try {
    await axios.patch(url, { fieldData: payload }, { headers });
  } catch (err) {
    const status = err?.response?.status;
    const canStripImages =
      luxuryCmsFieldDataHasRemoteImageFields(payload) &&
      (isWebflowRemoteAssetImportError(err) || status === 400 || status === 422);
    if (!canStripImages) throw err;
    webflowLog("warn", {
      event: "luxury_cms.patch_images_stripped_retry",
      webflowItemId: itemId,
      status: status ?? null,
      message: err?.response?.data?.message || err.message,
    });
    try {
      await axios.patch(
        url,
        { fieldData: stripLuxuryCmsImageFieldsFromFieldData(payload) },
        { headers }
      );
    } catch (retryErr) {
      // Item already exists — keep non-image updates from failing the whole vertical move.
      webflowLog("error", {
        event: "luxury_cms.patch_after_image_strip_failed",
        webflowItemId: itemId,
        status: retryErr?.response?.status ?? null,
        message: retryErr?.response?.data?.message || retryErr.message,
        responseBody: retryErr?.response?.data ?? null,
      });
      throw retryErr;
    }
  }
  if (existing) registerLuxuryItemInRunIndex({ ...existing, id: itemId, fieldData: { ...(existing.fieldData || {}), ...payload } });
}

/**
 * Create Luxury CMS item, or link + PATCH when slug already exists / remote images fail on create.
 * @returns {Promise<{ id: string, linked: boolean }>}
 */
async function createOrLinkLuxuryCmsItem({
  config,
  productFieldData,
  shopifyProductId,
  shopifyUrl,
  slug,
  productTitle,
}) {
  const postFieldData = stripNullFieldDataValues(productFieldData);
  const headers = {
    Authorization: `Bearer ${config.token}`,
    "Content-Type": "application/json",
  };
  const postUrl = `https://api.webflow.com/v2/collections/${config.collectionId}/items`;

  const linkExisting = async (existing, source) => {
    const live = (await getWebflowItemById(existing.id, config)) || existing;
    try {
      await patchLuxuryCmsItemFieldData(config, live.id, postFieldData, { existing: live });
    } catch (patchErr) {
      // Never fail a furniture→handbags move because Shopify CDN image import 400'd —
      // the Handbags CMS row already exists and is live.
      webflowLog("warn", {
        event: "create.cms.linked_existing_patch_skipped",
        shopifyProductId,
        productTitle,
        slug,
        webflowId: live.id,
        source,
        status: patchErr?.response?.status ?? null,
        message: patchErr?.response?.data?.message || patchErr.message,
      });
    }
    registerCmsItemInRunIndex(config, live);
    webflowLog("warn", {
      event: "create.cms.linked_existing",
      shopifyProductId,
      productTitle,
      slug,
      webflowId: live.id,
      source,
      message: "Slug/item already in Webflow; linked cache and PATCHed instead of creating",
    });
    return { id: live.id, linked: true };
  };

  const existingBeforeCreate = await findExistingWebflowItem(shopifyProductId, shopifyUrl, slug, config);
  if (existingBeforeCreate?.id) {
    return linkExisting(existingBeforeCreate, "precheck_ordered_match");
  }

  let lastErr = null;
  for (let attempt = 1; attempt <= 2; attempt++) {
    const bodyFieldData =
      attempt === 1 ? postFieldData : stripLuxuryCmsImageFieldsFromFieldData(postFieldData);
    try {
      const resp = await axios.post(postUrl, { fieldData: bodyFieldData }, { headers });
      const id = resp?.data?.id;
      if (!id) throw new Error("No item id in CMS create response");
      registerCmsItemInRunIndex(config, { id, fieldData: bodyFieldData });
      return { id, linked: false };
    } catch (err) {
      lastErr = err;
      if (isWebflowDuplicateSlugError(err)) {
        let existing =
          (await findExistingWebflowItemBySlug(config, slug, { forceLiveScan: true })) ||
          (await findExistingWebflowItem(shopifyProductId, shopifyUrl, slug, config));
        if (!existing?.id && productTitle) {
          // Last resort: name match in draft + live lists (index can omit brand-new rows).
          existing = await findExistingWebflowItemByName(config, productTitle, { forceLiveScan: true });
        }
        if (existing?.id) {
          return linkExisting(existing, "duplicate_slug");
        }
        webflowLog("error", {
          event: "create.cms.duplicate_slug_unresolved",
          shopifyProductId,
          productTitle,
          slug,
          message: "Webflow says slug exists but live slug/name scan found nothing",
        });
      }
      if (isWebflowRemoteAssetImportError(err) && attempt < 2) {
        webflowLog("warn", {
          event: "create.cms.images_stripped_retry",
          shopifyProductId,
          productTitle,
          message: err?.response?.data?.message || err.message,
        });
        continue;
      }
      throw err;
    }
  }
  throw lastErr || new Error("Luxury CMS create failed");
}

/**
 * Apply Shopify image URLs to luxury fieldData (featured + gallery slots).
 * Empty slots are set to null so Webflow PATCH clears leftovers (omit keeps old values).
 */
function applyLuxuryCmsImagesFromShopifyUrlList(fd, allImages) {
  const urls = allImages || [];
  const featured = urls[0] && String(urls[0]).trim();
  if (!featured) return fd;
  fd["featured-image"] = { url: featured };
  for (let slot = 1; slot <= LUXURY_CMS_GALLERY_IMAGE_COUNT; slot++) {
    const slug = luxuryCmsGalleryImageSlug(slot);
    const src = urls[slot] && String(urls[slot]).trim();
    if (src) fd[slug] = { url: src };
    else fd[slug] = null;
    // Remove legacy wrong slug if schema uses image-6-2 not image-6
    if (slug !== `image-${slot}`) fd[`image-${slot}`] = null;
  }
  return fd;
}

/** Webflow v2 rejects explicit null values and unknown field slugs — strip before POST/PATCH. */
function stripNullFieldDataValues(fieldData) {
  if (!fieldData || typeof fieldData !== "object") return fieldData;
  const out = { ...fieldData };
  for (const key of Object.keys(out)) {
    if (out[key] == null) delete out[key];
  }
  return out;
}

/* ======================================================
   BUILD WEBFLOW fieldData BY VERTICAL
   Luxury: featured-image, image-1..12, show-on-webflow, brand, price, shopify-url.
   Furniture: slugs match CMS — name, slug, description, category, sold,
   shopify-product-id, shopify-slug-2, main-description-2, ec-product-type, shippable.
   (Images live on SKU; no dimension fields on this collection.)
====================================================== */
function buildWebflowFieldData(opts) {
  const {
    vertical,
    name,
    brand,
    price,
    description,
    shopifyProductId,
    shopifyUrl,
    shopifySlug,
    productType,
    category,
    featuredImage,
    gallery,
    showOnWebflow,
    soldNow,
    dimensions,
    dimensionsStatus,
    existingSlug,
    newSlug,
    existingFieldData,
  } = opts;

  const slug = existingSlug ?? newSlug ?? "";

  if (vertical === "furniture") {
    // Ecommerce product category must be an ItemRef (collection item ID), never a display string.
    const categoryRef = resolveFurnitureCategoryRef(category);
    if (categoryRef == null) {
      const envKey = `FURNITURE_CATEGORY_${category.replace(/\s*\/\s*/g, "_").replace(/\s+/g, "_").toUpperCase().replace(/[^A-Z0-9_]/g, "")}`;
      webflowLog("warn", { event: "build_field_data.category_unassigned", category, envKey, message: `Set ${envKey} to Webflow category item ID` });
    }
    const ex = existingFieldData && typeof existingFieldData === "object" ? existingFieldData : null;
    const ecType = furnitureEcProductTypeForWebflow(productType, ex?.["ec-product-type"]);
    const out = {
      name,
      slug,
      description: description ?? "",
      sold: !!soldNow,
      "shopify-product-id": shopifyProductId,
      "shopify-slug-2": shopifySlug ?? newSlug ?? "",
      "main-description-2": description ?? null,
      shippable: true,
    };
    if (ecType != null && ecType !== "") out["ec-product-type"] = ecType;
    if (categoryRef != null && WEBFLOW_ITEM_REF_REGEX.test(String(categoryRef))) out.category = categoryRef;
    const soldDateSlug = getFurnitureSoldSinceFieldSlug();
    if (soldDateSlug) {
      if (soldNow) {
        const wasSold = webflowListingLooksSold({ fieldData: ex || {} }, "furniture");
        const missingDate = parseSoldTimestampMsFromWebflowField(ex || {}, soldDateSlug) == null;
        if (!wasSold || missingDate) {
          out[soldDateSlug] = getBusinessDateSoldString();
        }
      } else if (ex != null && parseSoldTimestampMsFromWebflowField(ex, soldDateSlug) != null) {
        out[soldDateSlug] = null;
      }
    }
    return out;
  }

  // Webflow rejects "Other " (trailing space); use "Other" for Luxury CMS.
  // Only allow known luxury taxonomy values; everything else (including furniture-only categories like "Living Room") becomes "Other ".
  const isLuxuryCategory = category && LUXURY_TAXONOMY.includes(category);
  const luxuryCategory = isLuxuryCategory ? category : "Other ";
  const webflowCategory = (luxuryCategory && luxuryCategory.trimEnd() === "Other") ? "Other" : (luxuryCategory ?? "");
  const luxuryName = soldNow ? (appendNoLongerAvailableToTitle(name) ?? name) : name;
  const base = {
    name: luxuryName,
    brand,
    price,
    description,
    "shopify-product-id": shopifyProductId,
    "shopify-url": shopifyUrl,
    category: webflowCategory,
    slug,
  };
  return stripNullFieldDataValuesKeepLuxuryImageNulls({
    ...base,
    ...luxuryCmsImageFieldsFromShopifyImages(featuredImage, gallery, { clearEmpty: true }),
    "show-on-webflow": showOnWebflow,
  });
}

/* ======================================================
   FACEBOOK MARKETPLACE — GET /api/listing?name=...
   Default: Webflow (Luxury CMS + Furniture ecommerce). Env: WEBFLOW_* / RESALE_*.
   Luxury productUrl: handbags storefront — https://www.lostandfoundhandbags.com/shop/{item-slug}
     (data still from luxury Webflow CMS; public shop is separate domain). Override: LISTING_LUXURY_URL_PREFIX.
     JSON includes vertical: "luxury" | "furniture" | "shopify" for clients (e.g. Chrome footer).
   Furniture productUrl: LISTING_PRODUCT_URL_PREFIX + /{slug} (default …lostandfoundresale.com/product).
   Optional: ?source=shopify — Shopify Admin GraphQL (SHOPIFY_STORE + SHOPIFY_ACCESS_TOKEN).
   POST /api/listing-blurb — Facebook-friendly body via OpenAI (OPENAI_API_KEY; optional OPENAI_LISTING_MODEL=gpt-4o-mini).
====================================================== */
function stripListingDescriptionHtml(html) {
  if (!html || typeof html !== "string") return "";
  return html.replace(/<[^>]*>/g, " ").replace(/\s+/g, " ").trim();
}

function shopifyAdminGraphqlListingUrl() {
  const raw = (process.env.SHOPIFY_STORE || "")
    .trim()
    .replace(/^https?:\/\//, "")
    .replace(/\/$/, "");
  if (!raw) return null;
  const host = raw.includes(".") ? raw : `${raw}.myshopify.com`;
  return `https://${host}/admin/api/2024-01/graphql.json`;
}

/** Loosen punctuation so "Table-79X39X43H" and "Table 79 x 39" score the same for listing match. */
function normalizeProductTitleForLooseMatch(name) {
  let s = stripNoLongerAvailableSuffix(name)
    .toLowerCase()
    .replace(/&/g, " and ")
    .replace(/[–—]/g, "-");
  s = s.replace(/[-_/]+/g, " ");
  s = s.replace(/\s+/g, " ").trim();
  return s;
}

/** Luxury Goods child category from Shopify custom.category metafield (Handbags, Jewelry, …). */
function luxuryGoodsCategoryFromShopifyProductNode(node) {
  const edges = node?.metafields?.edges || [];
  for (const e of edges) {
    const n = e?.node;
    if (!n || String(n.namespace || "").toLowerCase() !== "custom") continue;
    if (String(n.key || "") !== "category") continue;
    if (typeof n.value === "string") {
      const v = n.value.trim();
      return v || null;
    }
  }
  return null;
}

/** Webflow luxury CMS fieldData.category display string (skip Recently Sold). */
function luxuryGoodsCategoryFromWebflowLuxuryFd(fd) {
  const c = fd?.category;
  if (typeof c !== "string") return null;
  const s = c.trim().replace(/\s+$/, "");
  if (!s || /^recently sold$/i.test(s)) return null;
  return s;
}

/** Listing blurbs: jewelry small goods — never handbag-style authentication claims. */
function scrubLuxuryJewelryAuthLanguage(text) {
  let t = String(text || "");
  t = t.replace(
    /\b(?:comes?\s+with|includes?|also\s+includes?)\s+[^.!?]{0,120}?(?:authentication|authenticity|certificate\s+of\s+authenticity|\bCOA\b)[^.!?]*[.!?]/gi,
    " "
  );
  t = t.replace(/\b(?:authentication|authenticity)\s+(?:documentation|certificate|papers)[^.!?]*[.!?]/gi, " ");
  t = t.replace(/\s+/g, " ").trim();
  return t;
}

/** Try several Admin search strings; long titles with & and hyphenated dims often miss on the first query. */
function shopifyAdminListingSearchVariants(raw) {
  const base = String(raw || "").trim();
  if (!base) return [];
  const uniq = [];
  const add = (s) => {
    const t = String(s || "").trim();
    if (t && !uniq.includes(t)) uniq.push(t);
  };
  add(base);
  add(base.replace(/\s*&\s*/g, " and "));
  add(base.replace(/\s*&\s*/g, " "));
  add(base.replace(/\s*-\s*as\s+is\b\s*$/i, "").trim());
  add(base.replace(/\s+as\s+is\s*$/i, "").trim());
  add(base.replace(/\s*-\s*2\s+leaves\b/i, " ").replace(/\s+/g, " ").trim());
  add(
    base
      .replace(/\s*-\s*\d{1,3}\s*x\s*\d{1,3}(\s*x\s*\d{1,3})?\s*h?\b/i, " ")
      .replace(/\s+/g, " ")
      .trim()
  );
  const words = base.split(/\s+/).filter(Boolean);
  if (words.length >= 8) add(words.slice(0, 8).join(" "));
  if (words.length >= 6) add(words.slice(0, 6).join(" "));
  if (words.length >= 4) add(words.slice(0, 4).join(" "));
  if (words.length >= 2) add(words.slice(0, 2).join(" "));
  return uniq;
}

/** Freight Find Item: one or two Shopify queries, not a long fallback chain. */
function shopifyAdminListingSearchVariantsFast(raw) {
  const base = String(raw || "").trim();
  if (!base) return [];
  const quoted = `title:"${base.replace(/"/g, "")}"`;
  return quoted === base ? [base] : [quoted, base];
}

const SHOPIFY_LISTING_PRODUCT_FIELDS = `
  id
  legacyResourceId
  title
  handle
  vendor
  tags
  productType
  onlineStoreUrl
  descriptionHtml
  images(first: 5) { edges { node { url } } }
  metafields(first: 25) { edges { node { namespace key value } } }
  variants(first: 10) {
    edges {
      node {
        sku
        price
        inventoryItem { measurement { weight { value unit } } }
      }
    }
  }
`;

async function shopifyAdminGraphql(query, variables = {}) {
  const token = (process.env.SHOPIFY_ACCESS_TOKEN || "").trim();
  const url = shopifyAdminGraphqlListingUrl();
  if (!url || !token) {
    throw new Error("Missing SHOPIFY_STORE or SHOPIFY_ACCESS_TOKEN");
  }
  const res = await fetch(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "X-Shopify-Access-Token": token,
    },
    body: JSON.stringify({ query, variables }),
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`Shopify HTTP ${res.status}: ${text.slice(0, 300)}`);
  }
  const json = await res.json();
  if (json.errors?.length) {
    throw new Error(json.errors.map((e) => e.message).join("; "));
  }
  return json.data;
}

function mapShopifyListingNode(node) {
  if (!node) return null;
  const images = (node.images?.edges || []).map((e) => e?.node?.url).filter(Boolean);
  const priceRaw = node.variants?.edges?.[0]?.node?.price;
  const variantNode = node.variants?.edges?.[0]?.node;
  let price = "";
  if (priceRaw != null) {
    if (typeof priceRaw === "object" && priceRaw.amount != null) {
      price = String(priceRaw.amount);
    } else {
      price = String(priceRaw);
    }
  }

  const handle = (node.handle || "").trim();
  const shopifyProductId =
    node.legacyResourceId != null && String(node.legacyResourceId).trim() !== ""
      ? String(node.legacyResourceId).trim()
      : typeof node.id === "string" && node.id.includes("/Product/")
        ? node.id.split("/").pop()
        : null;
  const prefix = (process.env.LISTING_PRODUCT_URL_PREFIX || "https://www.lostandfoundresale.com/product")
    .trim()
    .replace(/\/$/, "");
  let shopifyOnlineUrl = typeof node.onlineStoreUrl === "string" ? node.onlineStoreUrl.trim() : "";
  let productUrl = "";
  if (shopifyOnlineUrl && /lostandfoundresale\.com/i.test(shopifyOnlineUrl)) {
    productUrl = shopifyOnlineUrl;
  } else if (handle) {
    productUrl = `${prefix}/${handle}`;
  }

  const vendor = String(node.vendor || "").trim();
  const luxuryGoodsCategory = luxuryGoodsCategoryFromShopifyProductNode(node);
  const description = stripListingDescriptionHtml(node.descriptionHtml || "");
  const tags = Array.isArray(node.tags) ? node.tags : [];
  const fromTags = parseDimensionsFromTags({ tags });
  const metafields = (node.metafields?.edges || [])
    .map((e) => e?.node)
    .filter(Boolean)
    .map((m) => ({
      namespace: m.namespace,
      key: m.key,
      value: m.value,
    }));

  let width = fromTags.width != null && !Number.isNaN(fromTags.width) ? fromTags.width : null;
  let height = fromTags.height != null && !Number.isNaN(fromTags.height) ? fromTags.height : null;
  let depth = fromTags.length != null && !Number.isNaN(fromTags.length) ? fromTags.length : null;
  for (const mf of metafields) {
    const key = String(mf.key || "").toLowerCase();
    const num = parseFloat(String(mf.value || "").replace(/[^\d.]/g, ""));
    if (!Number.isFinite(num) || num <= 0) continue;
    if (width == null && key === "width") width = num;
    else if (height == null && key === "height") height = num;
    else if (depth == null && (key === "length" || key === "depth")) depth = num;
  }
  const descDims = parseDimsFromDescription(description);
  if (descDims) {
    width = width ?? descDims.width;
    depth = depth ?? descDims.depth;
    height = height ?? descDims.height;
  }
  const titleDims = parseDimsFromTitle(node.title || "");
  if (titleDims) {
    width = width ?? titleDims.width;
    depth = depth ?? titleDims.depth;
    height = height ?? titleDims.height;
  }

  let weight =
    fromTags.weight != null && !Number.isNaN(fromTags.weight) && fromTags.weight > 0
      ? fromTags.weight
      : null;
  if (weight == null) {
    const fromDescription = extractGoogleWeightFromText(description);
    if (fromDescription?.value != null && Number.isFinite(Number(fromDescription.value))) {
      weight = Number(fromDescription.value);
    }
  }
  if (weight == null) {
    weight = extractWeightLbNumberFromText(description) || extractWeightLbNumberFromText(node.title || "");
  }
  if (weight == null && variantNode?.inventoryItem?.measurement?.weight?.value != null) {
    const w = Number(variantNode.inventoryItem.measurement.weight.value);
    const unit = String(variantNode.inventoryItem.measurement.weight.unit || "POUNDS").toUpperCase();
    if (Number.isFinite(w) && w > 0) {
      if (unit === "KILOGRAMS" || unit === "KG") weight = w * 2.20462;
      else if (unit === "GRAMS" || unit === "G") weight = w / 453.592;
      else weight = w;
    }
  }
  if (weight == null && variantNode?.weight != null && Number(variantNode.weight) > 0) {
    const unit = String(variantNode.weightUnit || "POUNDS").toUpperCase();
    const w = Number(variantNode.weight);
    if (unit === "KILOGRAMS" || unit === "KG") weight = w * 2.20462;
    else if (unit === "GRAMS" || unit === "G") weight = w / 453.592;
    else weight = w;
  }
  if (weight == null) {
    for (const mf of metafields) {
      const key = String(mf.key || "").toLowerCase();
      if (!key.includes("weight")) continue;
      const num = parseFloat(String(mf.value || "").replace(/[^\d.]/g, ""));
      if (Number.isFinite(num) && num > 0) {
        weight = num;
        break;
      }
    }
  }

  return {
    title: node.title || "",
    sku: variantNode?.sku ? String(variantNode.sku).trim() : "",
    variantId:
      variantNode?.legacyResourceId != null && String(variantNode.legacyResourceId).trim() !== ""
        ? String(variantNode.legacyResourceId).trim()
        : typeof variantNode?.id === "string"
          ? variantNode.id.split("/").pop()
          : "",
    productId: shopifyProductId || "",
    shopifyProductId,
    price,
    description,
    images,
    handle: handle || null,
    productUrl: productUrl || null,
    shopifyOnlineUrl: shopifyOnlineUrl || null,
    vertical: "shopify",
    vendor: vendor || null,
    luxuryGoodsCategory,
    productType: String(node.productType || "").trim() || null,
    tags,
    weight,
    width,
    depth,
    height,
    metafields,
  };
}

/** Put the variant whose SKU matched first so price and weight come from that variant. */
function shopifyProductNodeWithMatchedSkuFirst(product, skuKey, variantNode) {
  if (!product) return null;
  const edges = Array.isArray(product.variants?.edges) ? product.variants.edges.slice() : [];
  let bestIdx = -1;
  let bestRank = 0;
  edges.forEach((edge, index) => {
    const rank = storedListingSkuMatchRank(edge?.node?.sku, skuKey);
    if (rank > bestRank) {
      bestRank = rank;
      bestIdx = index;
    }
  });
  const variantRank = storedListingSkuMatchRank(variantNode?.sku, skuKey);
  if (variantNode && variantRank > bestRank) {
    edges.unshift({ node: variantNode });
  } else if (bestIdx > 0) {
    const [hit] = edges.splice(bestIdx, 1);
    edges.unshift(hit);
  }
  return { ...product, variants: { ...(product.variants || {}), edges } };
}

function listingFromVariantSkuEdges(edges, skuKey) {
  const candidates = [];
  for (const edge of edges || []) {
    const node = edge?.node;
    if (!node?.product || storedListingSkuMatchRank(node.sku, skuKey) <= 0) continue;
    candidates.push({ sku: node.sku, node });
  }
  const picked = pickListingSkuMatch(candidates, skuKey);
  if (!picked?.node) return null;
  return mapShopifyListingNode(
    shopifyProductNodeWithMatchedSkuFirst(picked.node.product, skuKey, picked.node)
  );
}

function listingFromProductSkuEdges(edges, skuKey) {
  const candidates = [];
  for (const edge of edges || []) {
    const product = edge?.node;
    if (!product) continue;
    for (const variantEdge of product.variants?.edges || []) {
      const node = variantEdge?.node;
      if (!node || storedListingSkuMatchRank(node.sku, skuKey) <= 0) continue;
      candidates.push({ sku: node.sku, node, product });
    }
  }
  const picked = pickListingSkuMatch(candidates, skuKey);
  if (!picked?.product) return null;
  return mapShopifyListingNode(
    shopifyProductNodeWithMatchedSkuFirst(picked.product, skuKey, picked.node)
  );
}

/**
 * Variant SKU lookup. Tries unquoted then quoted productVariants search, then
 * products(query: sku:CODE). A hit must be the same normalized SKU, or the
 * store's CODE-digits form (GND4FH-2877). Title matches are ignored.
 */
async function searchShopifyProductBySku(sku) {
  const skuKey = normalizeListingSkuKey(sku);
  if (!skuKey) return null;
  const queries = shopifySkuSearchQueries(sku);
  const variantQuery = `query ProductBySku($q: String!) {
      productVariants(first: 10, query: $q) {
        edges {
          node {
            sku
            price
            inventoryItem { measurement { weight { value unit } } }
            product { ${SHOPIFY_LISTING_PRODUCT_FIELDS} }
          }
        }
      }
    }`;
  const productsQuery = `query ProductsBySku($q: String!) {
      products(first: 10, query: $q) {
        edges {
          node { ${SHOPIFY_LISTING_PRODUCT_FIELDS} }
        }
      }
    }`;
  let sawSuccess = false;
  let lastErr = null;
  const note = async (run) => {
    try {
      const listing = await run();
      sawSuccess = true;
      return listing;
    } catch (err) {
      lastErr = err;
      return null;
    }
  };
  for (const q of queries) {
    const listing = await note(async () => {
      const data = await shopifyAdminGraphql(variantQuery, { q });
      return listingFromVariantSkuEdges(data?.productVariants?.edges, skuKey);
    });
    if (listing) {
      rememberListingSku(listing, "shopify_lookup");
      return listing;
    }
  }
  const productSearch = queries[0];
  if (productSearch) {
    const listing = await note(async () => {
      const data = await shopifyAdminGraphql(productsQuery, { q: productSearch });
      return listingFromProductSkuEdges(data?.products?.edges, skuKey);
    });
    if (listing) {
      rememberListingSku(listing, "shopify_lookup");
      return listing;
    }
  }
  if (!sawSuccess && lastErr) throw lastErr;
  return null;
}

async function searchShopifyProductByHandle(handle) {
  const key = String(handle || "").trim();
  if (!key) return null;
  const data = await shopifyAdminGraphql(
    `query ProductByHandle($handle: String!) {
      productByHandle(handle: $handle) {
        ${SHOPIFY_LISTING_PRODUCT_FIELDS}
      }
    }`,
    { handle: key }
  );
  return mapShopifyListingNode(data?.productByHandle || null);
}

/**
 * @param {string} name Search string for Shopify `products(query: ...)`
 * @returns {Promise<{ title: string, price: string, description: string, images: string[], vendor: string | null, handle: string | null, productUrl: string | null, shopifyOnlineUrl: string | null, vertical: string } | null>}
 */
async function searchShopifyProducts(name, options = {}) {
  const rawName = String(name || "").trim();
  if (!rawName) return null;

  const query = `
    query ProductSearch($q: String!) {
      products(first: 15, query: $q) {
        edges {
          node {
            ${SHOPIFY_LISTING_PRODUCT_FIELDS}
          }
        }
      }
    }
  `;

  const variants = options.fast
    ? shopifyAdminListingSearchVariantsFast(rawName)
    : shopifyAdminListingSearchVariants(rawName);
  let edges = [];
  for (const qTry of variants) {
    const data = await shopifyAdminGraphql(query, { q: qTry });
    const batch = data?.products?.edges || [];
    if (batch.length) {
      edges = batch;
      break;
    }
  }

  if (!edges.length) return null;

  let bestNode = null;
  let bestScore = -1;
  for (const edge of edges) {
    const cand = edge?.node;
    if (!cand) continue;
    const title = String(cand.title || "").trim();
    const score = listingTitleSearchScore(rawName, title);
    if (score <= 0) continue;
    const prevTitle = bestNode ? String(bestNode.title || "").trim() : "";
    if (score > bestScore || (score === bestScore && listingSearchTiePrefer(rawName, title, prevTitle))) {
      bestScore = score;
      bestNode = cand;
    }
  }
  if (!bestNode && edges.length === 1) {
    bestNode = edges[0]?.node || null;
  }
  return mapShopifyListingNode(bestNode);
}

/** Image field from Webflow CMS or ecommerce SKU: `{ url }` or raw URL string. */
function webflowListingAssetUrl(field) {
  if (field == null) return null;
  if (typeof field === "string") {
    const t = field.trim();
    return /^https?:\/\//i.test(t) ? t : null;
  }
  if (typeof field === "object" && field.url) {
    const t = String(field.url).trim();
    return t || null;
  }
  return null;
}

function formatLuxuryListingPrice(val) {
  if (val == null || val === "") return "";
  if (typeof val === "number" && Number.isFinite(val)) return val.toFixed(2);
  const n = parseFloat(String(val).trim().replace(/[^0-9.]/g, ""));
  return Number.isFinite(n) ? n.toFixed(2) : String(val).trim();
}

function formatSkuCentsAsListingPrice(cents) {
  if (cents == null || !Number.isFinite(cents)) return "";
  return (cents / 100).toFixed(2);
}

function listingFurnitureProductUrlFromSlug(slug) {
  const s = String(slug || "").trim();
  if (!s) return null;
  const prefix = (process.env.LISTING_PRODUCT_URL_PREFIX || "https://www.lostandfoundresale.com/product")
    .trim()
    .replace(/\/$/, "");
  return `${prefix}/${s}`;
}

function htmlToTextForGoogle(raw) {
  return String(raw || "")
    .replace(/<br\s*\/?>/gi, "\n")
    .replace(/<\/p>/gi, "\n\n")
    .replace(/<[^>]*>/g, " ")
    .replace(/\r/g, "")
    .replace(/[ \t]+\n/g, "\n")
    .replace(/\n{3,}/g, "\n\n")
    .replace(/\s+/g, " ")
    .trim();
}

function formatGoogleFurnitureDescription(raw, title) {
  const text = htmlToTextForGoogle(raw);
  if (!text) return String(title || "").trim();
  const dimensionsMatch = text.match(/Dimensions:.*?(?=Weight:|$)/i);
  const weightMatch = text.match(/Weight:.*$/i);
  let clean = text.replace(/Dimensions:.*$/i, "").trim();
  if (!clean) clean = String(title || "").trim();
  const parts = [clean];
  if (dimensionsMatch?.[0]) parts.push(dimensionsMatch[0].trim());
  if (weightMatch?.[0]) parts.push(weightMatch[0].trim());
  return parts.filter(Boolean).join("\n\n").trim();
}

function extractGoogleWeightFromText(text) {
  if (!text) return null;
  const m = String(text).match(/Weight:\s*([\d.]+)\s*lb\.?/i);
  if (!m) return null;
  return { value: String(m[1]), unit: "lb" };
}

/** Coerce CMS/API weight values to a positive number of pounds (never a "85 lbs" string). */
function coerceWeightToLbNumber(value) {
  if (value == null || value === "") return null;
  if (typeof value === "object") {
    if (value.value != null) return coerceWeightToLbNumber(value.value);
    if (value.weight != null) return coerceWeightToLbNumber(value.weight);
    return null;
  }
  const raw = String(value).trim();
  const m = raw.match(/([\d]+(?:\.\d+)?)/);
  if (!m) return null;
  let n = parseFloat(m[1]);
  if (!Number.isFinite(n) || n <= 0) return null;
  const lower = raw.toLowerCase();
  if (/\bkg\b/.test(lower)) n *= 2.20462262;
  else if (/\boz\b/.test(lower)) n /= 16;
  else if (/\bg\b/.test(lower) && !/\bkg\b/.test(lower) && !/\blbs?\b/.test(lower)) n /= 453.59237;
  // Cap absurd values (likely grams stored without unit).
  if (n > 10000) return null;
  return Math.round(n * 100) / 100;
}

/** Pull weight from description / title text ("Weight: 75 lb.", "75 lbs", etc.). */
function extractWeightLbNumberFromText(text) {
  const plain = String(text || "")
    .replace(/<[^>]*>/g, " ")
    .replace(/&nbsp;/gi, " ")
    .replace(/\s+/g, " ");
  if (!plain.trim()) return null;
  const patterns = [
    /Weight:\s*([\d]+(?:\.\d+)?)\s*(?:lb|lbs|pounds?)?\.?/i,
    /Estimated\s+weight:\s*([\d]+(?:\.\d+)?)\s*(?:lb|lbs|pounds?)?\.?/i,
    /Shipping\s+weight:\s*([\d]+(?:\.\d+)?)\s*(?:lb|lbs|pounds?)?\.?/i,
    /\b([\d]+(?:\.\d+)?)\s*(?:lb|lbs|pounds?)\b/i,
  ];
  for (const re of patterns) {
    const m = plain.match(re);
    if (!m) continue;
    const n = coerceWeightToLbNumber(m[1]);
    if (n != null) return n;
  }
  return null;
}

/**
 * Normalize listing weight for the freight calculator /api/listing response.
 * Prefers structured fields, then tags, then description text.
 */
function resolveListingWeightLb(listing = {}, extraSources = {}) {
  const bag = {
    ...extraSources,
    ...(listing && typeof listing === "object" ? listing : {}),
  };
  const candidates = [
    bag.weight,
    bag.weight_lbs,
    bag.weightLbs,
    bag.estimated_weight,
    bag.estimatedWeight,
    bag.item_weight,
    bag.itemWeight,
    bag.shipping_weight,
    bag.shippingWeight,
    bag.shipping_weight_lb,
    bag.skuWeight,
    bag.sku_weight,
    bag.fieldData?.weight,
    bag.skuFd?.weight,
  ];
  for (const c of candidates) {
    const n = coerceWeightToLbNumber(c);
    if (n != null) return n;
  }
  const fromTags = parseDimensionsFromTags({ tags: bag.tags || listing.tags || [] });
  if (fromTags.weight != null) {
    const n = coerceWeightToLbNumber(fromTags.weight);
    if (n != null) return n;
  }
  return (
    extractWeightLbNumberFromText(bag.description || listing.description || "") ||
    extractWeightLbNumberFromText(bag.title || listing.title || "") ||
    null
  );
}

function extractGoogleDimsFromText(text) {
  if (!text) return {};
  const out = {};
  const source = String(text);
  const w = source.match(/Width:\s*([\d.]+)"/i);
  const d = source.match(/Depth:\s*([\d.]+)"/i);
  const h = source.match(/Height:\s*([\d.]+)"/i);
  if (w) out.shippingWidth = { value: String(w[1]), unit: "in" };
  if (d) out.shippingLength = { value: String(d[1]), unit: "in" };
  if (h) out.shippingHeight = { value: String(h[1]), unit: "in" };
  // Fallback for compact dimensions often found in titles, e.g. "41x26x14H" or "41 x 26 x 14".
  if (!out.shippingWidth || !out.shippingLength || !out.shippingHeight) {
    const compact = source.match(/(\d+(?:\.\d+)?)\s*(?:x|×)\s*(\d+(?:\.\d+)?)\s*(?:x|×)\s*(\d+(?:\.\d+)?)/i);
    if (compact) {
      if (!out.shippingWidth) out.shippingWidth = { value: String(compact[1]), unit: "in" };
      if (!out.shippingLength) out.shippingLength = { value: String(compact[2]), unit: "in" };
      if (!out.shippingHeight) out.shippingHeight = { value: String(compact[3]), unit: "in" };
    }
  }
  return out;
}

function getGoogleDimFallbackIn() {
  const width = Number(process.env.GOOGLE_MERCHANT_DEFAULT_WIDTH_IN || "24");
  const length = Number(process.env.GOOGLE_MERCHANT_DEFAULT_LENGTH_IN || "24");
  const height = Number(process.env.GOOGLE_MERCHANT_DEFAULT_HEIGHT_IN || "24");
  return {
    width: Number.isFinite(width) && width > 0 ? width : 24,
    length: Number.isFinite(length) && length > 0 ? length : 24,
    height: Number.isFinite(height) && height > 0 ? height : 24,
  };
}

function hasAllGoogleShippingDims(dims) {
  return !!(dims?.shippingWidth && dims?.shippingLength && dims?.shippingHeight);
}

function hasValidGoogleShippingWeight(weight) {
  const val = Number(weight?.value);
  return Number.isFinite(val) && val > 0;
}

function getGoogleWeightFallbackLb() {
  const n = Number(process.env.GOOGLE_MERCHANT_DEFAULT_WEIGHT_LB || "10");
  return Number.isFinite(n) && n > 0 ? n : 10;
}

function ensureGoogleShippingWeight(weight) {
  if (hasValidGoogleShippingWeight(weight)) return weight;
  return { value: String(getGoogleWeightFallbackLb()), unit: "lb" };
}

function isCanonicalFurnitureSlug(slug) {
  const s = String(slug || "").trim();
  if (!s) return false;
  if (s.includes("undefined") || s.includes("null")) return false;
  // Allow consecutive hyphens — Webflow can emit "bed--complete" from titles like "Bed- Complete".
  return /^[a-z0-9]+(?:-+[a-z0-9]+)*$/.test(s);
}

async function completeGoogleWeightWithAi({ title, description, shippingWeight }) {
  if (hasValidGoogleShippingWeight(shippingWeight)) return shippingWeight;
  const key = String(process.env.OPENAI_API_KEY || "").trim();
  if (!key) return shippingWeight || null;
  try {
    const model = String(process.env.GOOGLE_MERCHANT_WEIGHT_MODEL || "gpt-4o-mini").trim();
    const prompt = [
      "Estimate product shipping weight in pounds for a resale listing.",
      "Return strict JSON only: {\"weightLb\":number|null}.",
      "If uncertain, return null.",
      "",
      `Title: ${String(title || "").slice(0, 300)}`,
      `Description: ${String(description || "").slice(0, 1500)}`,
    ].join("\n");
    const resp = await axios.post(
      "https://api.openai.com/v1/chat/completions",
      {
        model,
        messages: [
          { role: "system", content: "You estimate shipping weights for merchant feeds. Return JSON only." },
          { role: "user", content: prompt },
        ],
        temperature: 0,
        response_format: { type: "json_object" },
      },
      {
        headers: {
          Authorization: `Bearer ${key}`,
          "Content-Type": "application/json",
        },
        timeout: 30000,
      }
    );
    const raw = resp.data?.choices?.[0]?.message?.content;
    if (!raw) return shippingWeight || null;
    const parsed = JSON.parse(raw);
    const lb = Number(parsed?.weightLb);
    if (Number.isFinite(lb) && lb > 0) return { value: String(lb), unit: "lb" };
  } catch (err) {
    webflowLog("warn", {
      event: "google_merchant.weight_ai_failed",
      message: err?.response?.data?.error?.message || err.message,
    });
  }
  return ensureGoogleShippingWeight(shippingWeight || null);
}

function getCachedGoogleListingValidation(listingUrl) {
  const rec = googleListingUrlValidationCache.get(listingUrl);
  if (!rec) return null;
  if (rec.expiresAtMs && rec.expiresAtMs > Date.now()) return rec.value;
  googleListingUrlValidationCache.delete(listingUrl);
  return null;
}

function setCachedGoogleListingValidation(listingUrl, value, ok) {
  const ttl = ok ? GOOGLE_LISTING_URL_CACHE_OK_TTL_MS : GOOGLE_LISTING_URL_CACHE_FAIL_TTL_MS;
  googleListingUrlValidationCache.set(listingUrl, { value, expiresAtMs: Date.now() + ttl });
}

async function validateGoogleListingUrl(url, expectedSlug = "") {
  const listingUrl = String(url || "").trim();
  const slug = String(expectedSlug || "").trim();
  if (!listingUrl) return { ok: false, reason: "missing_url" };
  const cached = getCachedGoogleListingValidation(listingUrl);
  if (cached) return cached;
  try {
    const prefix = (process.env.LISTING_PRODUCT_URL_PREFIX || "https://www.lostandfoundresale.com/product")
      .trim()
      .replace(/\/$/, "");
    if (!listingUrl.startsWith(`${prefix}/`)) {
      const out = { ok: false, reason: "wrong_prefix" };
      setCachedGoogleListingValidation(listingUrl, out, false);
      return out;
    }
    if (slug) {
      const tail = listingUrl.slice(prefix.length + 1);
      if (tail !== slug) {
        const out = { ok: false, reason: "slug_mismatch" };
        setCachedGoogleListingValidation(listingUrl, out, false);
        return out;
      }
    }
    const verifyHttp = String(process.env.GOOGLE_MERCHANT_VALIDATE_LISTING_URL_HTTP || "true").trim().toLowerCase() !== "false";
    if (!verifyHttp) {
      const out = { ok: true, reason: "prefix_only" };
      setCachedGoogleListingValidation(listingUrl, out, true);
      return out;
    }
    const resp = await axios.get(listingUrl, {
      timeout: 15000,
      maxRedirects: 5,
      validateStatus: () => true,
    });
    const allowCanonical404 =
      String(process.env.GOOGLE_MERCHANT_ALLOW_CANONICAL_404 || "true").trim().toLowerCase() !== "false";
    const isCanonical404 =
      allowCanonical404 &&
      resp.status === 404 &&
      // Only allow 404 bypass when canonical checks already passed above.
      (!!slug || listingUrl.startsWith(`${prefix}/`));
    const out =
      resp.status >= 200 && resp.status < 400
        ? { ok: true, reason: `http_${resp.status}` }
        : isCanonical404
          ? { ok: true, reason: "http_404_canonical_allowed" }
          : { ok: false, reason: `http_${resp.status}` };
    setCachedGoogleListingValidation(listingUrl, out, !!out.ok);
    return out;
  } catch (err) {
    const out = { ok: false, reason: `request_failed:${err.message}` };
    setCachedGoogleListingValidation(listingUrl, out, false);
    return out;
  }
}

async function validateGoogleListingUrlWithRetry(url, expectedSlug = "") {
  const retries = Math.max(1, parseInt(process.env.GOOGLE_MERCHANT_LISTING_URL_RETRIES || "4", 10) || 4);
  const delayMs = Math.max(250, parseInt(process.env.GOOGLE_MERCHANT_LISTING_URL_RETRY_DELAY_MS || "1500", 10) || 1500);
  let last = { ok: false, reason: "unknown" };
  for (let attempt = 1; attempt <= retries; attempt++) {
    last = await validateGoogleListingUrl(url, expectedSlug);
    if (last.ok) return last;
    if (attempt < retries) {
      googleListingUrlValidationCache.delete(String(url || "").trim());
      await sleep(delayMs);
    }
  }
  return last;
}

async function completeGoogleDimsWithAi({ title, description, dims }) {
  const merged = { ...(dims || {}) };
  if (hasAllGoogleShippingDims(merged)) return merged;
  const key = String(process.env.OPENAI_API_KEY || "").trim();
  if (!key) return merged;
  try {
    const model = String(process.env.GOOGLE_MERCHANT_DIMENSIONS_MODEL || "gpt-4o-mini").trim();
    const prompt = [
      "Estimate package dimensions in inches for a furniture/home resale listing.",
      "Return strict JSON only: {\"width\":number|null,\"length\":number|null,\"height\":number|null}.",
      "Use title + description; if uncertain, return null for unknown fields.",
      "",
      `Title: ${String(title || "").slice(0, 300)}`,
      `Description: ${String(description || "").slice(0, 1500)}`,
    ].join("\n");
    const resp = await axios.post(
      "https://api.openai.com/v1/chat/completions",
      {
        model,
        messages: [
          { role: "system", content: "You estimate package dimensions for merchant feeds. Return JSON only." },
          { role: "user", content: prompt },
        ],
        temperature: 0,
        response_format: { type: "json_object" },
      },
      {
        headers: {
          Authorization: `Bearer ${key}`,
          "Content-Type": "application/json",
        },
        timeout: 30000,
      }
    );
    const raw = resp.data?.choices?.[0]?.message?.content;
    if (!raw) return merged;
    const parsed = JSON.parse(raw);
    const w = Number(parsed?.width);
    const l = Number(parsed?.length);
    const h = Number(parsed?.height);
    if (!merged.shippingWidth && Number.isFinite(w) && w > 0) merged.shippingWidth = { value: String(w), unit: "in" };
    if (!merged.shippingLength && Number.isFinite(l) && l > 0) merged.shippingLength = { value: String(l), unit: "in" };
    if (!merged.shippingHeight && Number.isFinite(h) && h > 0) merged.shippingHeight = { value: String(h), unit: "in" };
    if (hasAllGoogleShippingDims(merged)) {
      webflowLog("info", { event: "google_merchant.dimensions_ai_completed", title: String(title || "").slice(0, 120) });
    }
  } catch (err) {
    webflowLog("warn", {
      event: "google_merchant.dimensions_ai_failed",
      message: err?.response?.data?.error?.message || err.message,
    });
  }
  return merged;
}

function applyGoogleDimFallback(dims) {
  const merged = { ...(dims || {}) };
  const fallback = getGoogleDimFallbackIn();
  if (!merged.shippingWidth) merged.shippingWidth = { value: String(fallback.width), unit: "in" };
  if (!merged.shippingLength) merged.shippingLength = { value: String(fallback.length), unit: "in" };
  if (!merged.shippingHeight) merged.shippingHeight = { value: String(fallback.height), unit: "in" };
  return merged;
}

function googleOfferIdFromSlugOrHandle(slugOrHandle, fallbackId) {
  const raw = String(slugOrHandle || "").trim();
  if (!raw) return String(fallbackId || "").trim().slice(0, 50);
  const clean = raw.replace(/[^a-zA-Z0-9_-]/g, "-").replace(/-+/g, "-");
  return clean.slice(0, 50);
}

function parseGooglePriceValue(priceLike) {
  const s = String(priceLike ?? "").trim();
  const n = parseFloat(s.replace(/[^0-9.]/g, ""));
  if (!Number.isFinite(n)) return null;
  return n.toFixed(2);
}

function parseGooglePriceToCents(priceLike) {
  const s = String(priceLike ?? "").trim();
  if (!s) return null;
  const n = parseFloat(s.replace(/[^0-9.]/g, ""));
  if (!Number.isFinite(n) || n < 0) return null;
  return Math.round(n * 100);
}

function googleMoneyFromCents(cents, currency = null) {
  const cur =
    String(currency || process.env.GOOGLE_MERCHANT_CURRENCY || "USD").trim() || "USD";
  if (cents == null || !Number.isFinite(Number(cents)) || Number(cents) < 0) {
    return { value: "0.00", currency: cur };
  }
  return { value: (Number(cents) / 100).toFixed(2), currency: cur };
}

/**
 * Keep Google `price` as the original list price and put the discounted amount in `salePrice`
 * when the drop is greater than $5. Further drops *and partial raise-backs* only update
 * `salePrice` while still more than $5 below the frozen original.
 *
 * Clear sale (current becomes the only price) when restored within $5 of original, same, or higher.
 * Matches Webflow compare-at clearing.
 */
function resolveGoogleSalePricing({
  currentPriceCents,
  shopifyProductId = null,
  compareAtCents = null,
  previousPriceCents = null,
  cacheEntry = null,
}) {
  const currency = String(process.env.GOOGLE_MERCHANT_CURRENCY || "USD").trim() || "USD";
  const pid = String(shopifyProductId || "").trim();
  const prior = getGoogleMerchantPriceState(pid) || {};
  const cachedList =
    prior.listPriceCents ??
    cacheEntry?.googleListPriceCents ??
    null;
  const cachedLast =
    prior.lastPriceCents ??
    cacheEntry?.googleLastPriceCents ??
    null;
  const cachedSale =
    prior.salePriceCents ??
    cacheEntry?.googleSalePriceCents ??
    null;
  const cachedHighWater =
    prior.highWaterCents ??
    cachedLast ??
    null;

  if (currentPriceCents == null || !Number.isFinite(Number(currentPriceCents)) || Number(currentPriceCents) < 0) {
    const price = googleMoneyFromCents(0, currency);
    return {
      price,
      salePrice: null,
      state: { lastPriceCents: null, listPriceCents: null, salePriceCents: null, highWaterCents: null },
      onSale: false,
    };
  }

  const current = Math.round(Number(currentPriceCents));

  const clearSale = (reason, highWaterCents = current) => {
    const state = {
      listPriceCents: null,
      lastPriceCents: current,
      salePriceCents: null,
      highWaterCents,
    };
    if (pid) setGoogleMerchantPriceState(pid, state);
    if (cachedList != null || cachedSale != null) {
      webflowLog("info", {
        event: "google_merchant.sale_price_cleared",
        shopifyProductId: pid || null,
        reason,
        previousListPriceCents: cachedList,
        previousSalePriceCents: cachedSale,
        currentPriceCents: current,
      });
    }
    return {
      price: googleMoneyFromCents(current, currency),
      salePrice: null,
      state,
      onSale: false,
      reason,
    };
  };

  let listCents = null;
  let reason = "no_sale";

  if (cachedList != null && Number(cachedList) > 0) {
    const list = Math.round(Number(cachedList));
    if (isFurnitureSaleRestored(list, current)) {
      return clearSale(
        current >= list ? "price_restored_to_original" : "price_restored_near_original",
        current
      );
    }
    // Still on sale — keep frozen original; update salePrice on drops or partial raises.
    listCents = list;
    if (cachedSale != null && current < Number(cachedSale)) reason = "sale_price_updated";
    else if (cachedSale != null && current > Number(cachedSale)) reason = "sale_price_raised";
    else reason = "sale_active";
  } else {
    const highWaterCandidates = [];
    if (cachedHighWater != null && Number(cachedHighWater) > 0) {
      highWaterCandidates.push(Math.round(Number(cachedHighWater)));
    }
    if (cachedLast != null && Number(cachedLast) > 0) {
      highWaterCandidates.push(Math.round(Number(cachedLast)));
    }
    // Webflow compare-at / previous SKU price — source of truth on markdown syncs.
    if (compareAtCents != null && Number(compareAtCents) > 0) {
      highWaterCandidates.push(Math.round(Number(compareAtCents)));
    }
    if (previousPriceCents != null && Number(previousPriceCents) > 0) {
      highWaterCandidates.push(Math.round(Number(previousPriceCents)));
    }
    highWaterCandidates.push(current);
    const highWater = Math.max(...highWaterCandidates);
    if (highWater > current && highWater - current > GOOGLE_SALE_MIN_DROP_CENTS) {
      listCents = highWater;
      reason = "sale_started";
    } else {
      return clearSale("no_sale", highWater);
    }
  }

  if (listCents != null && !isFurnitureSaleRestored(listCents, current)) {
    const price = googleMoneyFromCents(listCents, currency);
    const salePrice = googleMoneyFromCents(current, currency);
    const state = {
      listPriceCents: listCents,
      lastPriceCents: current,
      salePriceCents: current,
      highWaterCents: listCents,
    };
    if (pid) setGoogleMerchantPriceState(pid, state);
    webflowLog("info", {
      event: "google_merchant.sale_price_applied",
      shopifyProductId: pid || null,
      reason,
      listPriceCents: listCents,
      salePriceCents: current,
      dropCents: listCents - current,
      minDropCents: GOOGLE_SALE_MIN_DROP_CENTS,
      compareAtCents: compareAtCents ?? null,
      previousPriceCents: previousPriceCents ?? null,
    });
    return { price, salePrice, state, onSale: true, reason };
  }

  // Price restored close to / above list: clear sale.
  return clearSale("price_restored_near_original", current);
}

function resolveGoogleSalePricingForShopifyProduct(product, cache = null, pricingHints = null) {
  const sid = String(product?.id || "").trim();
  const cacheEntry = cache && sid ? getCacheEntry(cache, sid) : null;
  const currentPriceCents =
    pricingHints?.priceCents != null
      ? pricingHints.priceCents
      : parseGooglePriceToCents(product?.variants?.[0]?.price ?? product?.price);
  const compareAtCents =
    pricingHints?.compareAtCents ??
    parseGooglePriceToCents(product?.variants?.[0]?.compare_at_price) ??
    parseGooglePriceToCents(product?.compare_at_price);
  const previousPriceCents = pricingHints?.previousPriceCents ?? null;
  return resolveGoogleSalePricing({
    currentPriceCents,
    shopifyProductId: sid,
    compareAtCents,
    previousPriceCents,
    cacheEntry,
  });
}

async function buildGoogleFurnitureProductFromShopify(
  product,
  availability = "in stock",
  cache = null,
  pricingHints = null
) {
  const canonicalSlug =
    String(product?.__googleCanonicalSlug || "").trim() ||
    String(product?.__webflowCanonicalSlug || "").trim();
  if (!canonicalSlug || !isCanonicalFurnitureSlug(canonicalSlug)) return null;
  const offerId = googleOfferIdFromSlugOrHandle(canonicalSlug, product?.id);
  const productUrl = listingFurnitureProductUrlFromSlug(canonicalSlug);
  const images = Array.isArray(product?.images) ? product.images.map((i) => i?.src).filter(Boolean) : [];
  const description = formatGoogleFurnitureDescription(product?.body_html || "", product?.title || "");
  let shippingWeight = extractGoogleWeightFromText(description);
  const dims = getDimensionsFromProduct(product || {});
  if (!shippingWeight && dims.weight != null && Number.isFinite(Number(dims.weight)) && Number(dims.weight) > 0) {
    shippingWeight = { value: String(Number(dims.weight)), unit: "lb" };
  }
  shippingWeight = await completeGoogleWeightWithAi({
    title: product?.title || "",
    description,
    shippingWeight,
  });
  shippingWeight = ensureGoogleShippingWeight(shippingWeight);
  let extractedDims = extractGoogleDimsFromText(`${product?.title || ""}\n${description}`);
  if (!extractedDims.shippingWidth && dims.width != null && Number.isFinite(Number(dims.width))) {
    extractedDims.shippingWidth = { value: String(Number(dims.width)), unit: "in" };
  }
  if (!extractedDims.shippingLength && dims.length != null && Number.isFinite(Number(dims.length))) {
    extractedDims.shippingLength = { value: String(Number(dims.length)), unit: "in" };
  }
  if (!extractedDims.shippingHeight && dims.height != null && Number.isFinite(Number(dims.height))) {
    extractedDims.shippingHeight = { value: String(Number(dims.height)), unit: "in" };
  }
  extractedDims = await completeGoogleDimsWithAi({
    title: product?.title || "",
    description,
    dims: extractedDims,
  });
  extractedDims = applyGoogleDimFallback(extractedDims);
  const pricing = resolveGoogleSalePricingForShopifyProduct(product, cache, pricingHints);
  const out = {
    offerId,
    title: String(product?.title || "").trim(),
    description,
    link: productUrl || null,
    imageLink: images[0] || "",
    additionalImageLinks: images.slice(1, 10),
    contentLanguage: String(process.env.GOOGLE_MERCHANT_CONTENT_LANGUAGE || "en").trim() || "en",
    targetCountry: String(process.env.GOOGLE_MERCHANT_TARGET_COUNTRY || "US").trim() || "US",
    channel: "online",
    availability,
    condition: "used",
    price: pricing.price,
    brand: String(product?.vendor || process.env.GOOGLE_MERCHANT_BRAND_FALLBACK || "Lost and Found Resale").trim(),
    identifierExists: false,
    googleProductCategory:
      String(process.env.GOOGLE_MERCHANT_FURNITURE_CATEGORY || "436").trim() || "436",
    shippingWeight,
  };
  if (pricing.salePrice) out.salePrice = pricing.salePrice;
  Object.assign(out, extractedDims);
  return out;
}

function toMerchantApiAvailability(availability) {
  const a = String(availability || "").trim().toLowerCase();
  if (a === "out of stock" || a === "out_of_stock" || a === "outofstock") return "OUT_OF_STOCK";
  if (a === "preorder" || a === "pre_order") return "PREORDER";
  if (a === "backorder" || a === "back_order") return "BACKORDER";
  return "IN_STOCK";
}

function toMerchantApiCondition(condition) {
  const c = String(condition || "").trim().toLowerCase();
  if (c === "new") return "NEW";
  if (c === "refurbished") return "REFURBISHED";
  return "USED";
}

function toMerchantApiPrice(price) {
  const currencyCode = String(price?.currency || price?.currencyCode || "USD").trim() || "USD";
  const dollars = Number(price?.value ?? price?.amount ?? NaN);
  if (!Number.isFinite(dollars)) return null;
  const amountMicros = String(Math.round(dollars * 1_000_000));
  return { amountMicros, currencyCode };
}

function toMerchantApiMeasure(measure) {
  if (!measure) return null;
  const value = Number(measure.value);
  const unit = String(measure.unit || "").trim();
  if (!Number.isFinite(value) || !unit) return null;
  return { value, unit };
}

/** Convert Content-API-shaped furniture payload → Merchant API ProductInput. */
function toMerchantApiProductInput(payload) {
  const contentLanguage =
    String(payload?.contentLanguage || process.env.GOOGLE_MERCHANT_CONTENT_LANGUAGE || "en").trim() ||
    "en";
  const feedLabel =
    String(
      payload?.feedLabel ||
        payload?.targetCountry ||
        process.env.GOOGLE_MERCHANT_TARGET_COUNTRY ||
        "US"
    )
      .trim()
      .toUpperCase() || "US";
  const offerId = String(payload?.offerId || "").trim();
  const productAttributes = {
    title: String(payload?.title || "").trim(),
    description: String(payload?.description || "").trim(),
    link: payload?.link || undefined,
    imageLink: payload?.imageLink || undefined,
    additionalImageLinks: Array.isArray(payload?.additionalImageLinks)
      ? payload.additionalImageLinks.filter(Boolean)
      : undefined,
    availability: toMerchantApiAvailability(payload?.availability),
    condition: toMerchantApiCondition(payload?.condition),
    brand: String(payload?.brand || "").trim() || undefined,
    identifierExists: payload?.identifierExists === false ? false : undefined,
    googleProductCategory: payload?.googleProductCategory
      ? String(payload.googleProductCategory)
      : undefined,
  };
  const price = toMerchantApiPrice(payload?.price);
  if (price) productAttributes.price = price;
  const salePrice = toMerchantApiPrice(payload?.salePrice);
  if (salePrice) productAttributes.salePrice = salePrice;
  const shippingWeight = toMerchantApiMeasure(payload?.shippingWeight);
  if (shippingWeight) productAttributes.shippingWeight = shippingWeight;
  const shippingWidth = toMerchantApiMeasure(payload?.shippingWidth);
  if (shippingWidth) productAttributes.shippingWidth = shippingWidth;
  const shippingLength = toMerchantApiMeasure(payload?.shippingLength);
  if (shippingLength) productAttributes.shippingLength = shippingLength;
  const shippingHeight = toMerchantApiMeasure(payload?.shippingHeight);
  if (shippingHeight) productAttributes.shippingHeight = shippingHeight;
  // Drop empty arrays / undefined keys for a cleaner request body.
  for (const key of Object.keys(productAttributes)) {
    const v = productAttributes[key];
    if (v === undefined || v === null || v === "") delete productAttributes[key];
    if (Array.isArray(v) && v.length === 0) delete productAttributes[key];
  }
  return { offerId, contentLanguage, feedLabel, productAttributes };
}

function encodeMerchantProductInputId(contentLanguage, feedLabel, offerId) {
  const plain = `${contentLanguage}~${feedLabel}~${offerId}`;
  // Prefer base64url when offerId/path could confuse URL parsing.
  if (/[/%~]/.test(String(offerId || ""))) {
    return Buffer.from(plain, "utf8")
      .toString("base64")
      .replace(/\+/g, "-")
      .replace(/\//g, "_")
      .replace(/=+$/g, "");
  }
  return plain;
}

async function googleMerchantInsertProduct(payload) {
  const cfg = getGoogleMerchantConfig();
  if (!cfg.merchantId) throw new Error("GOOGLE_MERCHANT_ID missing");
  const token = await getGoogleMerchantAccessToken();
  if (!token) throw new Error("google merchant auth unavailable");

  if (cfg.apiMode === "content") {
    const url = `https://shoppingcontent.googleapis.com/content/v2.1/${encodeURIComponent(
      cfg.merchantId
    )}/products`;
    return axios.post(url, payload, {
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      timeout: 30000,
    });
  }

  if (!cfg.dataSource) {
    throw new Error(
      "GOOGLE_MERCHANT_DATA_SOURCE missing (API primary data source id or accounts/{id}/dataSources/{id})"
    );
  }
  const body = toMerchantApiProductInput(payload);
  const url = `https://merchantapi.googleapis.com/products/v1/accounts/${encodeURIComponent(
    cfg.merchantId
  )}/productInputs:insert`;
  webflowLog("info", {
    event: "google_merchant.insert_request",
    dataSource: cfg.dataSource,
    offerId: body.offerId,
    contentLanguage: body.contentLanguage,
    feedLabel: body.feedLabel,
    productAttributes: body.productAttributes,
  });
  return axios.post(url, body, {
    params: { dataSource: cfg.dataSource },
    headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
    timeout: 30000,
  });
}

async function syncGoogleMerchantFurnitureFromShopifyProduct(
  product,
  availability = "in stock",
  reason = "sync",
  cache = null,
  pricingHints = null
) {
  if (!product) return false;
  if (!googleMerchantEnabled()) {
    webflowLog("warn", {
      event: "google_merchant.skipped_disabled",
      reason,
      shopifyProductId: String(product?.id || "").trim() || null,
      message: "GOOGLE_MERCHANT_ENABLED is not true; skipping Google push",
    });
    return false;
  }
  webflowLog("info", {
    event: "google_merchant.sync_start",
    reason,
    shopifyProductId: String(product?.id || "").trim() || null,
    availability,
    hasPricingHints: !!(pricingHints && (pricingHints.compareAtCents != null || pricingHints.previousPriceCents != null)),
  });
  const cfg = getWebflowConfig("furniture");
  const sid = String(product?.id || "").trim();
  let canonicalSlug = "";
  let webflowPricingHints = pricingHints;
  const retries = Math.max(1, parseInt(process.env.GOOGLE_MERCHANT_WAIT_FOR_WEBFLOW_SLUG_RETRIES || "4", 10) || 4);
  const delayMs = Math.max(250, parseInt(process.env.GOOGLE_MERCHANT_WAIT_FOR_WEBFLOW_SLUG_DELAY_MS || "1500", 10) || 1500);
  for (let attempt = 1; attempt <= retries; attempt++) {
    const indexed = sid && furnitureProductIndex?.byShopifyId?.get(sid);
    const indexedFd = indexed?.fieldData || {};
    const indexedSlug = String(indexedFd.slug || indexedFd["shopify-slug-2"] || "").trim();
    if (indexedSlug) {
      canonicalSlug = indexedSlug;
      break;
    }
    if (cfg?.siteId && cfg?.token && sid) {
      try {
        const existing = await findExistingWebflowEcommerceProduct(
          sid,
          null,
          cfg,
          String(product?.title || "").trim() || null
        );
        const fd = existing?.fieldData || {};
        const foundSlug = String(fd.slug || fd["shopify-slug-2"] || "").trim();
        if (foundSlug) {
          canonicalSlug = foundSlug;
          if (!webflowPricingHints) {
            const compareSlug = getFurnitureSkuCompareAtSlug();
            const skuFd = existing?.skus?.[0]?.fieldData || {};
            webflowPricingHints = {
              priceCents: webflowSkuMoneyFieldToCents(skuFd.price),
              compareAtCents: webflowSkuMoneyFieldToCents(skuFd[compareSlug]),
              previousPriceCents: null,
            };
          }
          break;
        }
      } catch (err) {
        webflowLog("warn", {
          event: "google_merchant.canonical_slug_lookup_failed",
          shopifyProductId: sid || null,
          attempt,
          retries,
          message: err?.message || String(err),
        });
      }
    }
    if (attempt < retries) await sleep(delayMs);
  }
  if (!canonicalSlug) {
    webflowLog("warn", {
      event: "google_merchant.defer_missing_canonical_slug",
      reason,
      shopifyProductId: sid || null,
      retries,
      delayMs,
      message: "Skipping Google push until Webflow canonical slug is available",
    });
    return false;
  }
  // Prefer live Webflow SKU compare-at when caller didn't pass pricing hints (e.g. full push).
  if (
    !webflowPricingHints?.compareAtCents &&
    cfg?.siteId &&
    cfg?.token &&
    sid
  ) {
    try {
      const indexed = furnitureProductIndex?.byShopifyId?.get(sid);
      const existing =
        indexed ||
        (await findExistingWebflowEcommerceProduct(
          sid,
          null,
          cfg,
          String(product?.title || "").trim() || null
        ));
      const skuFd = existing?.skus?.[0]?.fieldData || {};
      const compareSlug = getFurnitureSkuCompareAtSlug();
      const compareAtCents = webflowSkuMoneyFieldToCents(skuFd[compareSlug]);
      const priceCents = webflowSkuMoneyFieldToCents(skuFd.price);
      if (compareAtCents != null || priceCents != null) {
        webflowPricingHints = {
          ...(webflowPricingHints || {}),
          priceCents: webflowPricingHints?.priceCents ?? priceCents,
          compareAtCents: webflowPricingHints?.compareAtCents ?? compareAtCents,
        };
      }
    } catch (err) {
      webflowLog("warn", {
        event: "google_merchant.compare_at_lookup_failed",
        shopifyProductId: sid || null,
        message: err?.message || String(err),
      });
    }
  }
  const productForGoogle = { ...product, __googleCanonicalSlug: canonicalSlug };
  const payload = await buildGoogleFurnitureProductFromShopify(
    productForGoogle,
    availability,
    cache,
    webflowPricingHints
  );
  if (!payload || !payload.offerId || !payload.title) {
    webflowLog("warn", {
      event: "google_merchant.skip_invalid_payload",
      reason,
      shopifyProductId: sid || null,
      canonicalSlug: canonicalSlug || null,
      hasPayload: !!payload,
      offerId: payload?.offerId || null,
      title: payload?.title ? String(payload.title).slice(0, 80) : null,
    });
    return false;
  }
  if (!hasValidGoogleShippingWeight(payload.shippingWeight)) {
    const googleDims = getDimensionsFromProduct(product || {});
    const googleMissing = getMissingFurnitureDimensionKeys(googleDims);
    if (googleMissing.length) {
      const cacheEntry = cache ? getCacheEntry(cache, sid) : null;
      if (shouldEmailMissingFieldsForProduct(sid, cacheEntry, "furniture")) {
        await sendMissingDimensionsAlertEmail(product, googleDims, "Furniture", googleMissing);
      }
    }
    await sendGoogleFeedDataIssueEmail({
      product,
      issue: "missing_shipping_weight",
      listingUrl: payload.link || "",
      canonicalSlug,
      shippingWeight: payload.shippingWeight || null,
      reason,
    });
    webflowLog("warn", {
      event: "google_merchant.skip_missing_weight",
      reason,
      shopifyProductId: String(product?.id || ""),
      canonicalSlug,
    });
    return false;
  }
  const urlValidation = await validateGoogleListingUrlWithRetry(payload.link, canonicalSlug);
  if (!urlValidation.ok) {
    await sendGoogleFeedDataIssueEmail({
      product,
      issue: "invalid_listing_url",
      listingUrl: payload.link || "",
      canonicalSlug,
      shippingWeight: payload.shippingWeight || null,
      reason: `${reason}:${urlValidation.reason}`,
    });
    webflowLog("warn", {
      event: "google_merchant.skip_invalid_url",
      reason,
      urlReason: urlValidation.reason,
      shopifyProductId: String(product?.id || ""),
      canonicalSlug,
      listingUrl: payload.link || null,
    });
    return false;
  }
  try {
    await googleMerchantInsertProduct(payload);
    clearGoogleGuardEmailSentIds(String(product?.id || ""));
    webflowLog("info", {
      event: "google_merchant.upsert_ok",
      reason,
      shopifyProductId: String(product?.id || ""),
      offerId: payload.offerId,
      canonicalSlug: canonicalSlug || null,
      availability,
    });
    return true;
  } catch (err) {
    webflowLog("error", {
      event: "google_merchant.upsert_failed",
      reason,
      shopifyProductId: String(product?.id || ""),
      offerId: payload.offerId,
      availability,
      status: err?.response?.status ?? null,
      message: err?.response?.data?.error?.message || err.message,
    });
    return false;
  }
}

async function buildGoogleFurnitureOutOfStockFromWebflow(existing) {
  const fd = existing?.fieldData || {};
  const slug = String(fd["shopify-slug-2"] || fd.slug || "").trim();
  if (!isCanonicalFurnitureSlug(slug)) return null;
  const offerId = googleOfferIdFromSlugOrHandle(slug, fd["shopify-product-id"] || existing?.id);
  const description = formatGoogleFurnitureDescription(fd.description || fd["main-description-2"] || "", fd.name || "");
  let weight = extractGoogleWeightFromText(description);
  weight = await completeGoogleWeightWithAi({
    title: fd.name || "",
    description,
    shippingWeight: weight,
  });
  weight = ensureGoogleShippingWeight(weight);
  let dims = extractGoogleDimsFromText(`${fd.name || ""}\n${description}`);
  dims = await completeGoogleDimsWithAi({
    title: fd.name || "",
    description,
    dims,
  });
  dims = applyGoogleDimFallback(dims);
  const sid = String(fd["shopify-product-id"] || "").trim();
  const rawPrice = existing?.skus?.[0]?.fieldData?.price?.value;
  const currentPriceCents = Number.isFinite(Number(rawPrice)) ? Math.round(Number(rawPrice)) : null;
  const compareSlug = getFurnitureSkuCompareAtSlug();
  const compareAtCents = webflowSkuMoneyFieldToCents(existing?.skus?.[0]?.fieldData?.[compareSlug]);
  const pricing = resolveGoogleSalePricing({
    currentPriceCents,
    shopifyProductId: sid || null,
    compareAtCents,
    cacheEntry: null,
  });
  const payload = {
    offerId,
    title: String(fd.name || "").trim(),
    description,
    link: listingFurnitureProductUrlFromSlug(slug) || null,
    imageLink: "",
    additionalImageLinks: [],
    contentLanguage: String(process.env.GOOGLE_MERCHANT_CONTENT_LANGUAGE || "en").trim() || "en",
    targetCountry: String(process.env.GOOGLE_MERCHANT_TARGET_COUNTRY || "US").trim() || "US",
    channel: "online",
    availability: "out of stock",
    condition: "used",
    price: pricing.price,
    brand: String(fd.brand || process.env.GOOGLE_MERCHANT_BRAND_FALLBACK || "Lost and Found Resale").trim(),
    identifierExists: false,
    googleProductCategory:
      String(process.env.GOOGLE_MERCHANT_FURNITURE_CATEGORY || "436").trim() || "436",
    shippingWeight: weight,
  };
  if (pricing.salePrice) payload.salePrice = pricing.salePrice;
  Object.assign(payload, dims);
  return payload;
}

async function syncGoogleMerchantFurnitureOutOfStockFromWebflow(existing, reason = "mark_sold") {
  if (!googleMerchantEnabled()) return false;
  const payload = await buildGoogleFurnitureOutOfStockFromWebflow(existing);
  if (!payload || !payload.offerId || !payload.title) return false;
  const pseudoProduct = {
    id: existing?.fieldData?.["shopify-product-id"] || existing?.id || "",
    title: payload.title,
  };
  if (!hasValidGoogleShippingWeight(payload.shippingWeight)) {
    await sendGoogleFeedDataIssueEmail({
      product: pseudoProduct,
      issue: "missing_shipping_weight",
      listingUrl: payload.link || "",
      canonicalSlug: String(existing?.fieldData?.["shopify-slug-2"] || existing?.fieldData?.slug || "").trim(),
      shippingWeight: payload.shippingWeight || null,
      reason,
    });
    return false;
  }
  const urlValidation = await validateGoogleListingUrlWithRetry(
    payload.link,
    String(existing?.fieldData?.["shopify-slug-2"] || existing?.fieldData?.slug || "").trim()
  );
  if (!urlValidation.ok) {
    await sendGoogleFeedDataIssueEmail({
      product: pseudoProduct,
      issue: "invalid_listing_url",
      listingUrl: payload.link || "",
      canonicalSlug: String(existing?.fieldData?.["shopify-slug-2"] || existing?.fieldData?.slug || "").trim(),
      shippingWeight: payload.shippingWeight || null,
      reason: `${reason}:${urlValidation.reason}`,
    });
    return false;
  }
  try {
    await googleMerchantInsertProduct(payload);
    clearGoogleGuardEmailSentIds(String(pseudoProduct?.id || ""));
    webflowLog("info", {
      event: "google_merchant.mark_out_of_stock_ok",
      reason,
      webflowId: existing?.id || null,
      offerId: payload.offerId,
    });
    return true;
  } catch (err) {
    webflowLog("error", {
      event: "google_merchant.mark_out_of_stock_failed",
      reason,
      webflowId: existing?.id || null,
      offerId: payload.offerId,
      status: err?.response?.status ?? null,
      message: err?.response?.data?.error?.message || err.message,
    });
    return false;
  }
}

async function deleteGoogleMerchantFurnitureByOfferId(offerId, reason = "delete") {
  if (!googleMerchantEnabled()) return false;
  const cfg = getGoogleMerchantConfig();
  if (!cfg.merchantId) return false;
  const oid = String(offerId || "").trim();
  if (!oid) return false;
  try {
    const token = await getGoogleMerchantAccessToken();
    if (!token) return false;
    const lang = String(process.env.GOOGLE_MERCHANT_CONTENT_LANGUAGE || "en").trim() || "en";
    const country =
      String(process.env.GOOGLE_MERCHANT_TARGET_COUNTRY || "US").trim().toUpperCase() || "US";

    let productId;
    let url;
    let params;
    if (cfg.apiMode === "content") {
      productId = `online:${lang}:${country}:${oid}`;
      url = `https://shoppingcontent.googleapis.com/content/v2.1/${encodeURIComponent(
        cfg.merchantId
      )}/products/${encodeURIComponent(productId)}`;
      params = undefined;
    } else {
      if (!cfg.dataSource) {
        webflowLog("error", {
          event: "google_merchant.delete_failed",
          reason,
          offerId: oid,
          message: "GOOGLE_MERCHANT_DATA_SOURCE missing",
        });
        return false;
      }
      productId = encodeMerchantProductInputId(lang, country, oid);
      url = `https://merchantapi.googleapis.com/products/v1/accounts/${encodeURIComponent(
        cfg.merchantId
      )}/productInputs/${encodeURIComponent(productId)}`;
      params = { dataSource: cfg.dataSource };
    }

    await axios.delete(url, {
      params,
      headers: { Authorization: `Bearer ${token}`, accept: "application/json" },
      timeout: 30000,
    });
    webflowLog("info", {
      event: "google_merchant.delete_ok",
      reason,
      offerId: oid,
      productId,
      apiMode: cfg.apiMode,
    });
    return true;
  } catch (err) {
    const status = err?.response?.status;
    if (status === 404) {
      webflowLog("info", { event: "google_merchant.delete_already_gone", reason, offerId: oid });
      return true;
    }
    webflowLog("error", {
      event: "google_merchant.delete_failed",
      reason,
      offerId: oid,
      status: status ?? null,
      message: err?.response?.data?.error?.message || err.message,
    });
    return false;
  }
}

/**
 * Public base URL for luxury/handbag product links (no trailing slash).
 * Matches the live Shopify/handbags storefront, e.g.
 * https://www.lostandfoundhandbags.com/shop/gucci-sherry-line-vintage-brown-leather-portfolio-clutch-as-is-a6066
 * Override with LISTING_LUXURY_URL_PREFIX (no trailing slash), e.g. https://www.lostandfoundhandbags.com/shop
 */
function getLuxuryListingPublicBaseUrl() {
  const fromEnv = (process.env.LISTING_LUXURY_URL_PREFIX || "").trim().replace(/\/$/, "");
  if (fromEnv) return fromEnv;
  return "https://www.lostandfoundhandbags.com/shop";
}

/** When luxury + furniture both match, nudge toward luxury CMS for handbag-like search text. */
function luxuryListingWinnerBoost(rawQuery) {
  const q = normalizeProductNameForIndex(rawQuery);
  if (!q) return 0;
  const hints = [
    "handbag",
    "handbags",
    "clutch",
    "wallet",
    "wallets",
    "tote",
    "totes",
    "crossbody",
    "hobo",
    "satchel",
    "duffel",
    "luggage",
    "backpack",
    "backpacks",
    "gucci",
    "chanel",
    "prada",
    "fendi",
    "dior",
    "ysl",
    "versace",
    "burberry",
    "vuitton",
    "louis",
    "goyard",
    "balenciaga",
    "hermes",
    "celine",
    "bottega",
    "chloe",
    "miumiu",
    "valentino",
    "saint laurent",
    "louboutin",
    "michael kors",
    "kate spade",
  ];
  for (const t of hints) {
    if (q.includes(t.trim())) return 200;
  }
  return 0;
}

/** Query tokens this long must appear as substrings in the candidate title (unless stopword), or score is 0. Prevents shared "Design Within Reach Roll & Hill …" from always picking the first catalog hit (e.g. pendant vs chandelier). Override with LISTING_SEARCH_REQUIRED_TOKEN_LEN (3–8). */
const LISTING_SEARCH_REQUIRED_TOKEN_LEN = (() => {
  const n = parseInt(process.env.LISTING_SEARCH_REQUIRED_TOKEN_LEN || "4", 10);
  if (!Number.isFinite(n)) return 4;
  return Math.min(8, Math.max(3, n));
})();

const LISTING_SEARCH_QUERY_TOKEN_STOP = new Set([
  "with",
  "from",
  "that",
  "this",
  "your",
  "and",
  "for",
  "are",
  "was",
  "were",
  "the",
  "you",
  "our",
  "inch",
  "inches",
  "wide",
  "deep",
  "tall",
  "high",
  "long",
  "each",
  "sale",
]);

function listingQueryTokenRequiresNameMatch(t) {
  if (!t || t.length < LISTING_SEARCH_REQUIRED_TOKEN_LEN) return false;
  if (LISTING_SEARCH_QUERY_TOKEN_STOP.has(t)) return false;
  if (/^\d+$/.test(t)) return false;
  if (/^\d+x\d+$/i.test(t)) return false;
  if (/^\d+x\d+x\d+[a-z0-9]*$/i.test(t)) return false;
  if (/^\d{1,3}x\d{1,3}/i.test(t)) return false;
  return true;
}

/** Longest run of matching characters from the start of q against n (case-normalized strings). */
function listingLongestPrefixCharMatch(q, n) {
  const lim = Math.min(q.length, n.length);
  let k = 0;
  while (k < lim && q[k] === n[k]) k += 1;
  return k;
}

/** True if newName should replace oldName when scores are equal (Webflow scan tie-break). */
function listingSearchTiePrefer(q, newName, oldName) {
  const n0 = normalizeProductNameForIndex(newName);
  const n1 = normalizeProductNameForIndex(oldName);
  const p0 = listingLongestPrefixCharMatch(q, n0);
  const p1 = listingLongestPrefixCharMatch(q, n1);
  if (p0 !== p1) return p0 > p1;
  if (n0.length !== n1.length) return n0.length > n1.length;
  return n0 < n1;
}

/**
 * Score 0 = no match. Higher = better. 1000 = exact normalized title match.
 * Used to pick one listing when searching Webflow luxury CMS + furniture ecommerce.
 */
function listingTitleSearchScore(rawQuery, rawName) {
  const qStrict = normalizeProductNameForIndex(rawQuery);
  const nStrict = normalizeProductNameForIndex(rawName);
  if (!qStrict || !nStrict) return 0;
  if (qStrict === nStrict) return 1000;

  const q = normalizeProductTitleForLooseMatch(rawQuery);
  const n = normalizeProductTitleForLooseMatch(rawName);
  if (!q || !n) return 0;
  if (q === n) return 1000;

  const qTokens = q.split(/\s+/).filter(Boolean);
  const required = qTokens.filter(listingQueryTokenRequiresNameMatch);
  if (required.length > 0) {
    for (const t of required) {
      if (!n.includes(t)) return 0;
    }
  }

  let base;
  if (n.includes(q) || q.includes(n)) {
    base = 850;
    if (n.includes(q) && q.length >= 8) {
      base += Math.min(50, Math.floor(q.length / 5));
    }
  } else {
    const qt = qTokens;
    if (!qt.length) return 0;
    let hits = 0;
    for (const t of qt) {
      if (n.split(" ").includes(t)) hits += 1;
      else if (n.includes(t)) hits += 0.75;
    }
    if (hits <= 0) return 0;
    const ratio = hits / qt.length;
    base = Math.round(200 + hits * 100 + ratio * 400);
  }

  const prefix = listingLongestPrefixCharMatch(q, n);
  const tie = Math.min(55, Math.floor(prefix / 3));
  return Math.min(999, base + tie);
}

function luxuryFieldDataImageUrls(fd) {
  if (!fd || typeof fd !== "object") return [];
  const urls = [];
  const u0 = webflowListingAssetUrl(fd["featured-image"]);
  if (u0) urls.push(u0);
  for (let slot = 1; slot <= LUXURY_CMS_GALLERY_IMAGE_COUNT; slot++) {
    const u = webflowListingAssetUrl(fd[luxuryCmsGalleryImageSlug(slot)]);
    if (u) urls.push(u);
  }
  return urls;
}

function furnitureSkuFieldDataImageUrls(skuFd) {
  if (!skuFd || typeof skuFd !== "object") return [];
  const urls = [];
  const main = webflowListingAssetUrl(skuFd["main-image"]);
  if (main) urls.push(main);
  const more = skuFd["more-images"];
  if (Array.isArray(more)) {
    for (const m of more) {
      const u = webflowListingAssetUrl(m);
      if (u) urls.push(u);
    }
  }
  return urls;
}

function shopifyProductHasDisplayImages(product) {
  const imgs = product?.images;
  if (!Array.isArray(imgs) || imgs.length === 0) return false;
  return imgs.some((i) => i?.src && String(i.src).trim());
}

/** Shopify has images but Furniture CMS default SKU has no image URLs Webflow can use. */
async function furnitureCmsNeedsSkuImageRepairFromShopify(product, cmsProductItem, config) {
  if (isFurnitureSoldOrMarkingSold({ webflowProduct: cmsProductItem, shopifyProduct: product })) return false;
  if (!shopifyProductHasDisplayImages(product)) return false;
  if (!cmsProductItem?.id || !config?.skuCollectionId || !config?.token) return false;
  const sku =
    furnitureSkuIndex?.byProductId?.get(String(cmsProductItem.id)) ||
    (await findExistingSkuByProductId(config.skuCollectionId, cmsProductItem.id, config.token));
  if (!sku) return true;
  return furnitureSkuFieldDataImageUrls(sku.fieldData || {}).length === 0;
}

/** Shopify has images but Furniture ecommerce default SKU has no image URLs Webflow can use. */
function furnitureEcommerceNeedsImageRepairFromShopify(product, ecommerceProduct) {
  if (isFurnitureSoldOrMarkingSold({ webflowProduct: ecommerceProduct, shopifyProduct: product })) {
    return false;
  }
  const furnSiteId = getWebflowConfig("furniture")?.siteId;
  if (furnSiteId && ecommerceProduct?.id && isSkuImageImportBlocked(furnSiteId, ecommerceProduct.id)) {
    return false;
  }
  if (!shopifyProductHasDisplayImages(product)) return false;
  const skuFd = ecommerceProduct?.skus?.[0]?.fieldData;
  return furnitureSkuFieldDataImageUrls(skuFd).length === 0;
}

function shopifyPrimaryPriceCents(product) {
  const price = product?.variants?.[0]?.price;
  if (price == null || price === "") return null;
  const n = parseFloat(price);
  return Number.isFinite(n) ? Math.round(n * 100) : null;
}

/** Furniture ecommerce price/compare-at live on SKU; detect drift from Shopify. */
function furnitureEcommerceNeedsSkuPriceSyncFromShopify(product, ecommerceProduct) {
  if (isFurnitureSoldOrMarkingSold({ webflowProduct: ecommerceProduct, shopifyProduct: product })) {
    return false;
  }
  const desiredCents = shopifyPrimaryPriceCents(product);
  if (desiredCents == null) return false;
  const skuFd = ecommerceProduct?.skus?.[0]?.fieldData;
  if (!skuFd) return true;
  const webflowPriceCents = webflowSkuMoneyFieldToCents(skuFd.price);
  if (webflowPriceCents == null) return true;
  return webflowPriceCents !== desiredCents;
}

async function repairFurnitureEcommerceSkuPriceIfNeeded(product, existing, config, logEvent) {
  if (!existing?.id || !furnitureUsesEcommerceApi(config)) return false;
  let live = existing;
  if (!live?.skus?.[0]?.fieldData?.price && config?.siteId && config?.token) {
    const fetched = await getWebflowEcommerceProductById(config.siteId, existing.id, config.token);
    if (fetched) live = fetched;
  }
  if (!furnitureEcommerceNeedsSkuPriceSyncFromShopify(product, live)) return false;
  webflowLog("info", {
    event: logEvent,
    shopifyProductId: product?.id,
    productTitle: (product?.title || "").slice(0, 120),
    webflowId: existing.id,
    shopifyPriceCents: shopifyPrimaryPriceCents(product),
    webflowPriceCents: webflowSkuMoneyFieldToCents(live?.skus?.[0]?.fieldData?.price),
    message: "Shopify SKU price differs from Webflow; forcing ecommerce SKU sync (markdown/compare-at)",
  });
  await syncFurnitureEcommerceSku(product, live.id, config);
  return true;
}

/** Count non-empty luxury CMS image slots (featured + image-1..12). */
function luxuryCmsImageSlotCount(cmsItem) {
  return luxuryFieldDataImageUrls(cmsItem?.fieldData).length;
}

/**
 * Luxury CMS needs an image rewrite from Shopify when:
 * - CMS has no images, or
 * - CMS has a different slot count than Shopify (leftover IMAGE 10/11 dupes after exact-gallery), or
 * - forceImages was requested.
 */
function luxuryCmsNeedsImageRepairFromShopify(product, cmsItem, { forceImages = false } = {}) {
  if (luxuryCmsImageSyncShouldSkip(cmsItem, product)) return false;
  if (!shopifyProductHasDisplayImages(product)) return false;
  if (forceImages) return true;
  const shopifyCount = (product.images || []).filter((i) => i?.src && String(i.src).trim()).length;
  const cmsCount = luxuryCmsImageSlotCount(cmsItem);
  if (cmsCount === 0) return true;
  // Extra or missing CMS slots vs Shopify (omit-on-PATCH leaves leftovers forever).
  if (cmsCount !== shopifyCount) return true;
  return false;
}

/** Keep nulls on luxury image slugs so Webflow PATCH clears leftover gallery slots. */
function stripNullFieldDataValuesKeepLuxuryImageNulls(fieldData) {
  if (!fieldData || typeof fieldData !== "object") return fieldData;
  const keep = new Set(luxuryCmsRemoteImageFieldSlugs());
  // Also allow clearing the legacy image-6 slug when schema uses image-6-2.
  keep.add("image-6");
  const out = { ...fieldData };
  for (const key of Object.keys(out)) {
    if (out[key] == null && !keep.has(key)) delete out[key];
  }
  return out;
}

/** PATCH luxury CMS item: (re)push featured-image + image-1..12; null clears empty slots. */
async function patchLuxuryCmsImagesFromShopify(product, existing, config, { bustCache = false } = {}) {
  if (!config?.collectionId || !config?.token || !existing?.id) return;
  if (!luxuryCmsGalleryImageSlugs?.length) await loadLuxuryCmsGalleryImageFieldSlugs();
  let allImages = (product.images || []).map((img) => img?.src).filter((u) => u && String(u).trim());
  if (!allImages.length) return;
  if (bustCache) {
    const token = `wf_refresh=${Date.now()}`;
    allImages = allImages.map((src) => `${src}${src.includes("?") ? "&" : "?"}${token}`);
  }
  // Only send image fields — avoid rewriting unrelated CMS text in a repair pass.
  const imageFd = {};
  applyLuxuryCmsImagesFromShopifyUrlList(imageFd, allImages);
  const url = `https://api.webflow.com/v2/collections/${config.collectionId}/items/${existing.id}`;
  await axios.patch(
    url,
    { fieldData: stripNullFieldDataValuesKeepLuxuryImageNulls(imageFd) },
    { headers: { Authorization: `Bearer ${config.token}`, "Content-Type": "application/json" } }
  );
}

function getListingSearchMinScore() {
  const n = parseInt(process.env.LISTING_SEARCH_MIN_SCORE || "350", 10);
  return Number.isFinite(n) && n > 0 ? n : 350;
}

/**
 * Freight Find Item + /api/listing: reuse the warm catalog in memory.
 * If a complete index exists, return it immediately (even if TTL expired) and
 * refresh in the background. Never live-paginate Webflow on every customer click.
 */
async function getLuxuryItemIndexForListingSearch({ fresh = false } = {}) {
  if (fresh) return loadLuxuryItemIndex({ force: true });
  if (luxuryItemIndex?.complete) {
    if (Date.now() - luxuryItemIndexLoadedAt >= WEBFLOW_INDEX_TTL_MS) {
      void loadLuxuryItemIndex({ force: true }).catch((err) => {
        webflowLog("warn", {
          event: "listing_search.luxury_index_refresh_failed",
          message: err?.message || String(err),
        });
      });
    }
    return luxuryItemIndex;
  }
  return loadLuxuryItemIndex();
}

async function getFurnitureProductIndexForListingSearch({ fresh = false } = {}) {
  if (fresh) return loadFurnitureProductIndex({ force: true });
  if (furnitureProductIndex?.complete) {
    if (Date.now() - furnitureProductIndexLoadedAt >= WEBFLOW_INDEX_TTL_MS) {
      void loadFurnitureProductIndex({ force: true }).catch((err) => {
        webflowLog("warn", {
          event: "listing_search.furniture_index_refresh_failed",
          message: err?.message || String(err),
        });
      });
    }
    return furnitureProductIndex;
  }
  return loadFurnitureProductIndex();
}

function considerListingSearchHit(query, name, score, best, extra) {
  if (score <= 0) return best;
  if (
    !best ||
    score > best.score ||
    (score === best.score && listingSearchTiePrefer(query, name, best.name || ""))
  ) {
    return { score, name, ...extra };
  }
  return best;
}

function findBestLuxuryListingInIndex(query, index, options = {}) {
  if (!index) return null;
  const includeArchived = options.includeArchived === true;
  const nameKey = normalizeProductNameForIndex(query);
  if (nameKey && index.byName?.has(nameKey)) {
    const item = index.byName.get(nameKey);
    if (item && (includeArchived || item.isArchived !== true)) {
      const fd = item.fieldData || {};
      const name = fd.name ?? "";
      const score = listingTitleSearchScore(query, name);
      if (score >= 1000) return { score, fd, name, item };
    }
  }
  let best = null;
  const seen = new Set();
  for (const map of [index.byName, index.byShopifyId, index.bySlug, index.byUrl]) {
    if (!map) continue;
    for (const item of map.values()) {
      if (!item || seen.has(item)) continue;
      if (!includeArchived && item.isArchived === true) continue;
      seen.add(item);
      const fd = item.fieldData || {};
      const name = fd.name ?? "";
      const score = listingTitleSearchScore(query, name);
      best = considerListingSearchHit(query, name, score, best, { fd, item });
      if (best?.score >= 1000) return best;
    }
  }
  return best;
}

function findBestFurnitureListingInIndex(query, index, options = {}) {
  if (!index) return null;
  const includeArchived = options.includeArchived === true;
  const nameKey = normalizeProductNameForIndex(query);
  if (nameKey && index.byName?.has(nameKey)) {
    const product = index.byName.get(nameKey);
    if (product && (includeArchived || product.isArchived !== true)) {
      const fd = product.fieldData || {};
      const name = fd.name ?? product.name ?? "";
      const score = listingTitleSearchScore(query, name);
      if (score >= 1000) {
        return { score, product, fd, skus: product.skus || [], name };
      }
    }
  }
  let best = null;
  const seen = new Set();
  for (const map of [index.byName, index.byShopifyId, index.bySlug, index.byUrl]) {
    if (!map) continue;
    for (const product of map.values()) {
      if (!product || seen.has(product)) continue;
      if (!includeArchived && product.isArchived === true) continue;
      seen.add(product);
      const fd = product.fieldData || {};
      const name = fd.name ?? product.name ?? "";
      const score = listingTitleSearchScore(query, name);
      best = considerListingSearchHit(query, name, score, best, {
        product,
        fd,
        skus: product.skus || [],
      });
      if (best?.score >= 1000) return best;
    }
  }
  return best;
}

async function scanLuxuryCmsForListingSearch(query, options = {}) {
  const config = getWebflowConfig("luxury");
  if (!config.collectionId || !config.token) return null;
  const index = await getLuxuryItemIndexForListingSearch({ fresh: options.fresh === true });
  return findBestLuxuryListingInIndex(query, index, {
    includeArchived: options.includeArchived === true,
  });
}

async function scanFurnitureEcommerceForListingSearch(query, options = {}) {
  const config = getWebflowConfig("furniture");
  if (!config.siteId || !config.token) return null;
  const index = await getFurnitureProductIndexForListingSearch({ fresh: options.fresh === true });
  return findBestFurnitureListingInIndex(query, index, {
    includeArchived: options.includeArchived === true,
  });
}

function listingDimInches(value) {
  if (value == null || value === "") return null;
  if (typeof value === "object") {
    const n = Number(value.value ?? value.amount ?? value.inches ?? value.in);
    return Number.isFinite(n) && n > 0 ? n : null;
  }
  const n = Number(String(value).replace(/[^0-9.]+/g, ""));
  return Number.isFinite(n) && n > 0 ? n : null;
}

function listingDimsFromFieldData(fd = {}, skuFd = {}) {
  const width =
    listingDimInches(skuFd.width) ??
    listingDimInches(fd.width) ??
    listingDimInches(fd["item-width"]) ??
    listingDimInches(fd.item_width);
  const height =
    listingDimInches(skuFd.height) ??
    listingDimInches(fd.height) ??
    listingDimInches(fd["item-height"]) ??
    listingDimInches(fd.item_height);
  const depth =
    listingDimInches(skuFd.length) ??
    listingDimInches(skuFd.depth) ??
    listingDimInches(fd.depth) ??
    listingDimInches(fd.length) ??
    listingDimInches(fd["item-depth"]) ??
    listingDimInches(fd.item_depth);
  return { width, height, depth };
}

function mapLuxuryListingSearchHit(hit) {
  const fd = hit.fd;
  const itemFd = hit.item?.fieldData && typeof hit.item.fieldData === "object" ? hit.item.fieldData : {};
  const slug = String(
    itemFd.slug || fd.slug || hit.item?.slug || fd["shopify-slug-2"] || ""
  ).trim();
  const title = stripNoLongerAvailableSuffix(fd.name || "");
  const price = formatLuxuryListingPrice(fd.price);
  const description = stripListingDescriptionHtml(String(fd.description || ""));
  const images = luxuryFieldDataImageUrls(fd);
  const base = getLuxuryListingPublicBaseUrl();
  const productUrl = slug ? `${base}/${slug}` : null;
  const vendor = String(fd.brand || itemFd.brand || "").trim();
  const luxuryGoodsCategory = luxuryGoodsCategoryFromWebflowLuxuryFd(fd);
  const weight = resolveListingWeightLb(
    { description, title, tags: [] },
    {
      weight: fd.weight ?? itemFd.weight,
      weight_lbs: fd.weight_lbs ?? fd["weight-lbs"],
      estimated_weight: fd.estimated_weight ?? fd["estimated-weight"],
      shipping_weight: fd.shipping_weight ?? fd["shipping-weight"],
      fieldData: fd,
    }
  );
  const dims = listingDimsFromFieldData(fd, itemFd);
  const sold = webflowListingLooksSold({ fieldData: fd }, "luxury");
  return {
    title,
    price,
    description,
    images,
    handle: slug || null,
    productUrl,
    shopifyOnlineUrl: null,
    vertical: "luxury",
    vendor: vendor || null,
    luxuryGoodsCategory,
    weight,
    width: dims.width,
    depth: dims.depth,
    height: dims.height,
    freight_class: fd.freight_class ?? fd.freightClass ?? itemFd.freight_class ?? null,
    sold,
  };
}

async function mapFurnitureListingSearchHit(hit, config, options = {}) {
  const { product, fd } = hit;
  let skus = hit.skus ?? [];
  let skuFd = skus[0]?.fieldData;
  let images = furnitureSkuFieldDataImageUrls(skuFd);
  // Freight Find Item must fill in ~1s from the warm catalog. Extra product-by-id
  // image fetches wait until includeImages=1 (Chrome / social helpers).
  if (images.length === 0 && product?.id && options.fetchMissingImages === true && config?.siteId && config?.token) {
    const full = await getWebflowEcommerceProductById(config.siteId, product.id, config.token);
    if (full) {
      skus = full.skus ?? [];
      skuFd = skus[0]?.fieldData;
      images = furnitureSkuFieldDataImageUrls(skuFd);
    }
  }
  const slug = String(fd.slug || fd["shopify-slug-2"] || "").trim();
  const title = stripNoLongerAvailableSuffix(fd.name || product.name || "");
  const description = stripListingDescriptionHtml(String(fd["main-description-2"] || fd.description || ""));
  const cents = webflowSkuMoneyFieldToCents(skuFd?.price);
  const price = formatSkuCentsAsListingPrice(cents);
  const vendor = String(fd.brand || "").trim();
  const weight = resolveListingWeightLb(
    { description, title, tags: [] },
    {
      weight: skuFd?.weight,
      shipping_weight: skuFd?.["shipping-weight"] ?? skuFd?.shippingWeight,
      estimated_weight: fd.estimated_weight ?? fd["estimated-weight"],
      skuFd,
      fieldData: fd,
    }
  );
  const dims = listingDimsFromFieldData(fd, skuFd || {});
  const sold = webflowListingLooksSold(
    { fieldData: fd, skus },
    "furniture"
  );
  return {
    title,
    price,
    description,
    images,
    handle: slug || null,
    productUrl: listingFurnitureProductUrlFromSlug(slug),
    shopifyOnlineUrl: null,
    vertical: "furniture",
    vendor: vendor || null,
    luxuryGoodsCategory: null,
    weight,
    width: dims.width,
    depth: dims.depth,
    height: dims.height,
    freight_class: fd.freight_class ?? fd.freightClass ?? skuFd?.freight_class ?? null,
    sold,
  };
}

/** Resolve a CMS/ecommerce listing by public slug/handle. */
async function searchWebflowListingBySlug(slug) {
  const key = String(slug || "").trim();
  if (!key) return null;
  const furnCfg = getWebflowConfig("furniture");
  if (furnCfg.siteId && furnCfg.token) {
    if (!furnitureProductIndex?.complete) {
      try {
        await loadFurnitureProductIndex();
      } catch {
        /* continue */
      }
    }
    const entry = furnitureProductIndex?.bySlug?.get(key);
    if (entry) {
      return mapFurnitureListingSearchHit(
        { product: entry, fd: entry.fieldData || {}, skus: entry.skus || [] },
        furnCfg
      );
    }
  }
  const luxCfg = getWebflowConfig("luxury");
  if (luxCfg.collectionId && luxCfg.token) {
    if (!luxuryItemIndex?.complete) {
      try {
        await loadLuxuryItemIndex();
      } catch {
        /* continue */
      }
    }
    const luxItem = luxuryItemIndex?.bySlug?.get(key);
    if (luxItem) {
      const fd = luxItem.fieldData || {};
      return mapLuxuryListingSearchHit({ item: luxItem, fd, score: 1000 });
    }
  }
  return null;
}

/** Exact map hit, or the one catalog row stored as CODE-digits. */
function catalogEntryForListingSku(bySku, skuKey) {
  if (!bySku || !skuKey) return null;
  const exact = bySku.get(skuKey);
  if (exact) return exact;
  const candidates = [];
  for (const [stored, entry] of bySku.entries()) {
    candidates.push({ sku: stored, entry });
  }
  return pickListingSkuMatch(candidates, skuKey)?.entry || null;
}

/** Resolve a warm-catalog row by the SKU already stored on the product or its Webflow SKU. */
async function searchWebflowListingBySku(sku) {
  const key = normalizeListingSkuKey(sku);
  if (!key) return null;
  const furnCfg = getWebflowConfig("furniture");
  if ((furnCfg.siteId || furnCfg.collectionId) && furnCfg.token) {
    if (!furnitureProductIndex?.complete) {
      try {
        await loadFurnitureProductIndex();
      } catch {
        /* continue */
      }
    }
    const entry = catalogEntryForListingSku(furnitureProductIndex?.bySku, key);
    if (entry) {
      return mapFurnitureListingSearchHit(
        { product: entry, fd: entry.fieldData || {}, skus: entry.skus || [] },
        furnCfg
      );
    }
  }
  const luxCfg = getWebflowConfig("luxury");
  if (luxCfg.collectionId && luxCfg.token) {
    if (!luxuryItemIndex?.complete) {
      try {
        await loadLuxuryItemIndex();
      } catch {
        /* continue */
      }
    }
    const luxItem = catalogEntryForListingSku(luxuryItemIndex?.bySku, key);
    if (luxItem) {
      const fd = luxItem.fieldData || {};
      return mapLuxuryListingSearchHit({ item: luxItem, fd, score: 1000 });
    }
  }
  return null;
}

/**
 * Best-effort title search across Luxury CMS + Furniture ecommerce (same JSON shape as Shopify listing).
 * @param {string} name
 * @param {{ includeArchived?: boolean, fresh?: boolean }} [options]
 */
async function searchWebflowListing(name, options = {}) {
  const q = String(name || "").trim();
  if (!q) return null;
  const luxCfg = getWebflowConfig("luxury");
  const furnCfg = getWebflowConfig("furniture");
  const canLux = !!(luxCfg.collectionId && luxCfg.token);
  const canFurn = !!(furnCfg.siteId && furnCfg.token);
  if (!canLux && !canFurn) {
    throw new Error(
      "Webflow listing search not configured (set WEBFLOW_COLLECTION_ID + WEBFLOW_TOKEN and/or RESALE_WEBFLOW_SITE_ID + RESALE_TOKEN)"
    );
  }
  const minScore = getListingSearchMinScore();
  const scanOpts = {
    fresh: options.fresh === true,
    includeArchived: options.includeArchived === true,
  };
  const [luxRes, furnRes] = await Promise.allSettled([
    canLux ? scanLuxuryCmsForListingSearch(q, scanOpts) : Promise.resolve(null),
    canFurn ? scanFurnitureEcommerceForListingSearch(q, scanOpts) : Promise.resolve(null),
  ]);
  const luxHit = luxRes.status === "fulfilled" ? luxRes.value : null;
  const furnHit = furnRes.status === "fulfilled" ? furnRes.value : null;
  if (luxRes.status === "rejected") {
    webflowLog("warn", {
      event: "listing_search.webflow_luxury_failed",
      query: q.slice(0, 120),
      message: luxRes.reason?.message || String(luxRes.reason || "unknown"),
    });
  }
  if (furnRes.status === "rejected") {
    webflowLog("warn", {
      event: "listing_search.webflow_furniture_failed",
      query: q.slice(0, 120),
      message: furnRes.reason?.message || String(furnRes.reason || "unknown"),
    });
  }
  if (luxRes.status === "rejected" && furnRes.status === "rejected") {
    throw new Error("Webflow listing search failed (luxury + furniture endpoints unavailable)");
  }
  const luxOk = luxHit && luxHit.score >= minScore;
  const furnOk = furnHit && furnHit.score >= minScore;
  if (!luxOk && !furnOk) return null;
  const luxAdj = luxOk ? luxHit.score + luxuryListingWinnerBoost(q) : 0;
  if (luxOk && furnOk) {
    if (furnHit.score > luxAdj) return await mapFurnitureListingSearchHit(furnHit, furnCfg);
    if (luxAdj > furnHit.score) return mapLuxuryListingSearchHit(luxHit);
    return mapLuxuryListingSearchHit(luxHit);
  }
  if (luxOk) return mapLuxuryListingSearchHit(luxHit);
  return await mapFurnitureListingSearchHit(furnHit, furnCfg);
}

/**
 * Freight Find Item: when Shopify misses (sold / deleted), hit the warm Webflow catalog by name/slug.
 * Includes archived rows so recently sold pieces still resolve for shipping quotes.
 */
async function searchCachedListingFallback(searchName, lookup = {}) {
  const q = String(searchName || "").trim();
  const skuValue = lookup?.kind === "sku" ? lookup.value : "";
  if (!q && !(lookup?.kind === "slug" && lookup.value) && !skuValue) return null;
  try {
    if (skuValue && listingSkuSkipsTitleFallback(lookup)) {
      const bySku = await searchWebflowListingBySku(skuValue);
      if (bySku) return { listing: bySku, via: "webflow_sku_cache" };
      return null;
    }
    if (lookup?.kind === "slug" && lookup.value) {
      const bySlug = await searchWebflowListingBySlug(lookup.value);
      if (bySlug) return { listing: bySlug, via: "webflow_slug_cache" };
    }
    if (!q) return null;
    const byName = await searchWebflowListing(q, { includeArchived: true });
    if (byName) return { listing: byName, via: "webflow_name_cache" };
  } catch (err) {
    webflowLog("warn", {
      event: "api.listing.cache_fallback_failed",
      query: q.slice(0, 120),
      message: err?.message || String(err),
    });
  }
  return null;
}

/* ======================================================
   ROUTES
====================================================== */
app.get("/", (req, res) => {
  res.send(
    "Lost & Found — Clean Sync Server (No Duplicates, Sold Logic Fixed, Deep Scan Matcher + Logging)"
  );
});

// Lightweight build/deploy probe. Render injects RENDER_GIT_COMMIT/RENDER_GIT_BRANCH
// at build time, so hitting /api/version tells you exactly which commit is RUNNING
// (confirms an auto-deploy landed, independent of the Render dashboard build list).
const SERVER_STARTED_AT = new Date().toISOString();
app.get("/api/version", (req, res) => {
  res.setHeader("Cache-Control", "no-store");
  res.json({
    commit: process.env.RENDER_GIT_COMMIT || null,
    branch: process.env.RENDER_GIT_BRANCH || null,
    service: process.env.RENDER_SERVICE_NAME || null,
    startedAt: SERVER_STARTED_AT,
    now: new Date().toISOString(),
  });
});

app.get("/test-resend", async (req, res) => {
  try {
    await sendInternalNotification({
      subject: "Resend test from Lost & Found Resale",
      text: "This is a test email from the Lost & Found Webflow sync server (Resend).",
      html: "<p>This is a test email from the Lost &amp; Found Webflow sync server (Resend).</p>",
    });
    return res.json({ ok: true, message: "Test email sent" });
  } catch (err) {
    const message = String(err?.message || "Failed to send test email");
    const apiKey = process.env.RESEND_API_KEY;
    const safeMessage = apiKey && message.includes(apiKey) ? "Failed to send test email" : message;
    webflowLog("error", { event: "resend.test_failed", message: safeMessage });
    return res.status(500).json({ ok: false, message: safeMessage });
  }
});

function storefrontUrlFromCatalogEntry(entry, kind) {
  if (!entry) return null;
  const fd = entry.fieldData || {};
  const slug = String(fd.slug || fd["shopify-slug-2"] || "").trim();
  if (!slug) return null;
  if (kind === "luxury") {
    const base = String(getLuxuryListingPublicBaseUrl() || "").replace(/\/$/, "");
    if (!base) return null;
    return { productUrl: `${base}/${slug}`, handle: slug };
  }
  const productUrl = listingFurnitureProductUrlFromSlug(slug);
  return productUrl ? { productUrl, handle: slug } : null;
}

function refreshStorefrontIndexInBackground(kind) {
  const isFurniture = kind === "furniture";
  const index = isFurniture ? furnitureProductIndex : luxuryItemIndex;
  const loadedAt = isFurniture ? furnitureProductIndexLoadedAt : luxuryItemIndexLoadedAt;
  const inflight = isFurniture ? furnitureProductIndexInflight : luxuryItemIndexInflight;
  if (inflight) return;
  const stale = !index?.complete || Date.now() - loadedAt >= WEBFLOW_INDEX_TTL_MS;
  if (!stale) return;
  const loader = isFurniture ? loadFurnitureProductIndex : loadLuxuryItemIndex;
  void loader({ force: Boolean(index?.complete) }).catch((err) => {
    webflowLog("warn", {
      event: "api.listing.storefront_index_refresh_failed",
      kind,
      message: err?.message || String(err),
    });
  });
}

/**
 * Public pages live on Webflow. Shopify handles stay stale after slug edits
 * (for example adding "-as-is-"), so lostandfoundresale.com links must use the
 * catalog slug already in memory. Never wait on a Webflow reload here — that
 * made Find Item block on every name lookup.
 */
function liveStorefrontLinkForShopifyListing(listing) {
  if (!listing) return null;
  if (listing.vertical === "furniture" || listing.vertical === "luxury") return null;
  refreshStorefrontIndexInBackground("furniture");
  refreshStorefrontIndexInBackground("luxury");
  const id = listing.shopifyProductId != null ? String(listing.shopifyProductId).trim() : "";
  const nameKey = normalizeProductNameForIndex(listing.title || "");
  const furn =
    (id && furnitureProductIndex?.byShopifyId?.get(id)) ||
    (nameKey && furnitureProductIndex?.byName?.get(nameKey)) ||
    null;
  const fromFurn = storefrontUrlFromCatalogEntry(furn, "furniture");
  if (fromFurn?.productUrl) return fromFurn;
  const lux =
    (id && luxuryItemIndex?.byShopifyId?.get(id)) ||
    (nameKey && luxuryItemIndex?.byName?.get(nameKey)) ||
    null;
  return storefrontUrlFromCatalogEntry(lux, "luxury");
}

app.get("/api/listing", async (req, res) => {
  const startedAt = Date.now();
  const name = req.query.name ?? req.query.url ?? req.query.slug;
  if (name === undefined || String(name).trim() === "") {
    return res.status(400).json({ error: "Missing required query param: name" });
  }
  const source = String(req.query.source || "shopify").trim().toLowerCase();
  const exactOnly =
    String(req.query.exact || req.query.match || "").trim().toLowerCase() === "1" ||
    String(req.query.exact || req.query.match || "").trim().toLowerCase() === "exact" ||
    String(req.query.exact || "").trim().toLowerCase() === "true";
  const lookup = extractListingLookupQuery(String(name));
  const searchName = lookup.value;
  const skipFuzzyTitle = listingSkuSkipsTitleFallback(lookup);
  try {
    let listing = null;
    let matchScore = null;
    let matchedBySlug = false;
    let matchedBySku = false;
    let listingSource = source === "webflow" ? "webflow" : "shopify";

    if (lookup.kind === "sku" && lookup.value) {
      let skuError = null;
      const noteSkuError = (skuErr) => {
        skuError = skuError || skuErr;
        webflowLog("warn", {
          event: "api.listing.sku_lookup_failed",
          sku: String(lookup.value).slice(0, 80),
          message: skuErr?.message || String(skuErr),
        });
      };
      if (skipFuzzyTitle) {
        // Digit SKU: Shopify variant search, then the warm catalog. No title scan.
        try {
          listing = await searchShopifyProductBySku(lookup.value);
          if (listing) listingSource = "shopify";
        } catch (skuErr) {
          noteSkuError(skuErr);
        }
        if (!listing && !skuError) {
          try {
            listing = await searchWebflowListingBySku(lookup.value);
            if (listing) listingSource = "webflow_sku_cache";
          } catch (webflowErr) {
            webflowLog("warn", {
              event: "api.listing.webflow_sku_fallback_failed",
              sku: String(lookup.value).slice(0, 80),
              message: webflowErr?.message || String(webflowErr),
            });
          }
        }
        matchedBySku = Boolean(listing);
        if (!listing) {
          listing = listingFromStoredSku(lookup.value);
          if (listing) listingSource = "stored_sku";
        }
        if (!listing) {
          if (skuError) throw skuError;
          return res.status(404).json({
            error: "No item found for that SKU. Try the item name, or enter the item manually.",
            listing: null,
            skuLookup: true,
          });
        }
      } else if (source === "webflow") {
        try {
          listing = await searchWebflowListingBySku(lookup.value);
          if (listing) listingSource = "webflow_sku_cache";
        } catch (skuErr) {
          noteSkuError(skuErr);
        }
        if (!listing) {
          try {
            listing = await searchShopifyProductBySku(lookup.value);
            if (listing) listingSource = "shopify";
          } catch (skuErr) {
            noteSkuError(skuErr);
          }
        }
        matchedBySku = Boolean(listing);
      } else {
        try {
          listing = await searchShopifyProductBySku(lookup.value);
        } catch (skuErr) {
          noteSkuError(skuErr);
        }
        if (!listing) {
          try {
            listing = await searchWebflowListingBySku(lookup.value);
            if (listing) listingSource = "webflow_sku_cache";
          } catch (skuErr) {
            noteSkuError(skuErr);
          }
        }
        matchedBySku = Boolean(listing);
      }
      if (!listing) {
        listing = listingFromStoredSku(lookup.value);
        if (listing) listingSource = "stored_sku";
      }
      matchedBySku = Boolean(listing);
    }

    if (!listing && !skipFuzzyTitle && source === "webflow") {
      if (lookup.kind === "slug" && lookup.value) {
        try {
          listing = await searchWebflowListingBySlug(lookup.value);
          matchedBySlug = Boolean(listing);
        } catch (slugErr) {
          webflowLog("warn", {
            event: "api.listing.slug_lookup_failed",
            slug: lookup.value.slice(0, 120),
            message: slugErr?.message || String(slugErr),
          });
        }
      }
      if (!listing) {
        try {
          listing = await searchWebflowListing(searchName);
        } catch (webflowErr) {
          webflowLog("warn", {
            event: "api.listing.webflow_fallback_shopify",
            message: webflowErr?.message || "webflow listing search failed",
          });
        }
        if (!listing) {
          listing = await searchShopifyProducts(searchName);
          if (listing) listingSource = "shopify";
        }
      }
    } else if (!listing && !skipFuzzyTitle) {
      // Freight Find Item: Shopify first, then warm Webflow catalog (sold items often 404 on Shopify).
      if (lookup.kind === "slug" && lookup.value) {
        try {
          listing = await searchShopifyProductByHandle(lookup.value);
          matchedBySlug = Boolean(listing);
        } catch (slugErr) {
          webflowLog("warn", {
            event: "api.listing.shopify_handle_failed",
            slug: lookup.value.slice(0, 120),
            message: slugErr?.message || String(slugErr),
          });
        }
      }
      if (!listing) {
        listing = await searchShopifyProducts(searchName, { fast: true });
      }
      if (!listing) {
        const cached = await searchCachedListingFallback(searchName, lookup);
        if (cached?.listing) {
          listing = cached.listing;
          listingSource = cached.via;
          matchedBySlug = matchedBySlug || cached.via === "webflow_slug_cache";
          webflowLog("info", {
            event: "api.listing.shopify_miss_cache_hit",
            via: cached.via,
            query: String(searchName || "").slice(0, 120),
            title: String(listing.title || "").slice(0, 80),
            sold: Boolean(listing.sold),
            ms: Date.now() - startedAt,
          });
        }
      }
    }
    if (!listing) {
      return res.status(404).json({ error: "No products found", listing: null });
    }

    // Exact-title gate for freight calculator (and when ?exact=1).
    // Skip when the customer pasted a product URL or an exact SKU — those resolve one listing.
    const qNorm = normalizeProductNameForIndex(String(searchName));
    const tNorm = normalizeProductNameForIndex(String(listing.title || ""));
    const isExact = Boolean(qNorm && tNorm && qNorm === tNorm);
    const exactKey = matchedBySlug || matchedBySku;
    matchScore = exactKey
      ? 1000
      : listingTitleSearchScore(String(searchName), String(listing.title || ""));

    const tryCacheAfterWeakMatch = async (reason) => {
      if (source === "webflow" || String(listingSource).includes("webflow")) return false;
      const cached = await searchCachedListingFallback(searchName, lookup);
      if (!cached?.listing) return false;
      const cScore = listingTitleSearchScore(String(searchName), String(cached.listing.title || ""));
      const cNorm = normalizeProductNameForIndex(String(cached.listing.title || ""));
      const exactOk = Boolean(qNorm && cNorm && qNorm === cNorm) || cScore >= 1000;
      const fuzzyOk = cScore >= getListingSearchMinScore();
      if (reason === "exact" ? !exactOk : !fuzzyOk) return false;
      listing = cached.listing;
      matchScore = exactOk ? 1000 : cScore;
      matchedBySlug = cached.via === "webflow_slug_cache";
      listingSource = cached.via;
      webflowLog("info", {
        event: "api.listing.weak_shopify_cache_hit",
        reason,
        via: cached.via,
        score: matchScore,
        query: String(searchName || "").slice(0, 120),
        title: String(listing.title || "").slice(0, 80),
      });
      return true;
    };

    if (!exactKey && exactOnly && !isExact && matchScore < 1000) {
      if (!(await tryCacheAfterWeakMatch("exact"))) {
        return res.status(404).json({
          error: "No exact listing title match",
          listing: null,
        });
      }
    }
    // Freight clients often omit exact=1 but type the full title — still reject weak fuzzy hits.
    if (!exactKey && !exactOnly && matchScore < getListingSearchMinScore()) {
      if (!(await tryCacheAfterWeakMatch("fuzzy"))) {
        return res.status(404).json({ error: "No products found", listing: null });
      }
    }

    // Freight calculator dims: prefer CMS/structured fields, then furniture title parse
    // (60X30H → diameter×height). Do NOT use package-shipping's old "…H → height 1" hack.
    const numDim = (v) => {
      const n = Number(v);
      return Number.isFinite(n) && n > 0 ? n : null;
    };
    let width = numDim(listing.width ?? listing.item_width ?? listing.width_in);
    let depth = numDim(
      listing.depth ?? listing.length ?? listing.item_depth ?? listing.depth_in ?? listing.length_in
    );
    let height = numDim(listing.height ?? listing.item_height ?? listing.height_in);
    const freightTitleDims = parseDimsFromTitle(listing.title || "");
    if (freightTitleDims) {
      width = width ?? freightTitleDims.width;
      depth = depth ?? freightTitleDims.depth;
      height = height ?? freightTitleDims.height;
    }
    // Description "Width: … Depth: … Height: …" when CMS fields + title parse are empty.
    if (width == null || depth == null || height == null) {
      const descDims = parseDimsFromDescription(listing.description || "");
      if (descDims) {
        width = width ?? descDims.width;
        depth = depth ?? descDims.depth;
        height = height ?? descDims.height;
      }
    }
    // If CMS stored the broken package height=1 for a 2-part …H title, prefer title parse.
    if (
      freightTitleDims &&
      height === 1 &&
      freightTitleDims.height > 1 &&
      /(\d+(?:\.\d+)?)\s*[xX×]\s*(\d+(?:\.\d+)?)\s*H\b/i.test(String(listing.title || "")) &&
      !/(\d+(?:\.\d+)?)\s*[xX×]\s*(\d+(?:\.\d+)?)\s*[xX×]\s*(\d+(?:\.\d+)?)/i.test(
        String(listing.title || "")
      )
    ) {
      width = freightTitleDims.width;
      depth = freightTitleDims.depth;
      height = freightTitleDims.height;
    }
    const weight = resolveListingWeightLb(listing, {
      weight: listing.weight,
      weight_lbs: listing.weight_lbs,
      estimated_weight: listing.estimated_weight ?? listing.estimatedWeight,
      item_weight: listing.item_weight ?? listing.itemWeight,
      shipping_weight: listing.shipping_weight ?? listing.shippingWeight,
      tags: listing.tags,
      description: listing.description,
      title: listing.title,
    });
    let priceNum = null;
    if (listing.price != null) {
      const cleaned = String(listing.price).replace(/[^0-9.]/g, "");
      const n = parseFloat(cleaned);
      if (Number.isFinite(n)) priceNum = n;
    }

    const setCount = parseSetCountFromTitle(listing.title || "");
    const freightClass =
      listing.freight_class ?? listing.freightClass ?? null;
    const missing_fields = [];
    if (width == null) missing_fields.push("width");
    if (depth == null) missing_fields.push("depth");
    if (height == null) missing_fields.push("height");
    if (weight == null) missing_fields.push("weight");
    if (freightClass == null || freightClass === "") missing_fields.push("freight_class");

    const sold = Boolean(listing.sold) || listingLooksSold(listing);
    if (!listing.vertical || listing.vertical === "shopify") {
      const liveLink = liveStorefrontLinkForShopifyListing(listing);
      if (liveLink?.productUrl) {
        const previous = String(listing.productUrl || "");
        listing.productUrl = liveLink.productUrl;
        if (liveLink.handle) listing.handle = liveLink.handle;
        if (previous && previous !== liveLink.productUrl) {
          webflowLog("info", {
            event: "api.listing.storefront_url_override",
            from: previous.slice(0, 180),
            to: String(liveLink.productUrl).slice(0, 180),
            title: String(listing.title || "").slice(0, 80),
          });
        }
      }
    }
    const freightListing = {
      title: listing.title || "",
      width: width ?? null,
      depth: depth ?? null,
      height: height ?? null,
      weight: weight ?? null,
      price: priceNum ?? null,
      product_url: listing.productUrl || listing.shopifyOnlineUrl || "",
      image_url: absoluteHttpsImageUrl(
        ...(Array.isArray(listing.images) ? listing.images : [])
      ) || null,
      estimated_weight: weight ?? null,
      weight_lbs: weight ?? null,
      freight_class: freightClass,
      set_count: setCount,
      quantity: 1,
      dims_are: setCount > 1 ? "per_piece" : "as_listed",
      weight_is: setCount > 1 ? "total_for_set" : "as_listed",
      missing_fields,
      sold,
    };

    webflowLog("info", {
      event: "api.listing.ok",
      source,
      listingSource,
      ms: Date.now() - startedAt,
      matchedBySlug,
      matchedBySku,
      sold: Boolean(sold),
      title: String(listing.title || "").slice(0, 80),
    });
    return res.json({
      // Freight calculator shape
      listing: freightListing,
      // Backward-compatible flat fields (Social Media / Chrome listing helpers)
      title: listing.title,
      shopifyProductId: listing.shopifyProductId ?? null,
      price: listing.price,
      description: listing.description,
      images: listing.images,
      handle: listing.handle,
      productUrl: listing.productUrl,
      shopifyOnlineUrl: listing.shopifyOnlineUrl,
      sold,
      vertical: listing.vertical,
      vendor: listing.vendor != null && String(listing.vendor).trim() !== "" ? String(listing.vendor).trim() : null,
      luxuryGoodsCategory:
        listing.luxuryGoodsCategory != null && String(listing.luxuryGoodsCategory).trim() !== ""
          ? String(listing.luxuryGoodsCategory).trim()
          : null,
      productType:
        listing.productType != null && String(listing.productType).trim() !== ""
          ? String(listing.productType).trim()
          : null,
      tags: Array.isArray(listing.tags) ? listing.tags : [],
      weight: weight,
      width,
      depth,
      height,
      metafields: Array.isArray(listing.metafields) ? listing.metafields : [],
      exactMatch: isExact || matchedBySku,
      matchScore,
    });
  } catch (err) {
    webflowLog("error", { event: "api.listing", message: err?.message, source, ms: Date.now() - startedAt });
    return res.status(500).json({
      error: err?.message || (source === "shopify" ? "Shopify request failed" : "Webflow request failed"),
      listing: null,
    });
  }
});

/** Parse 72X1X36H / 60X36H style dimensions from bulk-editor titles. */
function parsePackageDimensionsFromTitle(title) {
  const t = String(title || "");
  let m = t.match(/(\d+(?:\.\d+)?)\s*[xX×]\s*(\d+(?:\.\d+)?)\s*[xX×]\s*(\d+(?:\.\d+)?)\s*H?\b/i);
  if (m) {
    const nums = [m[1], m[2], m[3]].map((x) => parseFloat(x)).filter((n) => Number.isFinite(n) && n > 0);
    if (nums.length === 3) return nums;
  }
  m = t.match(/(\d+(?:\.\d+)?)\s*[xX×]\s*(\d+(?:\.\d+)?)\s*H\b/i);
  if (m) {
    const a = parseFloat(m[1]);
    const b = parseFloat(m[2]);
    if (Number.isFinite(a) && a > 0 && Number.isFinite(b) && b > 0) {
      // Furniture title convention: 60X30H = footprint × height (NOT thickness=1).
      // Round/square: use diameter/side for W and D; second number is height.
      return [a, Math.min(a, b) < a * 0.85 ? Math.min(a, b) : a, b];
    }
  }
  return null;
}

const PACKAGE_PADDING_IN = 2;
const PACKAGE_FIT_DEVIATION_IN = 2;
const PACKAGE_MAX_PARCEL_WEIGHT_LB = 50;
const PACKAGE_MAX_PLAUSIBLE_DIM_IN = 120;

function packageDimsLookPlausible(nums) {
  if (!Array.isArray(nums) || nums.length !== 3) return false;
  return nums.every((n) => Number.isFinite(n) && n >= 0.5 && n <= PACKAGE_MAX_PLAUSIBLE_DIM_IN);
}

function sortedInchesFromWhd(width, height, depth) {
  const nums = [width, height, depth].map(Number).filter((n) => Number.isFinite(n) && n > 0);
  if (nums.length !== 3 || !packageDimsLookPlausible(nums)) return null;
  return nums.sort((a, b) => b - a);
}

function resolvePackageItemWeight(body) {
  if (body.weightLb != null && Number.isFinite(Number(body.weightLb)) && Number(body.weightLb) > 0) {
    return Number(body.weightLb);
  }
  const fromTags = parseDimensionsFromTags({ tags: body.tags || [] });
  if (fromTags.weight != null && fromTags.weight > 0) return fromTags.weight;
  const plainDesc = String(body.description || "").replace(/<[^>]*>/g, " ");
  const w = extractGoogleWeightFromText(plainDesc);
  if (w?.value) {
    const n = parseFloat(w.value);
    if (Number.isFinite(n) && n > 0) return n;
  }
  return null;
}

/** Prefer structured fields → ecommerce tags → description → title (last; title suffixes are often typos). */
function buildPackageShippingFacts(body) {
  let source = null;
  let width = null;
  let height = null;
  let depth = null;

  const dims = body.dimensions && typeof body.dimensions === "object" ? body.dimensions : null;
  if (dims) {
    depth = dims.length ?? dims.lengthIn ?? dims.depth ?? dims.depthIn;
    width = dims.width ?? dims.widthIn;
    height = dims.height ?? dims.heightIn;
    if (width != null && height != null && depth != null) source = "dimensions_field";
  }

  if (!source) {
    const fromTags = parseDimensionsFromTags({ tags: body.tags || [] });
    if (fromTags.width != null && fromTags.height != null && fromTags.length != null) {
      width = fromTags.width;
      height = fromTags.height;
      depth = fromTags.length;
      source = "ecommerce_tags";
    }
  }

  if (!source) {
    const plainDesc = String(body.description || "").replace(/<[^>]*>/g, " ");
    const googleDims = extractGoogleDimsFromText(plainDesc);
    if (googleDims.shippingWidth && googleDims.shippingLength && googleDims.shippingHeight) {
      width = parseFloat(googleDims.shippingWidth.value);
      depth = parseFloat(googleDims.shippingLength.value);
      height = parseFloat(googleDims.shippingHeight.value);
      source = "description";
    }
  }

  if (!source) {
    const fromTitle = parsePackageDimensionsFromTitle(body.title);
    if (fromTitle && packageDimsLookPlausible(fromTitle)) {
      return {
        sorted: fromTitle.sort((a, b) => b - a),
        source: "title",
        weightLb: resolvePackageItemWeight(body),
        width: null,
        height: null,
        depth: null,
      };
    }
  }

  const sorted = sortedInchesFromWhd(width, height, depth);
  return {
    sorted,
    source: sorted ? source : null,
    weightLb: resolvePackageItemWeight(body),
    width,
    height,
    depth,
  };
}

function resolvePackageItemDimensions(body) {
  return buildPackageShippingFacts(body).sorted;
}

function sortedPackageBoxDims(pkg) {
  const dims = [pkg.lengthIn, pkg.widthIn, pkg.heightIn]
    .map((d) => (d != null ? Number(d) : NaN))
    .filter((d) => Number.isFinite(d) && d > 0);
  if (dims.length !== 3) return null;
  return dims.sort((a, b) => b - a);
}

function isStoreDefaultPackage(pkg) {
  return /store\s*default/i.test(String(pkg?.shopifyLabel || ""));
}

function productLooksLikeFlatArtForShipping(body) {
  if (titleIndicatesLightingFurniture(body?.title || "")) return false;
  const text = `${body.title || ""} ${body.productType || ""} ${(body.tags || []).join(" ")} ${body.description || ""}`.toLowerCase();
  if (/\b(original\s+art|art\s+print|framed\s+art|canvas|lithograph|oil\s+on|acrylic\s+on|watercolor|photograph|mirror|wall\s+art|artwork|art\s+piece)\b/.test(text)) {
    return true;
  }
  if (/\boriginal\s+art\b/i.test(String(body.title || ""))) return true;
  return false;
}

/** Books — ship in Small Box – Small Bag or Flat Art / Print Mailer, NEVER an Artwork Box. */
function productLooksLikeBookForShipping(body) {
  const text = `${body.title || ""} ${body.productType || ""} ${(body.tags || []).join(" ")} ${body.description || ""}`.toLowerCase();
  if (/\b(book\s*ends?|bookends?)\b/.test(text)) return false;
  return /\b(books?|hardcovers?|hardbacks?|paperbacks?|cookbooks?|guidebooks?|textbooks?|storybooks?|encyclopedias?|monographs?)\b/.test(text);
}

function isArtworkBoxPackage(pkg) {
  return /\bartwork\s*box\b/i.test(String(pkg?.shopifyLabel || ""));
}

function isBookAllowedPackage(pkg) {
  const label = String(pkg?.shopifyLabel || "").toLowerCase();
  return /flat art|print mailer/.test(label) || /small box/.test(label);
}

/** Tapestries, throws, thin textiles — ship folded/rolled; display dimensions are not rigid parcel limits. */
function productLooksLikeFoldableTextileForShipping(body) {
  const text = `${body.title || ""} ${body.productType || ""} ${(body.tags || []).join(" ")} ${body.description || ""}`.toLowerCase();
  if (/\b(tapestry|tapestries)\b/.test(text)) return true;
  if (/\bwall\s+(hanging|tapestry|tapestries|textile|textiles|macrame|woven)\b/.test(text)) return true;
  if (/\b(throw|blanket|quilt|bedspread|coverlet|tablecloth|table\s+runner|fabric\s+panel)\b/.test(text)) return true;
  return false;
}

/** Packed footprint after fold/roll — not the flat wall-display width×height from the title. */
function foldableTextileShippingSorted(displaySorted) {
  if (!displaySorted || displaySorted.length !== 3) {
    return [22, 18, 5];
  }
  const [long, mid, thin] = displaySorted;
  if (thin > 8) return null;
  const packed = [
    Math.min(26, Math.max(14, Math.ceil(long / 4))),
    Math.min(22, Math.max(12, Math.ceil(mid / 3))),
    Math.min(8, Math.max(3, thin + 4)),
  ].sort((a, b) => b - a);
  return packed;
}

function productLooksLikeRollableLuxuryAccessory(body) {
  const text = `${body.title || ""} ${body.productType || ""} ${(body.tags || []).join(" ")}`.toLowerCase();
  if (/\b(belt|belts|chain belt|waist belt|leather belt)\b/.test(text)) return true;
  if (/\b(scarf|scarves|shawl|wrap|stole)\b/.test(text)) return true;
  if (/\b(tie|ties|necktie|bow tie)\b/.test(text)) return true;
  if (/\b(wallet|wallets|cardholder|card holder|key pouch)\b/.test(text)) return true;
  return false;
}

function defaultRollableAccessoryShippingSorted(body) {
  const text = `${body.title || ""} ${body.productType || ""} ${(body.tags || []).join(" ")}`.toLowerCase();
  if (/\b(belt|belts|chain belt|waist belt|leather belt)\b/.test(text)) {
    return [12, 5, 5];
  }
  if (/\b(scarf|scarves|shawl|wrap|stole)\b/.test(text)) {
    return [12, 8, 3];
  }
  if (/\b(tie|ties|necktie|bow tie)\b/.test(text)) {
    return [10, 4, 3];
  }
  return [10, 6, 4];
}

function isArtworkShippingPackage(pkg) {
  const label = String(pkg?.shopifyLabel || "").toLowerCase();
  return /\b(artwork|art work|flat mailer|flat art|art box)\b/.test(label);
}

function packageWeightOk(weightLb, pkg) {
  if (weightLb == null || pkg.maxWeightLb == null) return true;
  return weightLb <= Number(pkg.maxWeightLb) * 2;
}

/** Sorted L×W×H fit with practical slack — flat art skips padding on longest edge only. */
function itemFitsBoxDims(itemSorted, boxSorted, { skipLongEdgePadding = false, deviationIn = PACKAGE_FIT_DEVIATION_IN } = {}) {
  if (!itemSorted || itemSorted.length !== 3 || !boxSorted || boxSorted.length !== 3) return false;
  for (let i = 0; i < 3; i++) {
    const padding = skipLongEdgePadding && i === 0 ? 0 : PACKAGE_PADDING_IN;
    if (itemSorted[i] + padding > boxSorted[i] + deviationIn) return false;
  }
  return true;
}

const PARCEL_SMALL_ITEM_MAX_EDGE_IN = 42;
const PARCEL_SMALL_ITEM_MAX_WEIGHT_LB = 25;

function isParcelShippableBySize(itemSorted, weightLb) {
  if (!itemSorted || itemSorted.length !== 3) return false;
  const maxDim = itemSorted[0];
  if (weightLb != null && weightLb > PACKAGE_MAX_PARCEL_WEIGHT_LB) return false;
  if (maxDim <= 24) return true;
  if (maxDim <= PARCEL_SMALL_ITEM_MAX_EDGE_IN && (weightLb == null || weightLb <= PARCEL_SMALL_ITEM_MAX_WEIGHT_LB)) {
    return true;
  }
  return false;
}

function productLooksLikeShippableHomeDecor(body) {
  const text = `${body.title || ""} ${body.productType || ""} ${(body.tags || []).join(" ")} ${body.description || ""}`.toLowerCase();
  return /\b(figurine|statuette|hummel|goebel|tureen|canister|berry\s+dish|trinket\s+dish|catch[\s-]?all|pressed\s+glass|ironstone|glass\s+jar|cookie\s+jar|decanter|carafe|vase|bowl|compote|ornament|trinket|incense\s+holder|candle\s+holder)\b/i.test(text);
}

function productIsBulkyFurnitureForShipping(body, itemSorted, weightLb) {
  if (weightLb != null && weightLb > PACKAGE_MAX_PARCEL_WEIGHT_LB) return true;
  const text = `${body.title || ""} ${body.productType || ""} ${(body.tags || []).join(" ")}`.toLowerCase();
  if (titleIndicatesLightingFurniture(body?.title || "")) return false;
  // "Coffee table book" is a book, not a coffee table.
  if (productLooksLikeBookForShipping(body)) return false;
  if (productLooksLikeShippableHomeDecor(body)) return false;
  if (itemSorted && isParcelShippableBySize(itemSorted, weightLb) && !/\b(sofa|sectional|loveseat|sleeper|recliner|dresser|armoire|dining\s+table|coffee\s+table|console\s+table|desk|bed\b|headboard|bookcase|bookshelf|buffet|sideboard|hutch|credenza|china\s+cabinet|entertainment\s+center|file\s+cabinet|mattress|box\s+spring)\b/.test(text)) {
    return false;
  }
  const bulky =
    /\b(sofa|sectional|loveseat|sleeper|recliner|dresser|armoire|dining\s+table|coffee\s+table|console\s+table|desk|bed\b|headboard|nightstand|bookcase|bookshelf|buffet|sideboard|hutch|credenza|china\s+cabinet|entertainment\s+center|file\s+cabinet|chaise|sectional|mattress|box\s+spring)\b/;
  if (bulky.test(text)) return true;
  if (/\b(chair|chairs|table|tables|ottoman)\b/.test(text)) {
    if (itemSorted && itemSorted[0] <= 40 && (weightLb == null || weightLb <= PACKAGE_MAX_PARCEL_WEIGHT_LB)) {
      return false;
    }
    return true;
  }
  return false;
}

function boxFitSlack(itemSorted, boxSorted) {
  return boxSorted.reduce((sum, d, i) => sum + Math.max(0, d - itemSorted[i]), 0);
}

function storeDefaultPackageResult(packages, reason) {
  const storeDefault = packages.find(isStoreDefaultPackage);
  if (!storeDefault) return null;
  return {
    packageLabel: String(storeDefault.shopifyLabel || "").trim(),
    confidence: "high",
    action: "leave_store_default",
    reason,
  };
}

/** Cheapest box that fits (with slack); store default only for bulky furniture or heavy items. */
const BOOK_MAX_PLAUSIBLE_WEIGHT_LB = 6;

function selectDeterministicShippingPackage(body, packages) {
  const facts = buildPackageShippingFacts(body);
  let itemSorted = facts.sorted;
  let weightLb = facts.weightLb;
  // Inventory routinely tags books with bogus 10 lb weights — cap so weight checks don't push books into big boxes.
  if (weightLb != null && weightLb > BOOK_MAX_PLAUSIBLE_WEIGHT_LB && productLooksLikeBookForShipping(body)) {
    weightLb = BOOK_MAX_PLAUSIBLE_WEIGHT_LB;
  }
  const dimNote = facts.source ? ` (from ${facts.source})` : "";
  let packedNote = "";

  if (itemSorted && productLooksLikeFoldableTextileForShipping(body)) {
    const packed = foldableTextileShippingSorted(itemSorted);
    if (packed) {
      packedNote = ` Textile ships folded/rolled — packed ~${packed.join("×")} in, not flat display ${itemSorted.join("×")} in.`;
      itemSorted = packed;
    }
  } else if (productLooksLikeRollableLuxuryAccessory(body) && (!itemSorted || itemSorted[0] > 18)) {
    itemSorted = defaultRollableAccessoryShippingSorted(body);
    packedNote = ` Rolled accessory — using packed footprint ${itemSorted.join("×")} in.`;
  }

  if (productIsBulkyFurnitureForShipping(body, itemSorted, weightLb)) {
    return storeDefaultPackageResult(
      packages,
      weightLb != null && weightLb > PACKAGE_MAX_PARCEL_WEIGHT_LB
        ? `Bulky furniture or ${weightLb} lb exceeds ${PACKAGE_MAX_PARCEL_WEIGHT_LB} lb parcel limit — store default.`
        : "Bulky furniture — store default / freight handling."
    );
  }

  if (!itemSorted) return null;

  const isBook = productLooksLikeBookForShipping(body);
  const isFlatArt = !isBook && itemSorted[2] <= 6 && productLooksLikeFlatArtForShipping(body);

  const candidates = packages
    .filter((p) => !isStoreDefaultPackage(p))
    .filter((p) => !(isBook && isArtworkBoxPackage(p)))
    .map((pkg) => ({ pkg, boxSorted: sortedPackageBoxDims(pkg) }))
    .filter((x) => x.boxSorted && packageWeightOk(weightLb, x.pkg))
    .filter((x) => {
      const skipLong = isFlatArt && isArtworkShippingPackage(x.pkg);
      return itemFitsBoxDims(itemSorted, x.boxSorted, { skipLongEdgePadding: skipLong });
    })
    .sort((a, b) => {
      const pa = a.pkg.priceMin != null ? Number(a.pkg.priceMin) : Infinity;
      const pb = b.pkg.priceMin != null ? Number(b.pkg.priceMin) : Infinity;
      if (pa !== pb) return pa - pb;
      return boxFitSlack(itemSorted, a.boxSorted) - boxFitSlack(itemSorted, b.boxSorted);
    });

  if (isBook) {
    const bookPreferred = candidates.filter((x) => isBookAllowedPackage(x.pkg));
    if (bookPreferred.length) {
      const { pkg, boxSorted } = bookPreferred[0];
      const label = String(pkg.shopifyLabel || "").trim();
      return {
        packageLabel: label,
        confidence: "high",
        action: "apply",
        reason: `Book (${itemSorted.join("×")} in${dimNote}) → ${label} (${boxSorted.join("×")} in). Books ship in Small Box or Flat Art / Print Mailer, never an Artwork Box.${packedNote}`,
      };
    }
  }

  if (!candidates.length) {
    if (weightLb != null && weightLb > PACKAGE_MAX_PARCEL_WEIGHT_LB) {
      return storeDefaultPackageResult(packages, `Weight ${weightLb} lb exceeds parcel box limits.`);
    }
    return null;
  }

  const { pkg, boxSorted } = candidates[0];
  const label = String(pkg.shopifyLabel || "").trim();
  const fitNote = isFlatArt
    ? " Flat art uses full long-edge length in artwork boxes."
    : "";
  return {
    packageLabel: label,
    confidence: "high",
    action: "apply",
    reason: `Cheapest closest fit: ${itemSorted.join("×")} in${dimNote} → ${label} (${boxSorted.join("×")} in) with ~${PACKAGE_FIT_DEVIATION_IN} in practical slack.${fitNote}${packedNote}`,
  };
}

/**
 * POST /api/package-assign — Shopify shipping package selection via OpenAI (OPENAI_API_KEY).
 * Body JSON: title, description, productType, vendor, tags, dimensions {length,width,height,unit},
 *   weightLb, packages[] { shopifyLabel, priceMin, priceMax, lengthIn, widthIn, heightIn, maxWeightLb }.
 * Returns { packageLabel, confidence, action, reason, model }.
 * Model: OPENAI_PACKAGE_MODEL (default gpt-5.2).
 */
async function selectPackageWithAi(body) {
  const key = String(process.env.OPENAI_API_KEY || "").trim();
  if (!key) {
    const err = new Error("OPENAI_API_KEY is not set on this server");
    err.code = "openai_missing";
    err.status = 503;
    throw err;
  }

  const enrichedBody = await enrichPackageAssignBodyFromShopify(body && typeof body === "object" ? body : {});
  const hydratedFromShopify = enrichedBody._hydratedFromShopify === true;

  const title = String(enrichedBody.title || "").trim();
  const description = String(enrichedBody.description || enrichedBody.body_html || "").trim().slice(0, 2200);
  const productType = String(enrichedBody.productType || enrichedBody.product_type || "").trim();
  const vendor = String(enrichedBody.vendor || "").trim();
  const tags = normalizePackageAssignTags(enrichedBody).slice(0, 80);
  const dimensions =
    enrichedBody.dimensions && typeof enrichedBody.dimensions === "object" ? enrichedBody.dimensions : null;
  const weightLb =
    enrichedBody.weightLb != null && Number.isFinite(Number(enrichedBody.weightLb))
      ? Number(enrichedBody.weightLb)
      : null;
  const packages = Array.isArray(enrichedBody.packages) ? enrichedBody.packages : Array.isArray(body?.packages) ? body.packages : [];

  if (!packages.length) {
    const err = new Error("Provide at least one package in packages[]");
    err.status = 400;
    throw err;
  }

  const allowedLabels = packages
    .map((p) => String(p?.shopifyLabel || "").trim())
    .filter(Boolean);

  if (!allowedLabels.length) {
    const err = new Error("Each package must include shopifyLabel");
    err.status = 400;
    throw err;
  }

  const model = String(process.env.OPENAI_PACKAGE_MODEL || "gpt-5.2").trim();

  const packageCatalog = packages.map((p) => ({
    shopifyLabel: String(p.shopifyLabel || "").trim(),
    priceMin: p.priceMin != null ? Number(p.priceMin) : null,
    priceMax: p.priceMax != null ? Number(p.priceMax) : null,
    lengthIn: p.lengthIn != null ? Number(p.lengthIn) : null,
    widthIn: p.widthIn != null ? Number(p.widthIn) : null,
    heightIn: p.heightIn != null ? Number(p.heightIn) : null,
    maxWeightLb: p.maxWeightLb != null ? Number(p.maxWeightLb) : null,
  }));

  const shippingBody = { title, description, productType, vendor, tags, dimensions, weightLb };
  const shippingFacts = buildPackageShippingFacts(shippingBody);
  const shippingBodyResolved = {
    ...shippingBody,
    weightLb: shippingFacts.weightLb,
    dimensions:
      shippingFacts.width != null
        ? { width: shippingFacts.width, height: shippingFacts.height, length: shippingFacts.depth }
        : dimensions,
  };
  const parsedShipping = buildPackageAssignParsedShipping(shippingFacts, hydratedFromShopify);
  const deterministic = selectDeterministicShippingPackage(shippingBodyResolved, packageCatalog);
  if (deterministic) {
    return { ...deterministic, model: `deterministic:${model}`, parsedShipping };
  }

  const systemPrompt = [
    "You are an expert shipping logistics coordinator for Lost & Found Resale.",
    "Pick the single best Shopify shipping package for this item from the provided packages list only.",
    "Return strict JSON: {\"packageLabel\":string,\"confidence\":\"high\"|\"medium\"|\"low\",\"action\":\"apply\"|\"leave_store_default\"|\"needs_review\",\"reason\":string}.",
    "",
    "Core goal: the CHEAPEST box (lowest priceMin) that fits — closest practical fit, not oversized.",
    "",
    "Dimensions (mandatory priority — never guess from title when better data exists):",
    "1) parsedShipping from ecommerce tags (Width:/Height:/Depth:) and description",
    "2) body.dimensions if sent",
    "3) Title suffix dimensions (e.g. 11X519H) ONLY as last resort — often typos; ignore absurd values.",
    "",
    "Box selection:",
    "- Compare EVERY package (artwork boxes, flat mailers, standard parcel boxes). Pick lowest priceMin among those that fit.",
    "- Use practical slack (~2 in total): item + ~2 in padding may still fit if within ~2 in of box interior on any edge (warehouse pro judgment).",
    "- Flat art in artwork boxes: longest edge may EQUAL box longest interior (72 in art → Artwork Box Large 72 in); padding only on width/depth.",
    "- 3D decor (vases, lamps, bowls, figurines, tureens, canisters): standard parcel boxes with ~1 in padding per side on all sorted dimensions.",
    "- Items may be rotated: compare sorted L×W×H to sorted box dimensions.",
    "- Weight: item may be up to 2× box maxWeightLb when dimensions fit; otherwise step up one size.",
    "- Small items (longest edge ≤ 42 in and ≤ 25 lb, or ≤ 24 in any weight under 50 lb) always get a parcel box — never Store Default just because product type says Living Room or Furniture.",
    "- Tapestries, throws, blankets, and thin textiles ship folded or rolled — use packed dimensions (~20–26 in longest edge), NOT flat wall-display width×height from the title.",
    "- Belts, scarves, and ties ship rolled/coiled in small parcel boxes — never Store Default under 50 lb.",
    "- Books (hardcover, paperback, coffee-table books, book sets): ALWAYS Small Box – Small Bag or Flat Art / Print Mailer. NEVER any Artwork Box. A \"coffee table book\" is a book, not furniture. Ignore inventory weights over 6 lb for a single book — they are data errors; real books weigh 1-5 lb.",
    "",
    "Always Store Default (action leave_store_default, packageLabel \"Store Default\"):",
    "- Bulky furniture: sofas, sectionals, beds, dressers, armoires, dining tables, large desks, etc.",
    "- Items over 50 lb or rigid longest edge over 42 in with no foldable-textile exception.",
    "",
    "Never invent package names. packageLabel must exactly match one shopifyLabel from the list.",
    "When several boxes fit, always choose the lowest priceMin — never a pricier box if a cheaper one fits.",
  ].join("\n");

  const userPayload = {
    title,
    description,
    productType,
    vendor,
    tags,
    dimensions: shippingBodyResolved.dimensions,
    weightLb: shippingBodyResolved.weightLb,
    parsedShipping: {
      dimensionSource: shippingFacts.source,
      sortedInchesLwh: shippingFacts.sorted,
      widthIn: shippingFacts.width,
      heightIn: shippingFacts.height,
      depthIn: shippingFacts.depth,
      weightLb: shippingFacts.weightLb,
    },
    packages: packageCatalog,
    allowedPackageLabels: allowedLabels,
  };

  const resp = await axios.post(
    "https://api.openai.com/v1/chat/completions",
    {
      model,
      messages: [
        { role: "system", content: systemPrompt },
        { role: "user", content: JSON.stringify(userPayload) },
      ],
      temperature: 0.1,
      response_format: { type: "json_object" },
    },
    {
      headers: {
        Authorization: `Bearer ${key}`,
        "Content-Type": "application/json",
      },
      timeout: 45000,
    }
  );

  const raw = resp.data?.choices?.[0]?.message?.content;
  if (!raw) {
    throw new Error("OpenAI returned no package selection");
  }

  const parsed = JSON.parse(raw);
  let packageLabel = String(parsed?.packageLabel || "").trim();
  const confidence = ["high", "medium", "low"].includes(parsed?.confidence) ? parsed.confidence : "medium";
  const action = ["apply", "leave_store_default", "needs_review"].includes(parsed?.action)
    ? parsed.action
    : "needs_review";
  const reason = String(parsed?.reason || "Selected by GPT from available Shopify packages.").trim();

  const normalizeLabel = (text) =>
    String(text || "")
      .toLowerCase()
      .replace(/[–—]/g, "-")
      .replace(/\s*\(\$[\d.\-\s$]+\)\s*/g, "")
      .replace(/\s+/g, " ")
      .trim();

  if (!allowedLabels.some((label) => normalizeLabel(label) === normalizeLabel(packageLabel))) {
    const fuzzy = allowedLabels.find((label) => {
      const a = normalizeLabel(label);
      const b = normalizeLabel(packageLabel);
      return a === b || a.startsWith(b) || b.startsWith(a) || a.split("/")[0].trim() === b.split("/")[0].trim();
    });
    if (fuzzy) packageLabel = fuzzy;
  }

  if (!allowedLabels.some((label) => normalizeLabel(label) === normalizeLabel(packageLabel))) {
    return {
      packageLabel: "",
      confidence: "low",
      action: "needs_review",
      reason: `GPT returned "${parsed?.packageLabel || ""}" which is not in the Shopify package list.`,
      model,
      parsedShipping,
    };
  }

  let canonical = allowedLabels.find((label) => normalizeLabel(label) === normalizeLabel(packageLabel)) || packageLabel;
  let finalReason = reason;

  // Hard rule: books never ship in an Artwork Box — remap to Small Box / Flat Art mailer.
  if (productLooksLikeBookForShipping(shippingBodyResolved) && /\bartwork\s*box\b/i.test(canonical)) {
    const bookOptions = packageCatalog
      .filter((p) => isBookAllowedPackage(p))
      .sort((a, b) => (a.priceMin ?? Infinity) - (b.priceMin ?? Infinity));
    const itemSorted = shippingFacts.sorted;
    const bookWeightLb =
      shippingFacts.weightLb != null && shippingFacts.weightLb > BOOK_MAX_PLAUSIBLE_WEIGHT_LB
        ? BOOK_MAX_PLAUSIBLE_WEIGHT_LB
        : shippingFacts.weightLb;
    const replacement =
      bookOptions.find((p) => {
        const boxSorted = sortedPackageBoxDims(p);
        return !itemSorted || (boxSorted && itemFitsBoxDims(itemSorted, boxSorted) && packageWeightOk(bookWeightLb, p));
      }) || bookOptions[0];
    if (replacement) {
      canonical = allowedLabels.find((label) => normalizeLabel(label) === normalizeLabel(replacement.shopifyLabel)) || replacement.shopifyLabel;
      finalReason = `Book — remapped from an Artwork Box to ${canonical}. Books ship in Small Box or Flat Art / Print Mailer, never an Artwork Box.`;
    }
  }

  const llmResult = {
    packageLabel: canonical,
    confidence,
    action,
    reason: finalReason,
    model,
  };

  if (action === "leave_store_default" || packageLabel.toLowerCase().includes("store default")) {
    const override = selectDeterministicShippingPackage(shippingBodyResolved, packageCatalog);
    if (override && override.action === "apply") {
      const overrideLabel =
        allowedLabels.find((label) => normalizeLabel(label) === normalizeLabel(override.packageLabel)) ||
        override.packageLabel;
      return {
        packageLabel: overrideLabel,
        confidence: override.confidence,
        action: "apply",
        reason: `${override.reason} (Overrode GPT store-default suggestion.)`,
        model: `deterministic+${model}`,
        parsedShipping,
      };
    }
  }

  return { ...llmResult, parsedShipping };
}

app.post("/api/package-assign", async (req, res) => {
  try {
    const body = req.body && typeof req.body === "object" ? req.body : {};
    const result = await selectPackageWithAi(body);
    return res.json(result);
  } catch (err) {
    const status = err?.status || err?.response?.status || 500;
    const message = err?.response?.data?.error?.message || err?.message || "package-assign failed";
    if (err?.code === "openai_missing" || status === 503) {
      return res.status(503).json({ error: message, code: err?.code || "openai_missing" });
    }
    if (status === 400) {
      return res.status(400).json({ error: message });
    }
    webflowLog("warn", { event: "package_assign.failed", message });
    return res.status(500).json({ error: message });
  }
});

/**
 * POST /api/listing-blurb — Short listing copy via OpenAI (OPENAI_API_KEY).
 * Body JSON: title, price, vertical, productDescription, pickupAddress, pickupHours, contactEmail,
 *   isLuxury (bool, optional), luxuryGoodsCategory (optional: Shopify/Webflow child category, e.g. "Jewelry"),
 *   listingShopPrice (optional: numeric shop/list price for auth-tier rules; used instead of bumped marketplace `price`),
 *   outputChannel (optional: "facebook" default | "craigslist").
 * Returns { text } plain text (no URLs for Facebook; Craigslist is standalone body).
 * Model: OPENAI_LISTING_MODEL (default gpt-4o-mini).
 */
app.post("/api/listing-blurb", async (req, res) => {
  const key = (process.env.OPENAI_API_KEY || "").trim();
  if (!key) {
    return res.status(503).json({
      error: "OPENAI_API_KEY is not set on this server",
      code: "openai_missing",
    });
  }

  const body = req.body && typeof req.body === "object" ? req.body : {};
  const title = String(body.title || "").trim();
  const price = body.price != null ? String(body.price).trim() : "";
  /** Prefer catalog/Shopify list price for auth-tier rules; extension may send bumped marketplace price separately in `price`. */
  const tierPriceRaw = String(body.listingShopPrice ?? body.price ?? "").trim();
  const vertical = String(body.vertical || "furniture").trim().toLowerCase();
  const catalog = String(body.productDescription || "").trim().slice(0, 2200);
  const pickupAddress = String(body.pickupAddress || "").trim();
  const pickupHours = String(body.pickupHours || "").trim();
  const contactEmail = String(body.contactEmail || "info@lostandfoundresale.com").trim();
  const isLuxury = body.isLuxury === true || vertical === "luxury";
  const luxuryGoodsCategoryRaw = String(body.luxuryGoodsCategory || "").trim();
  const isLuxuryJewelry = isLuxury && isLuxuryJewelryCategory(luxuryGoodsCategoryRaw);
  const listingListPriceNum = Number(String(tierPriceRaw || "").replace(/[^0-9.]/g, ""));
  const luxuryListPriceParsed = Number.isFinite(listingListPriceNum) ? listingListPriceNum : NaN;
  /** No authentication / COA copy for Jewelry or any luxury listing at $175 or below (matches extension guarantee tier). */
  const omitLuxuryAuthenticationCopy =
    isLuxury &&
    (isLuxuryJewelry || (Number.isFinite(luxuryListPriceParsed) && luxuryListPriceParsed <= 175));
  const outputChannel = String(body.outputChannel || "facebook").trim().toLowerCase();
  const isCraigslist = outputChannel === "craigslist";

  if (!title && !catalog) {
    return res.status(400).json({ error: "Provide at least title or productDescription" });
  }

  const model = (process.env.OPENAI_LISTING_MODEL || "gpt-4o-mini").trim();
  const variationHint = Math.random().toString(36).slice(2, 11);
  const openingStyles = [
    "direct seller opener",
    "friendly conversational opener",
    "feature-first opener",
    "condition-first opener",
  ];
  const flowStyles = [
    "two short paragraphs",
    "single flowing paragraph",
    "short sentence chain with natural pauses",
    "statement then detail then logistics",
  ];
  const closingStyles = [
    "link-first close",
    "showroom-invite close",
    "questions-then-link close",
    "checkout-and-details close",
  ];
  const pick = (arr) => arr[Math.floor(Math.random() * arr.length)];
  const variationProfile = {
    openingStyle: pick(openingStyles),
    flowStyle: pick(flowStyles),
    closingStyle: pick(closingStyles),
  };
  const audienceText = `${title} ${catalog}`.toLowerCase();
  const hasAny = (terms = []) => terms.some((t) => audienceText.includes(t));
  const heavyWeightMatch = audienceText.match(/(\d{2,4}(?:\.\d+)?)\s*(?:lb|lbs|pounds?)\b/i);
  const heavyByWeight = heavyWeightMatch ? Number(heavyWeightMatch[1]) > 50 : false;
  const largeByKeywords = hasAny([
    "oversized",
    "over sized",
    "large",
    "extra large",
    "xl",
    "sectional",
    "armoire",
    "china cabinet",
    "king size",
    "king-size",
    "dining table",
    "72 in",
    "84 in",
    "96 in",
    "7 ft",
    "8 ft",
  ]);
  const moverAssistEligible = heavyByWeight || largeByKeywords;
  const moverAssistLine =
    "The movers we use charge ($95/hr) and are a great group, and we can help set delivery up for you.";
  let audienceLane = "general_local";
  if (
    hasAny([
      "vintage",
      "mid century",
      "mid-century",
      "antique",
      "rare",
      "signed",
      "artist",
      "original",
      "collectible",
      "limited edition",
      "estate",
      "museum",
    ])
  ) {
    audienceLane = "collector";
  } else if (
    hasAny([
      "project",
      "restore",
      "restoration",
      "as is",
      "as-is",
      "repair",
      "needs work",
      "flipper",
      "reseller",
      "deal",
      "priced to move",
      "clearance",
    ])
  ) {
    audienceLane = "deal_hunter";
  } else if (
    hasAny([
      "dining",
      "sofa",
      "sectional",
      "bedroom",
      "dresser",
      "nightstand",
      "coffee table",
      "entryway",
      "home office",
      "patio",
      "kitchen",
      "family room",
    ])
  ) {
    audienceLane = "home_practical";
  }
  const audienceGuidance = {
    collector:
      "Subtle collector-aware language: mention craftsmanship, provenance-style cues, or era only when explicitly supported by title/catalog. Keep it grounded and concise.",
    deal_hunter:
      "Subtle value-oriented language: straightforward condition and usefulness, with practical tone for bargain-minded or project buyers. No hype.",
    home_practical:
      "Subtle practical-home language: focus on fit/function in real spaces, comfort, and everyday use when supported by facts.",
    general_local:
      "Neutral local resale language: plain and direct, balanced for mixed buyers.",
  };
  const retailToneBlock =
    " Avoid catalog or showroom tone: no introducing, curated, elevate your space, showcase, stunning, visit our website, SKU dumps, pasted spec tables, or pasted legal blocks.";

  let structureGuide;
  let toneGuide;
  let avoidPhraseGuide;
  let logisticsGuide;
  let maxBodyChars;

  if (isCraigslist) {
    maxBodyChars = 1400;
    const clAvoidStorePitch =
      "Do NOT use or echo: consignment (as a store label), Discover, stunning, gorgeous, masterpiece, don't miss out, perfect for anyone, beautifully balances, elevate your space, timeless appeal, artisanal flair, captures the essence, anyone looking to add, yours for just, act fast, limited opportunity, shop with confidence.";
    structureGuide = isLuxury
      ? omitLuxuryAuthenticationCopy
        ? "Write a natural Craigslist for-sale body from title + catalogDescription. Sound like a real person: a few short paragraphs or flowing sentences, not a catalog paste. Keep authentic brand, designer, and maker names from the source when present. Keep concrete details only when supported (materials, wear, hardware, size). If AS IS appears in the source, describe condition plainly. Do not mention authentication, authenticity certificates, COA, or designer verification (not applicable for jewelry/small accessories or for items at this price tier). Weave in one plain pickup sentence that also mentions shipping options are available and full details are on the link below: you can pick it up right by Scottsdale Quarter at Lost and Found Resale Interiors (wayfinding, not a sales pitch). Close by steering questions, purchase, and contact through the store link at the bottom of this posting (do not type URLs in your body), or say they are welcome to come in. Do not ask people to reply here on Craigslist to coordinate. No URLs or phone numbers in your body. No markdown bullets or numbered lists. No em dash."
        : "Write a natural Craigslist for-sale body from title + catalogDescription. Sound like a real person: a few short paragraphs or flowing sentences, not a catalog paste. Keep authentic brand, designer, and maker names from the source when present. Keep concrete details only when supported (materials, wear, hardware, size). If AS IS appears in the source, describe condition plainly. Weave in one plain pickup sentence that also mentions shipping options are available and full details are on the link below: you can pick it up right by Scottsdale Quarter at Lost and Found Resale Interiors (wayfinding, not a sales pitch). Close by steering questions, purchase, and contact through the store link at the bottom of this posting (do not type URLs in your body), or say they are welcome to come in. Do not ask people to reply here on Craigslist to coordinate. No URLs or phone numbers in your body. No markdown bullets or numbered lists. No em dash."
      : "Write a natural Craigslist for-sale body from title + catalogDescription. Casual and plain, like a local seller: what it is, honest condition, size or material only if stated. Keep authentic brand, designer, and maker names from the source when present. One plain pickup sentence that also notes shipping options are available and details are on the link below (pickup right by Scottsdale Quarter at Lost and Found Resale Interiors). End by pointing them to the link at the bottom of this post for item details and to contact or buy through the site, or invite them to stop in. Do not ask people to reply here on Craigslist to coordinate. Strip retail or catalog voice down to human language. No URLs or phone numbers in your body. No markdown bullets or numbered lists. No em dash.";
    toneGuide = isLuxury
      ? "Collector-aware Craigslist voice: knowledgeable but still local and grounded. Avoid posh showroom tone. Sound like someone talking to collectors, resellers, and value-minded buyers. Use real brand names when they appear in the source."
      : "Friendly, plain Craigslist seller for mixed local buyers: collectors, yard-sale/value shoppers, and practical home buyers. Not corporate, not showroom. Use real brand/maker names when they appear in the source.";
    avoidPhraseGuide = isLuxury
      ? `${clAvoidStorePitch} Keep authentic brand/trademark/designer/maker names from title or catalogDescription in the output when present (Craigslist allows them). Do not invent brands that are not in the source. Do not use em-dash punctuation (Unicode U+2014) or en-dash as a clause dash (U+2013); use commas, periods, or 'and'. Do not say: reply here, reply on Craigslist, coordinate through Craigslist, message me here to schedule, or similar.${
          omitLuxuryAuthenticationCopy
            ? " Do not mention authentication, authenticity guarantee, certificate of authenticity, COA, designer authentication, or verification documentation."
            : ""
        }`
      : `${clAvoidStorePitch} Keep authentic brand/designer/maker names from title or catalogDescription when present. Do not invent brands. Do not use em-dash punctuation (Unicode U+2014) or en-dash as a clause dash (U+2013); use commas, periods, or 'and'. Do not say: reply here, reply on Craigslist, coordinate through Craigslist, message me here to schedule, or similar.`;
    avoidPhraseGuide += retailToneBlock;
    logisticsGuide =
      "Keep logistics human and short. Include exactly one pickup line that names Scottsdale Quarter and Lost and Found Resale Interiors for directions (casual wording, not a brochure), and weave into that same line that shipping options are available with details on the link below. Do not paste the full street address, store hours, URLs, shipping policy, freight brokers, or phone numbers from JSON; a separate block after your text will have address and links. For next steps: tell readers to use the link at the bottom of this posting for full item details and to reach out or purchase through the site, or to come into the showroom. Never ask them to reply here on Craigslist or to coordinate only through Craigslist email.";
  } else {
    maxBodyChars = 420;
    structureGuide = isLuxury
      ? omitLuxuryAuthenticationCopy
        ? "Open with the item type and standout style details in premium but natural Marketplace wording. Do NOT include explicit brand names/trademarks. Use 2-4 short lines grounded in title + catalogDescription: condition callout, materials, hardware/finish, silhouette/style, and practical use if supported by catalog facts. Do NOT mention authentication, authenticity certificates, COA, designer verification, or handbag-style guarantees (not offered for jewelry/small accessories or for listings at $175 and under). Do NOT mention pickup, shipping, delivery, movers, or contact info — a fixed shipping paragraph is appended after your text. Never use an em dash; use commas or periods."
        : "Open with the item type and standout style details in premium but natural Marketplace wording. Do NOT include explicit brand names/trademarks. Use 2-4 short lines grounded in title + catalogDescription: condition callout, materials, hardware/finish, silhouette/style, and practical use if supported by catalog facts. Mention authentication documentation is available. Do NOT mention pickup, shipping, delivery, movers, or contact info — a fixed shipping paragraph is appended after your text. Never use an em dash; use commas or periods."
      : "Open on the item in normal Marketplace wording (e.g. 'Check out...', 'Selling...') using title + catalogDescription as the factual base: what it is, honest condition, materials, size, and price. No shop name. Do NOT mention pickup, shipping, delivery, movers, Scottsdale Quarter, checkout, phone, or email — a fixed shipping paragraph is appended after your text. Never use an em dash (long dash) in your output; use commas, periods, or 'and' instead.";
    toneGuide = isLuxury
      ? "Facebook voice for collectors and smart deal seekers: informed and trustworthy, but not posh, not boutique, not corporate. Short lines, no hype."
      : "Sounds like a real person on Facebook Marketplace speaking to collectors, yard-sale/value shoppers, flippers, and practical home buyers. Short, plain, conversational.";
    avoidPhraseGuide = isLuxury
      ? omitLuxuryAuthenticationCopy
        ? "Do NOT use or echo: Lost & Found, Lost and Found, consignment (as a store label), Discover, stunning, gorgeous, masterpiece, don't miss out, perfect for anyone, beautifully balances, elevate your space, timeless appeal, artisanal flair, captures the essence, anyone looking to add, yours for just, act fast, limited opportunity, shop with confidence. Do not use explicit brand/trademark names from sourceTitle or catalogDescription in output. Do not use em-dash punctuation (Unicode U+2014) or en-dash as a clause dash (U+2013); use commas, periods, or 'and'. Do not mention authentication, authenticity guarantee, certificate of authenticity, COA, designer authentication, or verification documentation."
        : "Do NOT use or echo: Lost & Found, Lost and Found, consignment (as a store label), Discover, stunning, gorgeous, masterpiece, don't miss out, perfect for anyone, beautifully balances, elevate your space, timeless appeal, artisanal flair, captures the essence, anyone looking to add, yours for just, act fast, limited opportunity, shop with confidence. Do not use explicit brand/trademark names from sourceTitle or catalogDescription in output. Do not use em-dash punctuation (Unicode U+2014) or en-dash as a clause dash (U+2013); use commas, periods, or 'and'."
      : "Do NOT use or echo: Lost & Found, Lost and Found, consignment (as a store label), Discover, stunning, gorgeous, masterpiece, don't miss out, perfect for anyone, beautifully balances, elevate your space, timeless appeal, artisanal flair, captures the essence, anyone looking to add, yours for just, act fast, limited opportunity, shop with confidence. Do not use em-dash punctuation (Unicode U+2014) or en-dash as a clause dash (U+2013); use commas, periods, or 'and'.";
    logisticsGuide = isLuxury
      ? "Product description ONLY. Do not mention pickup, shipping, delivery, freight, movers, dollar amounts, Scottsdale Quarter, checkout, phone, or email. A fixed shipping paragraph is appended after your text."
      : "Product description ONLY. Do not mention pickup, shipping, delivery, freight, movers, $95, Scottsdale Quarter, checkout, phone, or email. A fixed shipping paragraph is appended after your text.";
  }
  if (isCraigslist) {
    if (moverAssistEligible) {
      logisticsGuide += ` Include one short line exactly like this meaning: "${moverAssistLine}"`;
    } else {
      logisticsGuide += " Do not mention mover hourly rates or delivery setup services unless the item is clearly heavy/large in JSON.";
    }
  }

  const storePolicyInternalOnly = [
    "MODEL REFERENCE ONLY: do not paste, quote, bullet, or summarize this in your output. It exists so you never contradict checkout reality.",
    "Site policy (Lost & Found Resale): eligible items get shipping at checkout from size/weight/handling; larger, fragile, or long-distance may need freight preparation or pickup instead of standard shipping.",
    "After purchase customers should call 480-588-7006 to confirm pickup/delivery; nights/weekends/holidays may mean slower callback.",
    "Pickup vs freight prep, local third-party delivery coordination, 72-hour coordination window, storage fees, freight prep fee, 48-hour staging notice, broker names (FreightCenter, FreightQuote, uShip), liftgate/no dock, all sales final, and carrier responsibility after pickup: all detailed on the website; your Facebook body must not restate them.",
  ].join(" ");

  const facts = {
    variationHint,
    outputChannel: isCraigslist ? "craigslist" : "facebook",
    sellerContext: isCraigslist
      ? "Scottsdale area Craigslist listing for mixed local buyer types. Standalone body text only (no separate footer). Audience can include collectors, resellers/flippers, and value-first shoppers, so keep language practical and credible. You may use one short pickup wayfinding sentence that names Scottsdale Quarter and Lost and Found Resale Interiors. Do not stack store slogans, consignment pitch, or ‘we are Lost & Found’ branding. Do not instruct readers to reply here or coordinate through Craigslist; contact and checkout are through the link that appears after your text, or they can visit the showroom."
      : "Scottsdale resale listing for Facebook Marketplace's mixed crowd: collectors, deal hunters, flippers, and everyday home buyers. Keep voice practical and human, not posh. Do NOT name the business (no ‘Lost & Found’, no store name, no ‘furniture & home consignment’ tagline) anywhere in your text. That branding lives in the fixed block after your copy.",
    itemCategoryHint: isLuxury
      ? omitLuxuryAuthenticationCopy
        ? isLuxuryJewelry
          ? "jewelry or small wearable accessory (brooch, scarf clip, etc.); never handbag-style authentication claims"
          : "luxury accessory at $175 or below list price; never authentication or certificate claims"
        : "handbags/luxury accessory vibe if it fits the title"
      : "furniture/home/decor vibe if it fits the title",
    luxuryGoodsCategory: luxuryGoodsCategoryRaw || null,
    listPriceNumeric: Number.isFinite(luxuryListPriceParsed) ? luxuryListPriceParsed : null,
    omitAuthenticationCopy: omitLuxuryAuthenticationCopy,
    title: title || "(no title)",
    askingPriceFacebook: price || null,
    inventoryKind: isLuxury
      ? isLuxuryJewelry
        ? "luxury_jewelry_small_goods"
        : "luxury_handbags_accessories"
      : "furniture_and_home_resale",
    pickupArea: isCraigslist
      ? "Right by Scottsdale Quarter; storefront pickup at Lost and Found Resale Interiors (north Scottsdale / Hayden)."
      : "Near Scottsdale Quarter (north Scottsdale / Hayden).",
    pickupAddress: pickupAddress || "15530 N Greenway Hayden Loop Suite 100, Scottsdale, AZ 85260",
    pickupHours: pickupHours || "MON - SAT 10-5, SUN 12-4",
    contactEmail,
    catalogDescription: catalog || "(none supplied)",
    moverAssistEligible: isCraigslist ? moverAssistEligible : false,
    moverAssistLine: isCraigslist && moverAssistEligible ? moverAssistLine : "",
    storePolicyInternalOnly,
    structure: structureGuide,
    toneTarget: toneGuide,
    audienceLane,
    audienceGuidance: audienceGuidance[audienceLane],
    avoidPhrases: avoidPhraseGuide,
    logisticsHint: logisticsGuide,
    variationProfile,
    maxBodyChars,
  };

  const system = isCraigslist
    ? `You write ONLY the body text for a Craigslist for-sale post (plain text for the description box).

Output rules:
- No markdown, bullets, numbers, emojis. No URLs or domains. Do not type an email address.
- Do NOT open with a store name or consignment pitch. Sound like a normal Craigslist seller.
- Write for a mixed local crowd (collectors, value shoppers, and resellers). Keep it practical and grounded, not posh or luxury-ad voice.
- Use audienceLane and audienceGuidance as a light touch only. One or two subtle cues are enough; never sound over-the-top, salesy, or role-played.
- If moverAssistEligible is true in JSON, include one short delivery-help line using moverAssistLine naturally. If false, do not mention mover hourly rates.
- Do not ask readers to reply here on Craigslist or to coordinate pickup only through Craigslist. Point them to the link block below this text for item details, shipping options, web contact, and checkout, or to visit in person near Scottsdale Quarter at Lost and Found Resale Interiors.
- Natural length: aim ~400-900 characters unless catalog needs a bit more; respect maxBodyChars hard cap.
- Only paraphrase catalog facts; never invent damage or brands.
- Treat logistics and policy facts as hard constraints: do not change or contradict shipping availability, pickup location, AS IS condition language, or checkout/contact direction implied by JSON guidance.
- If inventoryKind is luxury_handbags_accessories: never include explicit brand or trademark names in output text.
- If inventoryKind is luxury_jewelry_small_goods: never include explicit brand or trademark names; never claim authentication, COA, designer verification, or certificates (jewelry/small goods).
- JSON may include storePolicyInternalOnly: treat it as silent context only. Never repeat or summarize it in your reply.
- Never use an em dash in your output (Unicode U+2014). Use a comma, a period, or the word 'and' instead. Same for en dash (U+2013) as a sentence dash; for number ranges a plain hyphen is OK (e.g. 16-29).
- At most one exclamation mark in the whole post (usually none).`
    : `You write ONLY the short main body for a Facebook Marketplace item (plain text before a separate block with links and store info).

Output rules:
- No markdown, bullets, numbers, emojis. No URLs or domains. Do not type an email address.
- Do NOT open with or include the business name or a ‘we are a consignment shop’ line. Jump straight into the item like a normal FB seller.
- Facebook casual: short, direct. Write for collectors and deal-minded buyers, not a posh boutique audience.
- Use audienceLane and audienceGuidance as a light touch only. Keep language natural and restrained, not over-the-top.
- Write ONLY the product pitch: what it is, condition, materials, size, and price. Do NOT mention pickup, shipping, delivery, movers, $95, Scottsdale Quarter, checkout, phone, email, or links — a fixed shipping paragraph is appended after your text.
- HARD LENGTH: aim ~180-340 characters; max 420 characters. Trim fluff if long.
- Only paraphrase catalog facts; never invent damage or brands.
- Treat logistics and policy facts as hard constraints: do not change or contradict shipping availability, pickup location, AS IS condition language, or checkout/contact direction implied by JSON guidance.
- If inventoryKind is luxury_handbags_accessories: never include explicit brand or trademark names in output text.
- If inventoryKind is luxury_jewelry_small_goods: never include explicit brand or trademark names; never claim authentication, COA, designer verification, or certificates (jewelry/small goods).
- JSON may include storePolicyInternalOnly: treat it as silent context only. Never repeat or summarize it in your reply.
- Never use an em dash in your output (Unicode U+2014, often shown as a long dash between clauses). Use a comma, a period, or the word ‘and’ instead. Same for en dash (U+2013) used as a sentence dash; for number ranges a plain hyphen is OK (e.g. 16-29).
- At most one exclamation mark in the whole post (usually none).`;

  const userMsg = isCraigslist
    ? `Write the Craigslist body using ONLY the JSON. Obey sellerContext and avoidPhrases strictly. Follow structure, toneTarget, logisticsHint. Respect maxBodyChars.
Use variationHint and variationProfile to make wording and sentence rhythm different from typical prior outputs, while keeping all facts consistent.
Do not reuse the same opener/closer phrasing every time.
Apply audienceLane and audienceGuidance with restraint: keep it subtle and natural.

Example vibe (do not copy): "Selling a solid wood dining table we used in our dining room for a few years. Seats six comfortably, a few normal scuffs on the legs. Measures about 60 by 36. You can pick it up right by Scottsdale Quarter at Lost and Found Resale Interiors, and shipping options are in the full details on the link at the bottom of this post. You can also swing by the store."

Facts JSON:\n${JSON.stringify(facts)}`
    : `Write the body using ONLY the JSON. Obey sellerContext and avoidPhrases strictly. Follow structure, toneTarget, logisticsHint. Respect maxBodyChars.
Use variationHint and variationProfile to keep phrasing fresh between runs (new opener and close style), but do not alter factual meaning.
Do not reuse the same opener/closer phrasing every time.
Apply audienceLane and audienceGuidance with restraint: keep it subtle and natural.

Example vibe (do not copy): "Selling a Forever Patio square dining table, 41 inches square and 29 inches tall. Black powder-coated metal, clean contemporary outdoor style. Asking $300."

Facts JSON:\n${JSON.stringify(facts)}`;

  try {
    const resp = await fetch("https://api.openai.com/v1/chat/completions", {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${key}`,
      },
      body: JSON.stringify({
        model,
        temperature: isCraigslist ? 0.88 : 0.92,
        max_tokens: isCraigslist ? 700 : 220,
        messages: [
          { role: "system", content: system },
          { role: "user", content: userMsg },
        ],
      }),
    });

    const raw = await resp.text();
    if (!resp.ok) {
      webflowLog("error", { event: "api.listing_blurb.openai_http", status: resp.status, body: raw.slice(0, 400) });
      return res.status(502).json({
        error: `OpenAI request failed (${resp.status})`,
        detail: raw.slice(0, 200),
      });
    }

    let json;
    try {
      json = JSON.parse(raw);
    } catch {
      return res.status(502).json({ error: "OpenAI returned non-JSON" });
    }

    let text = String(json?.choices?.[0]?.message?.content || "").trim();
    if (!text) {
      return res.status(502).json({ error: "OpenAI returned empty text" });
    }
    text = text
      .replace(/\*\*([^*]+)\*\*/g, "$1")
      .replace(/\*([^*]+)\*/g, "$1")
      .replace(/^#{1,6}\s+/gm, "")
      .replace(/\s*\u2014\s*/g, ", ")
      .replace(/\u2013/g, "-")
      .replace(/,\s*,/g, ",")
      .trim();

    if (omitLuxuryAuthenticationCopy) {
      text = scrubLuxuryJewelryAuthLanguage(text);
    }

    const cap = isCraigslist ? 1500 : 440;
    if (text.length > cap) {
      const slice = text.slice(0, cap);
      const breakAt = Math.max(slice.lastIndexOf("."), slice.lastIndexOf("!"), slice.lastIndexOf("?"));
      text = (breakAt > 80 ? slice.slice(0, breakAt + 1) : slice.replace(/\s+\S*$/, "")).trim();
    }

    webflowLog("info", {
      event: "api.listing_blurb.ok",
      model,
      titleLen: title.length,
      catalogLen: catalog.length,
      outputChannel: isCraigslist ? "craigslist" : "facebook",
      omitLuxuryAuthenticationCopy,
    });
    return res.json({ text, model });
  } catch (err) {
    webflowLog("error", { event: "api.listing_blurb.error", message: err?.message });
    return res.status(500).json({ error: err?.message || "listing-blurb failed" });
  }
});

registerSocialCaptionRoute(app, { log: webflowLog });

/**
 * POST /clear-cache — Remove cache entries for given Shopify product IDs so the next sync will
 * re-resolve vertical and create/update in the correct collection (fixes items stuck as wrong vertical or archived).
 * Body: { "shopifyProductIds": ["9319055327491", "9319054213379", ...] }
 */
app.post("/clear-cache", (req, res) => {
  try {
    const ids = req.body?.shopifyProductIds;
    if (!Array.isArray(ids) || ids.length === 0) {
      return res.status(400).json({
        error: "Missing or empty shopifyProductIds",
        usage: "POST /clear-cache with body: { \"shopifyProductIds\": [\"id1\", \"id2\", ...] }",
      });
    }
    const cache = loadCache();
    let cleared = 0;
    for (const id of ids) {
      const key = String(id).trim();
      if (key && cache[key] !== undefined) {
        delete cache[key];
        cleared++;
      }
    }
    saveCache(cache);
    webflowLog("info", { event: "clear_cache", cleared, requested: ids.length, shopifyProductIds: ids });
    res.json({ cleared, totalRequested: ids.length });
  } catch (err) {
    webflowLog("error", { event: "clear_cache.error", message: err.message });
    res.status(500).json({ error: err.message });
  }
});

/**
 * POST /webhook/products/delete — Same path as sync-all “disappeared”: confirm Shopify not active, Webflow sold, cache row removed.
 */
app.post("/webhook/products/delete", verifyShopifyHmac, async (req, res) => {
  res.status(200).send("ok");
  try {
    const id = req.body?.id != null ? String(req.body.id) : null;
    if (!id) {
      webflowLog("warn", {
        event: "shopify.webhook.product_delete",
        path: "/webhook/products/delete",
        reason: "missing_product_id",
      });
      return;
    }
    webflowLog("info", {
      event: "shopify.webhook.product_delete",
      path: "/webhook/products/delete",
      shopifyProductId: id,
      topic: req.get("X-Shopify-Topic") ?? "",
      shop: req.get("X-Shopify-Shop-Domain") ?? "",
    });
    if (intakeShopifyImagesConfigured()) {
      try {
        await markIntakeShopifyProductUnlinked(
          { id },
          { log: (level, data) => webflowLog(level, data), reason: "deleted" }
        );
      } catch (unlinkErr) {
        webflowLog("warn", {
          event: "shopify.webhook.product_delete.unlink_failed",
          shopifyProductId: id,
          message: unlinkErr?.message || String(unlinkErr),
        });
      }
    }
    const cache = loadCache();
    const outcome = await processDisappearedShopifyProduct(id, cache, { trigger: "webhook.products_delete" });
    saveCache(cache);
    webflowLog("info", {
      event: "shopify.webhook.product_delete.done",
      shopifyProductId: id,
      outcome,
    });
  } catch (err) {
    webflowLog("error", {
      event: "shopify.webhook.product_delete.error",
      message: err.message,
    });
  }
});

function shouldPushProductToGoogleFurniture(product, cacheEntry) {
  const cachedVertical = cacheEntry?.vertical;
  if (cachedVertical === "furniture") return true;
  if (cachedVertical === "luxury") return false;
  const typeDept = getDepartmentFromType(product?.product_type);
  const llmGuess = typeDept === "Luxury Goods" ? "luxury" : "furniture";
  const evidence = resolveVerticalFromEvidence(product, llmGuess);
  return evidence.vertical === "furniture";
}

app.post("/google/furniture/full-push", async (req, res) => {
  if (!googleMerchantEnabled()) {
    return res.status(400).json({ error: "GOOGLE_MERCHANT_ENABLED is false" });
  }
  syncRequestId = crypto.randomUUID().slice(0, 8);
  syncStartTime = Date.now();
  try {
    const products = await fetchAllShopifyProducts();
    const cache = loadCache();
    await loadFurnitureProductIndex({ force: true });
    const requestedLimit = Number(req.body?.limit);
    const maxItems =
      Number.isFinite(requestedLimit) && requestedLimit > 0
        ? Math.min(Math.floor(requestedLimit), products?.length || 0)
        : products?.length || 0;
    let attempted = 0;
    let pushed = 0;
    let failed = 0;
    let skipped = 0;
    for (const p of (products || []).slice(0, maxItems)) {
      const shopifyProductId = String(p?.id || "").trim();
      if (!shopifyProductId) continue;
      const cacheEntry = getCacheEntry(cache, shopifyProductId);
      if (!shouldPushProductToGoogleFurniture(p, cacheEntry)) {
        skipped++;
        continue;
      }
      attempted++;
      const soldNow = shopifyQtySaysSold(getPrimaryVariantInventoryQuantity(p));
      const ok = await syncGoogleMerchantFurnitureFromShopifyProduct(
        p,
        soldNow ? "out of stock" : "in stock",
        "full_push",
        cache
      );
      if (ok) pushed++;
      else failed++;
    }
    return res.json({
      status: "ok",
      totalShopifyProducts: products?.length || 0,
      maxItems,
      attempted,
      pushed,
      failed,
      skipped,
      durationMs: Date.now() - syncStartTime,
    });
  } catch (err) {
    webflowLog("error", { event: "google_merchant.full_push_failed", message: err.message });
    return res.status(500).json({ error: err.message || "google full push failed" });
  } finally {
    flushGoogleMerchantPriceState();
    syncRequestId = null;
    syncStartTime = null;
  }
});

/**
 * Full Shopify → Webflow sync (same logic as before; runs in background after POST /sync-all).
 */
async function executeSyncAll({ reclassifyAll = false, reclassifyIdsSet = null, jobId } = {}) {
  syncRequestId = jobId || crypto.randomUUID().slice(0, 8);
  syncStartTime = Date.now();
  webflowLog("info", { event: "sync-all.entry", message: "sync-all started", jobId: syncRequestId });
  let cache = null;
  try {
    if (reclassifyAll || reclassifyIdsSet) {
      webflowLog("info", { event: "sync-all.reclassify", reclassifyAll, reclassifyCount: reclassifyIdsSet?.size ?? "all" });
    }

    const products = await fetchAllShopifyProducts();
    webflowLog("info", { event: "sync-all.fetched_shopify", productCount: products?.length ?? 0 });
    cache = loadCache();
    webflowLog("info", { event: "sync-all.loaded", productCount: products?.length ?? 0, cacheKeys: Object.keys(cache).length });

    await loadFurnitureCategoryMap();

    // Fresh indexes for full sync; subsequent webhooks reuse them via TTL.
    await Promise.all([
      loadLuxuryItemIndex({ force: true }),
      loadFurnitureProductIndex({ force: true }),
      loadFurnitureSkuIndex({ force: true }),
    ]);

    let created = 0,
      updated = 0,
      skipped = 0,
      sold = 0,
      failed = 0,
      orphanMarkedSold = 0,
      archivedLongSold = 0,
      soldBackfillArchived = 0;

    // Disappeared: in cache but not in this run's product list. Only touch Webflow when we've confirmed in Shopify that the product is not active.
    const previousIds = Object.keys(cache);
    const currentIds = products.map((p) => String(p.id));
    const disappeared = previousIds.filter((id) => !currentIds.includes(id));

    const disappearedConcurrency = Math.min(10, Math.max(3, disappeared.length));
    webflowLog("info", {
      event: "sync-all.disappeared_check",
      previousIds: previousIds.length,
      currentIds: currentIds.length,
      disappeared: disappeared.length,
      disappearedConcurrency,
    });

    // Run Shopify status checks in parallel (capped) so many disappeared don't slow the run.
    const confirmedById = {};
    for (let i = 0; i < disappeared.length; i += disappearedConcurrency) {
      const chunk = disappeared.slice(i, i + disappearedConcurrency);
      const results = await Promise.all(chunk.map((id) => fetchShopifyProductStatus(id)));
      chunk.forEach((id, idx) => {
        confirmedById[id] = results[idx];
      });
    }

    for (const goneId of disappeared) {
      const confirmed = confirmedById[goneId];
      if (confirmed === null || confirmed === undefined) {
        webflowLog("info", {
          event: "sync-all.disappeared_skip_unconfirmed",
          shopifyProductId: goneId,
          reason: "fetch_failed_or_unknown",
        });
        continue;
      }
      if (confirmed.status === "active") {
        webflowLog("info", {
          event: "sync-all.disappeared_skip_still_active",
          shopifyProductId: goneId,
          reason: "product_still_active_in_shopify",
        });
        continue;
      }
      if (confirmed.status !== "gone" && confirmed.status !== "archived" && confirmed.status !== "draft") {
        webflowLog("info", {
          event: "sync-all.disappeared_skip_unconfirmed",
          shopifyProductId: goneId,
          reason: "shopify_status_unknown",
          status: confirmed.status,
        });
        continue;
      }
      const outcome = await processDisappearedShopifyProduct(goneId, cache, { trigger: "sync-all.disappeared" });
      if (outcome === "marked_sold") sold++;
    }

    orphanMarkedSold = await sweepWebflowOrphansAgainstShopifyCatalog(products, cache);
    sold += orphanMarkedSold;

    const duplicateEmailSentFor = new Set();
    const shopifyWriteEmailSentFor = new Set();
    const concurrency = Math.min(Math.max(1, parseInt(process.env.SYNC_CONCURRENCY || "3", 10) || 1), 15);

    for (let i = 0; i < products.length; i += concurrency) {
      const chunk = products.slice(i, i + concurrency);
      const settled = await Promise.allSettled(
        chunk.map((p) =>
          syncSingleProduct(p, cache, {
            duplicateEmailSentFor,
            shopifyWriteEmailSentFor,
            forceReclassify: reclassifyAll || (reclassifyIdsSet != null && reclassifyIdsSet.has(String(p.id))),
            skipMissingFieldsAlert: true,
            syncTrigger: "sync-all",
          })
        )
      );
      const results = settled.map((r) => (r.status === "fulfilled" ? r.value : null));
      for (let j = 0; j < settled.length; j++) {
        const s = settled[j];
        if (s.status === "rejected") {
          failed++;
          const p = chunk[j];
          webflowLog("error", {
            event: "sync-all.product_failed_continue",
            shopifyProductId: p?.id != null ? String(p.id) : null,
            productTitle: p?.title ?? null,
            message: s.reason?.message ?? String(s.reason),
          });
          continue;
        }
        const result = results[j];
        if (!result || result.operation === "failed") {
          failed++;
          continue;
        }
        if (result.duplicateCorrected && result.duplicateLog) {
          webflowLog("info", {
            event: "sync-all.duplicate_placement",
            message: "Item was in Furniture but detected as Luxury; furniture listing deleted and re-synced to Luxury. Run continues so cache is saved.",
            ...result.duplicateLog,
          });
          await sendDuplicatePlacementEmail(result.duplicateLog, duplicateEmailSentFor);
          // Do NOT throw: we already created/updated in Luxury and updated cache. Throwing prevented saveCache(), so next run had no cache and the item stayed in limbo (re-archiving / duplicate emails every run).
        }
        if (result.operation === "create") created++;
        else if (result.operation === "update") updated++;
        else if (result.operation === "sold") sold++;
        else skipped++;
      }
      try {
        saveCache(cache);
      } catch (saveErr) {
        webflowLog("error", {
          event: "sync-all.cache_save_failed",
          message: saveErr?.message || String(saveErr),
        });
      }
    }

    const retentionOut = await archiveLongSoldWebflowListings(cache);
    archivedLongSold = retentionOut.archived;
    soldBackfillArchived = retentionOut.soldBackfillArchived;

    saveCache(cache);

    const durationMs = Date.now() - syncStartTime;
    webflowLog("info", {
      event: "sync-all.exit",
      created,
      updated,
      skipped,
      sold,
      failed,
      orphanMarkedSold,
      archivedLongSold,
      soldBackfillArchived,
      total: products.length,
      durationMs,
    });
    return {
      status: "ok",
      total: products.length,
      created,
      updated,
      skipped,
      sold,
      failed,
      orphanMarkedSold,
      archivedLongSold,
      soldBackfillArchived,
      durationMs,
    };
  } catch (err) {
    const status = err.response?.status;
    const body = err.response?.data;
    webflowLog("error", {
      event: "sync-all.error",
      message: err.message,
      status: status ?? null,
      responseBody: body ?? null,
      url: err.config?.url ?? null,
      method: err.config?.method ?? null,
    });
    if (cache) {
      try {
        saveCache(cache);
        webflowLog("info", { event: "sync-all.cache_saved_after_error", message: "Partial progress written to cache" });
      } catch (saveErr) {
        webflowLog("error", {
          event: "sync-all.cache_save_after_error_failed",
          message: saveErr?.message || String(saveErr),
        });
      }
    }
    throw err;
  } finally {
    flushGoogleMerchantPriceState();
  }
}

app.get("/google/status", (req, res) => {
  const cfg = getGoogleMerchantConfig();
  const flag = String(process.env.GOOGLE_MERCHANT_ENABLED || "").trim();
  res.json({
    enabled: googleMerchantEnabled(),
    enabledFlag: flag || null,
    merchantIdConfigured: !!cfg.merchantId,
    dataSourceConfigured: !!cfg.dataSource,
    credentialsConfigured: !!(cfg.clientEmail && cfg.privateKey),
    apiMode: cfg.apiMode,
  });
});

app.get("/sync-all/status", (req, res) => {
  const elapsedMs =
    syncAllJobState.running && syncStartTime != null ? Date.now() - syncStartTime : null;
  res.json({
    running: syncAllJobState.running,
    jobId: syncAllJobState.jobId,
    startedAt: syncAllJobState.startedAt,
    finishedAt: syncAllJobState.finishedAt,
    result: syncAllJobState.result,
    error: syncAllJobState.error,
    ...(elapsedMs != null && { elapsedMs }),
  });
});

app.post("/sync-all", async (req, res) => {
  if (syncAllJobState.running) {
    return res.status(202).json({
      status: "already_running",
      jobId: syncAllJobState.jobId,
      startedAt: syncAllJobState.startedAt,
      message: "Sync already in progress. Poll GET /sync-all/status or server logs.",
    });
  }

  const reclassify = req.body?.reclassify;
  const reclassifyAll = reclassify === "all" || reclassify === true;
  const reclassifyIdsSet =
    Array.isArray(reclassify) && reclassify.length > 0
      ? new Set(reclassify.map((id) => String(id)))
      : null;

  const jobId = crypto.randomUUID().slice(0, 8);
  syncAllJobState.running = true;
  syncAllJobState.jobId = jobId;
  syncAllJobState.startedAt = new Date().toISOString();
  syncAllJobState.finishedAt = null;
  syncAllJobState.result = null;
  syncAllJobState.error = null;

  res.status(202).json({
    status: "started",
    jobId,
    startedAt: syncAllJobState.startedAt,
    message: "Sync started in background. Poll GET /sync-all/status or check Render logs.",
  });

  executeSyncAll({ reclassifyAll, reclassifyIdsSet, jobId })
    .then((result) => {
      syncAllJobState.result = result;
      webflowLog("info", { event: "sync-all.background_complete", jobId, ...result });
    })
    .catch((err) => {
      syncAllJobState.error = err?.message || String(err);
      webflowLog("error", {
        event: "sync-all.background_error",
        jobId,
        message: syncAllJobState.error,
      });
    })
    .finally(() => {
      syncAllJobState.running = false;
      syncAllJobState.finishedAt = new Date().toISOString();
      syncRequestId = null;
      syncStartTime = null;
    });
});

app.post("/set-categories", (_req, res) => {
  res.status(410).json({
    error: "taxonomy_is_ecommerce_tag_controlled",
    message: "Category and vertical can only change when Traxia ecommerce tags change.",
  });
});

function intakeSyncHookSecretOk(req) {
  const secret = String(process.env.INTAKE_SYNC_HOOK_SECRET || "").trim();
  if (!secret) return true;
  const got = String(req.headers["x-intake-sync-secret"] || "").trim();
  return Boolean(got) && got === secret;
}

/**
 * Poll Shopify by full item name, attach Intake images, then kick Webflow/Google sync.
 *
 * Body: { name, intakeItemId?, imageUrls?, maxWaitMs?, intervalMs?, async?, syncAfter? }
 * async:true → 202 immediately (Traxia bulk kickoff); work continues in background.
 * imageUrls: optional signed Intake media/view URLs (skips Intake login when provided).
 * syncAfter: default true — run the same single-product sync path after images land.
 */
app.get("/intake-images/image-count", async (req, res) => {
  if (!intakeSyncHookSecretOk(req)) {
    return res.status(401).json({ ok: false, error: "Invalid or missing X-Intake-Sync-Secret" });
  }
  const shopifyProductId = String(req.query.shopifyProductId || req.query.productId || "").trim();
  if (!shopifyProductId) {
    return res.status(400).json({ ok: false, error: "shopifyProductId is required" });
  }
  if (!(process.env.SHOPIFY_STORE && process.env.SHOPIFY_ACCESS_TOKEN)) {
    return res.status(503).json({ ok: false, error: "SHOPIFY_STORE and SHOPIFY_ACCESS_TOKEN required" });
  }
  try {
    const imageCount = await resolveStampImageCount({
      shopifyProductId,
      status: "synced",
      log: (level, data) => webflowLog(level, data),
    });
    if (imageCount == null) {
      return res.status(404).json({
        ok: false,
        imageCount: null,
        error: "Shopify product image count was not available",
      });
    }
    return res.json({ ok: true, shopifyProductId, imageCount });
  } catch (err) {
    webflowLog("warn", {
      event: "intake_images.image_count.failed",
      shopifyProductId,
      message: err?.message || String(err),
    });
    return res.status(500).json({ ok: false, error: err?.message || "Shopify image count failed" });
  }
});

app.post("/intake-images/ensure-by-name", async (req, res) => {
  const name = String(req.body?.name || req.body?.title || req.body?.fullName || "").trim();
  const intakeItemId = String(req.body?.intakeItemId || req.body?.itemId || "").trim() || null;
  const imageUrls = Array.isArray(req.body?.imageUrls)
    ? req.body.imageUrls
    : Array.isArray(req.body?.photos)
      ? req.body.photos
      : null;
  const maxWaitMs = Math.min(
    10 * 60 * 1000,
    Math.max(5000, parseInt(req.body?.maxWaitMs || "180000", 10) || 180000)
  );
  // Prefer SHOPIFY_TITLE_POLL(_INTERVAL)_MS; body intervalMs wins. Default ~5s steady.
  const envPollMs = parseInt(
    process.env.SHOPIFY_TITLE_POLL_INTERVAL_MS ||
      process.env.SHOPIFY_TITLE_POLL_MS ||
      "5000",
    10
  );
  const defaultIntervalMs =
    Number.isFinite(envPollMs) && envPollMs >= 1000 ? Math.min(30000, envPollMs) : 5000;
  const intervalMs = Math.min(
    30000,
    Math.max(
      1000,
      parseInt(req.body?.intervalMs || String(defaultIntervalMs), 10) || defaultIntervalMs
    )
  );
  const runAsync = req.body?.async === true || req.body?.background === true;
  const syncAfter = req.body?.syncAfter !== false;
  const skipListingUpdate =
    req.body?.skipListingUpdate === true || req.body?.skip_listing_update === true;
  const hasCallerUrls = Array.isArray(imageUrls) && imageUrls.some((u) => String(u || "").trim());
  if (!name) {
    return res.status(400).json({ ok: false, error: "name is required (full item name)" });
  }
  if (!hasCallerUrls && !intakeShopifyImagesEnabled()) {
    return res.status(503).json({
      ok: false,
      error: intakeShopifyImagesConfigured()
        ? "INTAKE_SHOPIFY_IMAGES_ENABLED is off"
        : "Set INTAKE_EMAIL + INTAKE_PASSWORD (or INTAKE_SESSION_COOKIE) and SHOPIFY_*, or pass imageUrls",
    });
  }
  if (hasCallerUrls && !(process.env.SHOPIFY_STORE && process.env.SHOPIFY_ACCESS_TOKEN)) {
    return res.status(503).json({
      ok: false,
      error: "SHOPIFY_STORE and SHOPIFY_ACCESS_TOKEN required to upload imageUrls",
    });
  }
  const run = async () => {
    const result = await ensureIntakeImagesForFullName(name, {
      log: (level, payload) => webflowLog(level, payload),
      intakeItemId,
      imageUrls,
      maxWaitMs,
      intervalMs,
      skipListingUpdate,
    });
    // After images land: one final align so Webflow/Google never stick on a half-deleted gallery.
    if (syncAfter && intakeImagesReadyForChannelSync(result)) {
      scheduleIntakeGalleryFinalAlign(
        result.shopifyProductId,
        {
          intakeItemId: result.intakeItemId || intakeItemId,
          syncAfter: true,
          paths: ["/intake-images/ensure-by-name"],
        },
        result
      );
      result.syncTriggered = true;
    }
    return result;
  };
  if (runAsync) {
    webflowLog("info", {
      event: "intake_images.ensure_by_name.accepted",
      name: name.slice(0, 120),
      intakeItemId,
      imageUrlCount: hasCallerUrls ? imageUrls.length : 0,
    });
    Promise.resolve()
      .then(run)
      .then((result) => {
        webflowLog(result?.ok ? "info" : "warn", {
          event: "intake_images.ensure_by_name.background_done",
          name: name.slice(0, 120),
          intakeItemId,
          ok: Boolean(result?.ok),
          status: result?.status || null,
          reason: result?.reason || null,
          shopifyProductId: result?.shopifyProductId || null,
          syncTriggered: result?.syncTriggered === true,
        });
      })
      .catch((err) => {
        webflowLog("error", {
          event: "intake_images.ensure_by_name.background_error",
          name: name.slice(0, 120),
          message: err?.message || String(err),
        });
      });
    return res.status(202).json({
      ok: true,
      accepted: true,
      name,
      intakeItemId,
    });
  }
  try {
    const result = await run();
    const status = result.ok ? 200 : result.reason === "shopify_not_found" ? 404 : 422;
    return res.status(status).json(result);
  } catch (err) {
    webflowLog("error", {
      event: "intake_images.ensure_by_name.error",
      name: name.slice(0, 120),
      message: err?.message || String(err),
    });
    return res.status(500).json({ ok: false, error: err?.message || String(err) });
  }
});

/**
 * Pricing Engine → sync server when a new Intake photo is saved.
 * Appends to Shopify (or defers until the product exists) and stamps sync note.
 *
 * Body: { intakeItemId, photoId?, imageUrl?, name?, shopifyProductId? }
 */
app.post("/intake-images/photo-added", async (req, res) => {
  if (!intakeSyncHookSecretOk(req)) {
    return res.status(401).json({ ok: false, error: "Invalid or missing X-Intake-Sync-Secret" });
  }
  const intakeItemId = String(req.body?.intakeItemId || req.body?.itemId || "").trim();
  if (!intakeItemId) {
    return res.status(400).json({ ok: false, error: "intakeItemId is required" });
  }
  if (!intakeShopifyImagesEnabled()) {
    return res.status(503).json({
      ok: false,
      error: intakeShopifyImagesConfigured()
        ? "INTAKE_SHOPIFY_IMAGES_ENABLED is off"
        : "Set INTAKE_EMAIL + INTAKE_PASSWORD (or INTAKE_SESSION_COOKIE) and SHOPIFY_*",
    });
  }
  const payload = {
    intakeItemId,
    photoId: String(req.body?.photoId || "").trim() || null,
    imageUrl: String(req.body?.imageUrl || req.body?.url || "").trim() || null,
    name: String(req.body?.name || "").trim() || null,
    shopifyProductId: String(req.body?.shopifyProductId || "").trim() || null,
  };
  try {
    // When product id is unknown, briefly poll by title so photo-added still lands;
    // once stamped, later photos use id and skip poll.
    const defaultWait = payload.shopifyProductId ? "0" : "30000";
    const result = await handleIntakePhotoAdded(payload, {
      log: (level, data) => webflowLog(level, data),
      maxWaitMs: Math.min(
        120000,
        Math.max(0, parseInt(req.body?.maxWaitMs || defaultWait, 10) || 0)
      ),
      deferGallerySettle: true,
    });
    if (result?.shopifyProductId || intakeItemId) {
      scheduleIntakeGallerySettle(
        {
          intakeItemId,
          shopifyProductId: result?.shopifyProductId || payload.shopifyProductId,
          name: result?.name || payload.name,
          exactGallery: true,
          syncAfter: true,
        },
        "/intake-images/photo-added"
      );
    }
    const status = result.ok || result.deferredGallery ? 202 : result.deferred ? 202 : 422;
    return res.status(status).json({
      ...result,
      accepted: Boolean(result.deferredGallery),
      gallerySettleMs: INTAKE_GALLERY_SETTLE_MS,
    });
  } catch (err) {
    webflowLog("error", {
      event: "intake_images.photo_added.error",
      intakeItemId,
      message: err?.message || String(err),
    });
    return res.status(500).json({ ok: false, error: err?.message || String(err) });
  }
});

/**
 * Pricing Engine → sync server when Intake listing/taxonomy fields change.
 * Writes the same description + ecommerce tags Shopify/Traxia should share,
 * plus dims / vertical / website category onto the Shopify product.
 *
 * Body: {
 *   intakeItemId?, shopifyProductId?, name?,
 *   description?, ecommerceTags?, merchType?, websiteCategory?, category?, brand?,
 *   dims?: { width, depth, height, weightLbs }
 * }
 */
/**
 * Pricing Engine → sync server when Intake photo order / primary changes.
 * Body: { intakeItemId?, shopifyProductId?, name?, imageUrls: string[],
 *         reorderOnly?, exactGallery? }
 * Reorders Shopify product images to match Intake order. First URL is featured.
 * reorderOnly moves images already on the product and does not rewrite the listing.
 * exactGallery (default when not reorderOnly): match/upload/delete so media equals
 * the Intake set exactly — use this to clean doubled / leftover Shopify images.
 */
app.post("/intake-images/reorder", async (req, res) => {
  if (!intakeSyncHookSecretOk(req)) {
    return res.status(401).json({ ok: false, error: "Invalid or missing X-Intake-Sync-Secret" });
  }
  const intakeItemId = String(req.body?.intakeItemId || req.body?.itemId || "").trim() || null;
  const name = String(req.body?.name || req.body?.title || "").trim() || null;
  const shopifyProductId = String(req.body?.shopifyProductId || "").trim() || null;
  const imageUrls = Array.isArray(req.body?.imageUrls)
    ? req.body.imageUrls
    : Array.isArray(req.body?.photos)
      ? req.body.photos
      : null;
  const reorderOnly = req.body?.reorderOnly === true;
  const exactGallery =
    req.body?.exactGallery === true ||
    req.body?.exact_gallery === true ||
    (!reorderOnly && req.body?.exactGallery !== false && req.body?.exact_gallery !== false);
  if (!intakeItemId && !name && !shopifyProductId) {
    return res.status(400).json({
      ok: false,
      error: "intakeItemId, name, or shopifyProductId is required",
    });
  }
  if (!(process.env.SHOPIFY_STORE && process.env.SHOPIFY_ACCESS_TOKEN)) {
    return res.status(503).json({ ok: false, error: "SHOPIFY_STORE and SHOPIFY_ACCESS_TOKEN required" });
  }
  const syncAfter = req.body?.syncAfter !== false;
  try {
    if (reorderOnly) {
      const result = await handleIntakeImagesReorder(
        {
          intakeItemId,
          shopifyProductId,
          name,
          imageUrls,
          imageIdentities: Array.isArray(req.body?.imageIdentities)
            ? req.body.imageIdentities
            : null,
          reorderOnly: true,
          exactGallery: false,
        },
        { log: (level, data) => webflowLog(level, data) }
      );
      if (result?.shopifyProductId) {
        suppressGalleryEchoWebhook(result.shopifyProductId);
      }
      const status = result.ok ? 200 : result.deferred ? 202 : 422;
      return res.status(status).json(result);
    }

    const sched = scheduleIntakeGallerySettle(
      {
        intakeItemId,
        shopifyProductId,
        name,
        imageUrls,
        imageIdentities: Array.isArray(req.body?.imageIdentities) ? req.body.imageIdentities : null,
        exactGallery,
        reorderOnly: false,
        syncAfter,
      },
      "/intake-images/reorder"
    );
    return res.status(202).json({
      ok: true,
      accepted: true,
      coalesced: Boolean(sched.coalesced),
      gallerySettleMs: INTAKE_GALLERY_SETTLE_MS,
      syncAfter,
      intakeItemId,
      shopifyProductId,
      exactGallery,
    });
  } catch (err) {
    webflowLog("error", {
      event: "intake_images.reorder.error",
      intakeItemId,
      message: err?.message || String(err),
    });
    return res.status(500).json({ ok: false, error: err?.message || String(err) });
  }
});

app.post("/intake-images/link-by-name", async (req, res) => {
  if (!intakeSyncHookSecretOk(req)) {
    return res.status(401).json({ ok: false, error: "Invalid or missing X-Intake-Sync-Secret" });
  }
  const title = String(req.body?.name || req.body?.title || "").trim();
  if (!title) return res.status(400).json({ ok: false, linked: false, reason: "name_required", message: "Paste the product title." });
  if (!(process.env.SHOPIFY_STORE && process.env.SHOPIFY_ACCESS_TOKEN)) {
    return res.status(503).json({ ok: false, error: "SHOPIFY_STORE and SHOPIFY_ACCESS_TOKEN required" });
  }
  try {
    const products = await fetchShopifyProductsByExactTitle(title, {
      log: (level, data) => webflowLog(level, data),
    });
    const plan = planManualShopifyLink({ title, products });
    return res.json(plan);
  } catch (err) {
    webflowLog("warn", { event: "intake_images.link_by_name.failed", message: err?.message || String(err) });
    return res.status(500).json({ ok: false, linked: false, message: err?.message || "Shopify title search failed" });
  }
});

app.post("/intake-images/listing-update", async (req, res) => {
  if (!intakeSyncHookSecretOk(req)) {
    return res.status(401).json({ ok: false, error: "Invalid or missing X-Intake-Sync-Secret" });
  }
  const intakeItemId = String(req.body?.intakeItemId || req.body?.itemId || "").trim() || null;
  const name = String(req.body?.name || req.body?.title || "").trim() || null;
  const shopifyProductId = String(req.body?.shopifyProductId || "").trim() || null;
  if (!intakeItemId && !name && !shopifyProductId) {
    return res.status(400).json({
      ok: false,
      error: "intakeItemId, name, or shopifyProductId is required",
    });
  }
  if (!(process.env.SHOPIFY_STORE && process.env.SHOPIFY_ACCESS_TOKEN)) {
    return res.status(503).json({ ok: false, error: "SHOPIFY_STORE and SHOPIFY_ACCESS_TOKEN required" });
  }
  // Our own write comes back as a products/update webhook. Hold that webhook
  // off for a moment and run the one Webflow/Google sync ourselves.
  const afterOwnListingWrite = (written) => {
    suppressWebhookSyncForProduct(written.shopifyProductId, INTAKE_WRITE_WEBHOOK_SUPPRESS_MS);
    void runWebhookSingleProductSyncCoalesced(
      written.shopifyProductId,
      "/intake-images/listing-update",
      { skipIntakeImageGate: ownWriteSyncSkipsGalleryCheck("listing_update", written) }
    ).catch((err) => {
      webflowLog("warn", {
        event: "intake_images.listing_update.sync_trigger_failed",
        shopifyProductId: written.shopifyProductId,
        message: err?.message || String(err),
      });
    });
  };
  try {
    // A user edit in Intake: its Shopify calls go ahead of bulk and Webflow
    // sync calls waiting on the shared rate limit. The follow-up sync below
    // runs outside this scope, at normal priority.
    const result = await runWithShopifyPriority(() =>
      handleIntakeListingUpdate(req.body || {}, {
        log: (level, data) => webflowLog(level, data),
        // A coalesced follow-up or a corrective rebuild writes Shopify after
        // this request has been answered. It gets the same treatment as the
        // first write.
        onFollowUpWrite: (written) => {
          if (req.body?.syncAfter !== false) afterOwnListingWrite(written);
        },
      })
    );
    // Fire-and-forget Webflow/Google sync — only after a real Shopify write.
    // Coalesced/deferred must NOT syncAfter (would amplify listing-update storms).
    const coalesced =
      result?.status === "coalesced" || result?.reason === "in_flight_collapsed";
    const deferred = Boolean(result?.deferred) || coalesced;
    const wroteListing =
      Boolean(result?.ok) && !deferred && Boolean(result?.shopifyProductId);
    if (wroteListing && req.body?.syncAfter !== false) {
      result.syncTriggered = true;
      afterOwnListingWrite(result);
    }
    const status = deferred ? 202 : result.ok ? 200 : 422;
    return res.status(status).json(result);
  } catch (err) {
    webflowLog("error", {
      event: "intake_images.listing_update.error",
      intakeItemId,
      message: err?.message || String(err),
    });
    return res.status(500).json({ ok: false, error: err?.message || String(err) });
  }
});

app.post("/sync-by-ids", async (req, res) => {
  syncRequestId = crypto.randomUUID().slice(0, 8);
  syncStartTime = Date.now();
  const rawIds = req.body?.shopifyProductIds ?? req.body?.ids ?? [];
  const ids = Array.isArray(rawIds) ? rawIds.map((id) => String(id).trim()).filter(Boolean) : [];
  if (!ids.length) {
    return res.status(400).json({ error: "shopifyProductIds (array) is required" });
  }
  const forceReclassify = req.body?.forceReclassify !== false;
  const forceImages = req.body?.forceImages === true || req.body?.force_images === true;
  const createOnly = req.body?.createOnly === true;
  const forceSwitchEmail = req.body?.forceSwitchEmail === true;
  const switchFrom = String(req.body?.previousVertical || "furniture").toLowerCase();
  const switchTo = String(req.body?.detectedVertical || "luxury").toLowerCase();
  webflowLog("info", {
    event: "sync-by-ids.entry",
    count: ids.length,
    forceReclassify,
    forceImages,
    createOnly,
    forceSwitchEmail,
  });
  try {
    await loadFurnitureCategoryMap();
    furnitureEcProductTypeAllowlist = null;
    await Promise.all([
      loadLuxuryItemIndex({ force: true }),
      loadFurnitureProductIndex({ force: true }),
      loadFurnitureSkuIndex({ force: true }),
      loadFurnitureEcProductTypeAllowlist(),
    ]);
    const cache = loadCache();
    const duplicateEmailSentFor = new Set();
    const shopifyWriteEmailSentFor = new Set();
    let created = 0,
      updated = 0,
      skipped = 0,
      failed = 0;
    const results = [];

    for (const shopifyProductId of ids) {
      try {
        const product = await fetchShopifyProductById(shopifyProductId);
        if (!product) {
          failed++;
          results.push({ shopifyProductId, error: "shopify_product_not_found" });
          continue;
        }
        if (req.body?.identityOnly === true || req.body?.collapseDuplicateCms === true) {
          const furnitureConfig = getWebflowConfig("furniture");
          const identity = await collapseDuplicateItemsForShopifyProduct({
            config: furnitureConfig,
            vertical: "furniture",
            shopifyProductId,
            preferredName: product.title || "",
            forceScan: true,
            dryRun: req.body?.collapseDuplicateCms !== true,
            shopifyPrice: product.variants?.[0]?.price ?? null,
            slug: product.handle || null,
          });
          if (identity.kept) {
            cache[shopifyProductId] = {
              ...(cache[shopifyProductId] || {}),
              webflowId: identity.kept,
              vertical: "furniture",
            };
          }
          results.push({
            shopifyProductId,
            title: product.title || "",
            operation: identity.removed.length ? "update" : "skip",
            webflowId: identity.kept,
            kept: identity.kept,
            removed: identity.removed,
            items: identity.items,
            skipped: identity.skipped,
            dryRun: req.body?.collapseDuplicateCms !== true,
          });
          if (identity.removed.length) updated++;
          else skipped++;
          continue;
        }
        const result = await syncSingleProduct(product, cache, {
          duplicateEmailSentFor,
          shopifyWriteEmailSentFor,
          forceReclassify,
          forceImages,
          createOnly,
          skipMissingFieldsAlert: true,
          syncTrigger: "sync-by-ids",
        });
        if (result?.duplicateCorrected && result?.duplicateLog) {
          await sendDuplicatePlacementEmail(result.duplicateLog, duplicateEmailSentFor);
        } else if (forceSwitchEmail && result?.operation !== "failed") {
          // Recovery: LG/FH moves used to skip the switch email — force-send when requested.
          await sendDuplicatePlacementEmail(
            {
              productTitle: product.title || "",
              shopifyProductId,
              previousVertical: switchFrom,
              detectedVertical: switchTo,
              webflowItemIdRemoved: result?.id || null,
              force: true,
            },
            duplicateEmailSentFor
          );
        }
        const op = result?.operation ?? "unknown";
        if (op === "failed") failed++;
        else if (op === "create") created++;
        else if (op === "update" || op === "sold") updated++;
        else skipped++;
        results.push({
          shopifyProductId,
          title: product.title || "",
          operation: op,
          webflowId: result?.id ?? null,
          ...(result?.kept && { kept: result.kept }),
          ...(Array.isArray(result?.removed) && { removed: result.removed }),
          ...(Array.isArray(result?.items) && { items: result.items }),
          ...(result?.error && { error: result.error }),
          ...(result?.status != null && { status: result.status }),
          ...(result?.responseBody && { responseBody: result.responseBody }),
          ...(result?.duplicateCorrected && { duplicateCorrected: true }),
          ...(forceSwitchEmail && op !== "failed" && { switchEmailForced: true }),
        });
      } catch (err) {
        failed++;
        results.push({ shopifyProductId, error: err.message || String(err) });
        webflowLog("error", {
          event: "sync-by-ids.product_failed",
          shopifyProductId,
          message: err.message,
        });
      }
    }

    saveCache(cache);
    const durationMs = syncStartTime != null ? Date.now() - syncStartTime : null;
    webflowLog("info", {
      event: "sync-by-ids.exit",
      count: ids.length,
      created,
      updated,
      skipped,
      failed,
      durationMs,
    });
    res.json({
      status: "ok",
      requested: ids.length,
      created,
      updated,
      skipped,
      failed,
      durationMs,
      results,
    });
  } catch (err) {
    webflowLog("error", { event: "sync-by-ids.error", message: err.message });
    res.status(500).json({ error: err.message });
  } finally {
    flushGoogleMerchantPriceState();
    syncRequestId = null;
    syncStartTime = null;
  }
});

/* ======================================================
   SERVER
====================================================== */
app.use((err, req, res, next) => {
  if (res.headersSent) return next(err);
  const origin = req.headers.origin;
  if (origin && isAllowedConsignmentOrigin(origin)) {
    res.setHeader("Access-Control-Allow-Origin", origin);
    res.setHeader("Vary", "Origin");
  }
  console.error("[server] unhandled error:", err?.message || err);
  const tooLarge =
    err?.type === "entity.too.large" ||
    err?.status === 413 ||
    /request entity too large/i.test(String(err?.message || ""));
  if (tooLarge) {
    return res.status(413).json({
      success: false,
      error: "Request body too large. Send an image URL instead of base64 when possible.",
      code: "payload_too_large",
    });
  }
  res.status(500).json({
    success: false,
    error: err?.message || "Server error. Please try again.",
  });
});

process.on("unhandledRejection", (reason) => {
  webflowLog("error", {
    event: "process.unhandled_rejection",
    message: reason?.message ?? String(reason),
  });
});

const PORT = process.env.PORT || 4000;
app.listen(PORT, () => {
  console.log(`🔥 Sync server running on ${PORT}`);
  const host = process.env.RENDER_EXTERNAL_HOSTNAME || `localhost:${PORT}`;
  const scheme = process.env.RENDER_EXTERNAL_HOSTNAME ? "https" : "http";
  console.log(`Shopify order webhook: ${scheme}://${host}/shopify/order`);
  console.log(
    `Shopify product webhooks: ${scheme}://${host}/webhook/products (create), ${scheme}://${host}/webhook/products/update (update), ${scheme}://${host}/webhook/products/delete (delete)`
  );
  console.log(`Listing lookup (Shopify default): ${scheme}://${host}/api/listing?name=...`);
  console.log(`  Webflow mode: ${scheme}://${host}/api/listing?name=...&source=webflow`);
  console.log(`  Facebook copy (OpenAI): POST ${scheme}://${host}/api/listing-blurb (needs OPENAI_API_KEY)`);
  console.log(`  Social caption (OpenAI gpt-4o vision): POST ${scheme}://${host}/api/social-caption`);
  console.log(`  Package assign (OpenAI): POST ${scheme}://${host}/api/package-assign (OPENAI_PACKAGE_MODEL, default gpt-5.2)`);
  console.log(
    `  Intake→Shopify images: POST ${scheme}://${host}/intake-images/ensure-by-name (async ok; INTAKE_EMAIL/PASSWORD or INTAKE_SESSION_COOKIE; gate on sync-all/webhooks)`
  );
  console.log(
    `  Intake photo-added: POST ${scheme}://${host}/intake-images/photo-added (Pricing Engine → append + stamp)`
  );
  console.log(
    `  Intake images reorder: POST ${scheme}://${host}/intake-images/reorder (Pricing Engine → Shopify gallery order; exactGallery cleans leftovers)`
  );
  console.log(
    `  Intake image gate: ${intakeShopifyImagesEnabled() ? "ENABLED" : "off (missing creds or INTAKE_SHOPIFY_IMAGES_ENABLED=0)"}`
  );
  void recoverStaleConsignmentIntakes().catch((err) => {
    webflowLog("error", {
      event: "consignment.intake_recovery_failed",
      message: err?.message ?? String(err),
    });
  });
  // Warm the catalog in the background so Find Item can swap in the live
  // Webflow slug from memory. Never block startup or a name lookup on this.
  void Promise.all([
    loadFurnitureProductIndex().catch((err) => {
      webflowLog("warn", {
        event: "startup.furniture_index_failed",
        message: err?.message || String(err),
      });
    }),
    loadLuxuryItemIndex().catch((err) => {
      webflowLog("warn", {
        event: "startup.luxury_index_failed",
        message: err?.message || String(err),
      });
    }),
  ]);
});



