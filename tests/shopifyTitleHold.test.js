import test from "node:test";
import assert from "node:assert/strict";
import axios from "axios";
import {
  buildListingProsePrompt,
  decideShopifyTitleWrite,
  ensureRestorationHardware,
  finalizeListingDescription,
  handleIntakeListingUpdate,
  rememberWebhookFacts,
  resetListingUpdateCoalesceForTests,
  resetOwnListingWriteForTests,
  scalePresenceHint,
  shopifyTitleIsNewerThanIntake,
  snapshotHash,
  titleHasRhBrand,
} from "../lib/shopifyIntakeImages.js";
import { resetShopifyThrottleForTests } from "../lib/shopifyThrottle.js";

/**
 * RH Salvaged Wood Oversized Mirror (TDHXQX): Traxia says "... - 90X56H", Intake
 * still carried an older typed name. A full listing write must not post that stale
 * name over the fresher Shopify/Traxia title, and the description names
 * Restoration Hardware.
 */

const ITEM_ID = "bbbbbbbb-bbbb-4ccc-8ddd-eeeeeeeeeeee";
const PRODUCT_ID = "9301";
const TRAXIA_TITLE = "RH Salvaged Wood Oversized Mirror - 90X56H";
const STALE_INTAKE_NAME = "RH Salvaged Wood Oversized Mirror0 9056";
const SHOPIFY_AT = "2026-12-13T20:00:00Z";
const INTAKE_NEWER = "2026-12-13T20:00:01Z";
const INTAKE_OLDER = "2026-12-13T19:59:59Z";
const BASE =
  "Salvaged wood oversized wall mirror in a rustic style. The oversized scale works well as a full-length mirror and suits larger wall spans where you want a substantial frame presence.";

process.env.SHOPIFY_STORE = "title-hold-store";
process.env.SHOPIFY_ACCESS_TOKEN = "test-token";
process.env.INTAKE_SESSION_COOKIE = "session=test";
process.env.INTAKE_API_BASE = "https://intake.hold.test";
delete process.env.INTAKE_SYNC_HOOK_SECRET;

function arm({ liveTitle = TRAXIA_TITLE, liveTags = "", updatedAt = SHOPIFY_AT, price = "0.00" } = {}) {
  const state = {
    calls: [],
    product: {
      id: Number(PRODUCT_ID),
      title: liveTitle,
      body_html: "",
      tags: liveTags,
      status: "draft",
      updated_at: updatedAt,
      variants: [{ id: 601, sku: "TDHXQX", price }],
    },
  };
  const reply = (config, status, data) => ({ data, status, statusText: String(status), headers: {}, config, request: {} });
  axios.defaults.adapter = async (config) => {
    const url = `${config.baseURL || ""}${config.url || ""}`;
    const method = String(config.method || "get").toUpperCase();
    const body = typeof config.data === "string" && config.data ? JSON.parse(config.data) : config.data;
    const path = url.replace(/^https?:\/\/[^/]+/, "").replace(/^\/admin\/api\/[^/]+/, "");
    const shopify = /myshopify\.com\/admin\//.test(url);
    state.calls.push({ method, path, shopify, body });
    if (shopify) {
      if (path === `/products/${PRODUCT_ID}.json` && method === "GET") return reply(config, 200, { product: state.product });
      if (path === `/products/${PRODUCT_ID}.json` && method === "PUT") {
        Object.assign(state.product, body.product);
        return reply(config, 200, { product: state.product });
      }
      if (/metafields/.test(path) && method === "GET") return reply(config, 200, { metafields: [] });
      if (/metafields/.test(path)) return reply(config, 201, { metafield: { id: 1, ...(body?.metafield || {}) } });
      return reply(config, 404, {});
    }
    return reply(config, 200, { ok: true });
  };
  state.puts = () =>
    state.calls.filter((c) => c.shopify && c.method === "PUT" && c.path === `/products/${PRODUCT_ID}.json`);
  resetShopifyThrottleForTests();
  resetListingUpdateCoalesceForTests();
  resetOwnListingWriteForTests();
  return state;
}

function fullPayload(extra = {}) {
  return {
    intakeItemId: ITEM_ID,
    shopifyProductId: PRODUCT_ID,
    allowOpenAi: false,
    name: STALE_INTAKE_NAME,
    description: BASE,
    replaceBody: true,
    rewriteBody: true,
    notes: "",
    conditionIssues: "",
    ecommerceTags: "",
    merchType: "furniture",
    websiteCategory: "A",
    category: "MIRROR",
    brand: "",
    intakeItem: {
      id: ITEM_ID,
      name: STALE_INTAKE_NAME,
      description: BASE,
      ecommerceTags: "",
      merchType: "furniture",
      websiteCategory: "A",
      category: "MIRROR",
      dimWidth: 90,
      dimDepth: 2,
      dimHeight: 56,
      weightLbs: 300,
    },
    ...extra,
  };
}

test("decideShopifyTitleWrite: last-write-wins truth table", () => {
  const live = TRAXIA_TITLE;
  const base = { liveTitle: live, intakeName: STALE_INTAKE_NAME, shopifyTitleAt: SHOPIFY_AT };
  // No marker / non-explicit: Shopify wins.
  assert.equal(decideShopifyTitleWrite({ ...base }).send, false);
  assert.equal(decideShopifyTitleWrite({ ...base, snapshotTitle: "none" }).send, false);
  assert.equal(decideShopifyTitleWrite({ ...base, snapshotTitle: snapshotHash("old") }).send, false);
  // Explicit name edit without clock: hold (stale concurrent path).
  assert.equal(
    decideShopifyTitleWrite({ ...base, syncFields: ["name"] }).reason,
    "no_intake_name_time"
  );
  // Explicit name edit older than Shopify webhook: hold.
  assert.equal(
    decideShopifyTitleWrite({
      ...base,
      syncFields: ["name"],
      nameEditedAt: INTAKE_OLDER,
    }).send,
    false
  );
  // Explicit name edit newer than Shopify: Intake wins.
  assert.equal(
    decideShopifyTitleWrite({
      ...base,
      syncFields: ["name"],
      nameEditedAt: INTAKE_NEWER,
    }).send,
    true
  );
  // Same title: nothing to send.
  assert.equal(decideShopifyTitleWrite({ ...base, intakeName: live }).send, false);
  // Shopify blank: Intake may fill.
  assert.equal(decideShopifyTitleWrite({ intakeName: live, liveTitle: "" }).send, true);
  // shopifyTitleIsNewerThanIntake mirrors hold = !send when titles differ.
  assert.equal(shopifyTitleIsNewerThanIntake({ ...base }), true);
  assert.equal(
    shopifyTitleIsNewerThanIntake({
      ...base,
      syncFields: ["name"],
      nameEditedAt: INTAKE_NEWER,
    }),
    false
  );
});

test("a full write with a stale Intake name leaves the Traxia title alone", async () => {
  const backend = arm();
  const result = await handleIntakeListingUpdate(fullPayload({ snapshotTitle: "none" }));
  assert.equal(result.ok, true);
  assert.equal(result.titleHeld, true);
  const puts = backend.puts();
  assert.ok(puts.length >= 1);
  for (const put of puts) assert.equal(put.body.product.title, undefined);
  assert.equal(backend.product.title, TRAXIA_TITLE);
});

test("the same write still lands the body and heals the empty tags", async () => {
  const backend = arm({ liveTags: "" });
  await handleIntakeListingUpdate(fullPayload({ snapshotTitle: "none" }));
  const sent = Object.assign({}, ...backend.puts().map((p) => p.body.product));
  assert.match(String(sent.body_html || ""), /Restoration Hardware/);
  assert.doesNotMatch(String(sent.body_html || "").replace(/Restoration Hardware/g, ""), /\bRH\b/);
  assert.match(String(sent.tags || ""), /FH/);
});

test("an Intake name edit newer than Shopify still reaches Shopify", async () => {
  const backend = arm();
  await handleIntakeListingUpdate(
    fullPayload({
      snapshotTitle: "none",
      syncFields: ["name", "body"],
      name: TRAXIA_TITLE + " NEW",
      nameEditedAt: INTAKE_NEWER,
    })
  );
  assert.equal(backend.product.title, TRAXIA_TITLE + " NEW");
});

test("an Intake name edit older than Shopify is held (stale concurrent path)", async () => {
  const backend = arm();
  const result = await handleIntakeListingUpdate(
    fullPayload({
      syncFields: ["name", "body"],
      name: STALE_INTAKE_NAME,
      nameEditedAt: INTAKE_OLDER,
    })
  );
  assert.equal(result.titleHeld, true);
  for (const put of backend.puts()) assert.equal(put.body.product.title, undefined);
  assert.equal(backend.product.title, TRAXIA_TITLE);
});

test("without the marker a stale Intake name still leaves the live Shopify title alone", async () => {
  const backend = arm();
  const result = await handleIntakeListingUpdate(fullPayload());
  assert.equal(result.titleHeld, true);
  for (const put of backend.puts()) assert.equal(put.body.product.title, undefined);
  assert.equal(backend.product.title, TRAXIA_TITLE);
});

test("Grid wall art: webhook title+price win over stale Intake name on unscoped listing-update", async () => {
  const GRID = "Gold Metal Grid Wall Art- 36X30H";
  const CRISS = "Gold Metal Criss Cross Wall Art- 36X30H";
  const backend = arm({ liveTitle: GRID, price: "29.00" });
  const result = await handleIntakeListingUpdate({
    ...fullPayload({ name: CRISS }),
    intakeItem: {
      ...fullPayload().intakeItem,
      name: CRISS,
      retailPrice: 29,
    },
  });
  assert.equal(result.titleHeld, true);
  for (const put of backend.puts()) {
    assert.equal(put.body.product.title, undefined);
    assert.equal(put.body.product.variants, undefined);
  }
  assert.equal(backend.product.title, GRID);
  assert.equal(backend.product.variants[0].price, "29.00");
});

test("Grid wall art: syncFields name without newer clock still cannot stomp webhook", async () => {
  const GRID = "Gold Metal Grid Wall Art- 36X30H";
  const CRISS = "Gold Metal Criss Cross Wall Art- 36X30H";
  const backend = arm({ liveTitle: GRID, price: "29.00" });
  rememberWebhookFacts(PRODUCT_ID, {
    title: GRID,
    price: 29,
    updatedAt: SHOPIFY_AT,
  });
  const result = await handleIntakeListingUpdate(
    fullPayload({
      name: CRISS,
      syncFields: ["name", "body"],
      nameEditedAt: INTAKE_OLDER,
    })
  );
  assert.equal(result.titleHeld, true);
  for (const put of backend.puts()) assert.equal(put.body.product.title, undefined);
  assert.equal(backend.product.title, GRID);
});

test("ensure-by-name scoped body heal never sends title or price", async () => {
  const GRID = "Gold Metal Grid Wall Art- 36X30H";
  const CRISS = "Gold Metal Criss Cross Wall Art- 36X30H";
  const backend = arm({ liveTitle: GRID, price: "29.00" });
  backend.product.body_html = "";
  const result = await handleIntakeListingUpdate({
    intakeItemId: ITEM_ID,
    shopifyProductId: PRODUCT_ID,
    name: GRID,
    snapshotTitle: "none",
    syncFields: ["body", "tags", "dims"],
    description: BASE,
    replaceBody: true,
    rewriteBody: true,
    allowOpenAi: false,
    ecommerceTags: "",
    merchType: "furniture",
    websiteCategory: "A",
    category: "WALL ART",
    brand: "",
    intakeItem: {
      id: ITEM_ID,
      name: CRISS,
      description: BASE,
      retailPrice: 19,
      ecommerceTags: "",
      merchType: "furniture",
      websiteCategory: "A",
      category: "WALL ART",
      dimWidth: 36,
      dimDepth: 1,
      dimHeight: 30,
    },
  });
  assert.equal(result.ok, true);
  assert.notEqual(result.titleHeld, true);
  for (const put of backend.puts()) {
    assert.equal(put.body.product.title, undefined);
    assert.equal(put.body.product.variants, undefined);
  }
  assert.equal(backend.product.title, GRID);
  assert.equal(backend.product.variants[0].price, "29.00");
});

test("RH is expanded only as a whole word in the name", () => {
  assert.equal(titleHasRhBrand("RH Salvaged Wood Oversized Mirror - 90X56H"), true);
  for (const name of ["RH-7 Chair", "Marsh Table", "TDHRH Mirror", "Rhine Lamp", ""]) {
    assert.equal(titleHasRhBrand(name), false, name);
  }
  const rh = { name: TRAXIA_TITLE };
  const out = finalizeListingDescription(BASE, rh, "", "");
  assert.match(out, /^Restoration Hardware salvaged wood oversized wall mirror/);
  assert.equal(out.split("Restoration Hardware").length - 1, 1);
  // Idempotent and never invented for other names.
  assert.equal(ensureRestorationHardware(out, rh), out);
  assert.equal(ensureRestorationHardware("Salvaged mirror.", { name: "Marsh Mirror" }), "Salvaged mirror.");
  assert.equal(ensureRestorationHardware("Mirror with an RH finish.", rh), "Mirror with a Restoration Hardware finish.");
});

test("oversized mirror gets a scale presence hint for stronger copy", () => {
  const dims = { width: 90, depth: 2, height: 56 };
  const hint = scalePresenceHint({ name: TRAXIA_TITLE, category: "MIRROR", dims });
  assert.match(hint, /SCALE PRESENCE/i);
  assert.match(hint, /oversized/i);
  assert.equal(scalePresenceHint({ name: TRAXIA_TITLE, category: "MIRROR", dims: { width: 24, height: 36 } }), "");
  const { user } = buildListingProsePrompt({
    name: TRAXIA_TITLE,
    brand: "Restoration Hardware",
    category: "MIRROR",
    merchType: "furniture",
    dims,
    dimHint: 'Dimensions: Width: 90" × Depth: 2" × Height: 56". Weight: 300 lb.',
  });
  assert.match(user, /SCALE PRESENCE/);
  assert.match(user, /Restoration Hardware/);
});
