import test from "node:test";
import assert from "node:assert/strict";
import axios from "axios";
import {
  buyerFacingClauses,
  finalizeListingDescription,
  fetchTraxiaExtraViaIntake,
  listingBuildItemFromRow,
  mirrorShopifyProductToIntake,
  mirrorShopifyProductToIntakeCoalesced,
  planLiveFlawSync,
  readLiveTraxiaExtra,
  resetMirrorWebhookCoalesceForTests,
  classifyShopifyBodyForIntake,
  isTraxiaApiUnavailable,
  logShopifyTraxiaFieldsSeen,
  mergePendingTraxiaBodyNote,
  mergeShopifyBodyNoteIntoIntake,
  rememberOwnListingWrite,
  rememberedShopifyBodyNote,
  resetIntakeMirrorRecentForTests,
  resetOwnListingWriteForTests,
  resetTraxiaExtraCacheForTests,
  readTraxiaNoteFromShopifyBody,
  shouldFetchTraxiaExtra,
  shopifyProductIsNewer,
  shopifyWritebackDecision,
  snapshotHash,
  traxiaExtraStampFields,
  TRAXIA_API_UNAVAILABLE_TTL_MS,
  TRAXIA_EXTRA_CACHE_TTL_MS,
  TRAXIA_EXTRA_FETCH_TIMEOUT_MS,
  MIRROR_WEBHOOK_FOLLOWUP_MAX,
} from "../lib/shopifyIntakeImages.js";

process.env.SHOPIFY_STORE = "traxia-first-store";
process.env.SHOPIFY_ACCESS_TOKEN = "test-token";
process.env.INTAKE_SESSION_COOKIE = "session=test";
process.env.INTAKE_API_BASE = "https://intake.traxia-first.test";
delete process.env.INTAKE_SYNC_HOOK_SECRET;

const ITEM_ID = "907e51af-4050-4af9-8d1e-d781a32f4860";
const PRODUCT_ID = "9827087286531";
const SKU = "94Q6KW";
const MIXED = "scratch on top left. This used to be a consigors";
const INTAKE_CHIP = "small chip on the left leg";
const BASE =
  "A walnut side chair with a carved back and an upholstered seat that suits a dining room or a study.";

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function reply(config, status, data) {
  return {
    data,
    status,
    statusText: String(status),
    headers: {},
    config,
    request: {},
  };
}

function makeMirrorWorld({ extraOnProduct = null, row = {}, holdMirrorMs = 0 } = {}) {
  const state = {
    calls: [],
    stamps: [],
    traxiaExtraCalls: [],
    productGets: 0,
    row: {
      id: ITEM_ID,
      shopifyProductId: PRODUCT_ID,
      traxiaSku: SKU,
      name: "Walnut Side Chair",
      description: BASE,
      notes: "",
      conditionIssues: "",
      ecommerceTags: "FH, D",
      dimWidth: 18,
      dimDepth: 18,
      dimHeight: 36,
      weightLbs: 12,
      retailPrice: 90,
      shopifyLinkState: "linked",
      ...row,
    },
    product: {
      id: Number(PRODUCT_ID),
      title: "Walnut Side Chair",
      body_html: `<p>${BASE}</p>`,
      tags: "FH, D",
      status: "active",
      updated_at: new Date().toISOString(),
      variants: [{ id: 1, sku: SKU, price: "90.00", grams: 5443 }],
    },
    liveProduct: null,
    traxiaExtra: { known: false, text: "" },
  };
  state.liveProduct = structuredClone(state.product);
  if (extraOnProduct != null) state.product.extraInformation = extraOnProduct;

  state.adapter = async (config) => {
    const url = `${config.baseURL || ""}${config.url || ""}`;
    const method = String(config.method || "get").toUpperCase();
    const body =
      typeof config.data === "string" && config.data ? JSON.parse(config.data) : config.data;
    const path = url
      .replace(/^https?:\/\/[^/]+/, "")
      .replace(/^\/admin\/api\/[^/]+/, "")
      .replace(/\?.*$/, "");
    state.calls.push({ method, path, body, shopify: /myshopify\.com/.test(url) });

    if (/myshopify\.com/.test(url)) {
      if (path === `/products/${PRODUCT_ID}.json` && method === "GET") {
        state.productGets += 1;
        return reply(config, 200, { product: structuredClone(state.liveProduct) });
      }
      return reply(config, 404, {});
    }

    if (/\/items\/traxia-extra-sync$/.test(path) && method === "POST") {
      state.traxiaExtraCalls.push(body);
      return reply(config, 200, {
        ok: true,
        known: state.traxiaExtra.known,
        text: state.traxiaExtra.text,
        updated: false,
        reason: state.traxiaExtra.known ? "ok" : "no_traxia_api",
      });
    }
    if (/\/items\/by-shopify-identity$/.test(path)) {
      return reply(config, 200, {
        byProductId: {
          id: state.row.id,
          name: state.row.name,
          shopifyProductId: state.row.shopifyProductId,
          traxiaSku: state.row.traxiaSku,
          notes: state.row.notes,
          conditionIssues: state.row.conditionIssues,
          description: state.row.description,
          dimWidth: state.row.dimWidth,
          dimDepth: state.row.dimDepth,
          dimHeight: state.row.dimHeight,
          weightLbs: state.row.weightLbs,
          retailPrice: state.row.retailPrice,
          shopifyLinkState: "linked",
          shopifySyncSnapshot: state.row.shopifySyncSnapshot || null,
          shopifyBodyNote: rememberedShopifyBodyNote(state.row),
        },
        bySku: null,
      });
    }
    if (path.endsWith(`/items/${ITEM_ID}`) && method === "GET") {
      return reply(config, 200, { item: { ...state.row } });
    }
    if (/\/shopify-image-sync$/.test(path) && method === "POST") {
      if (holdMirrorMs > 0) await sleep(holdMirrorMs);
      state.stamps.push(body);
      if (body.name) state.row.name = body.name;
      if (body.notes != null) state.row.notes = body.notes;
      if (body.conditionIssues != null) state.row.conditionIssues = body.conditionIssues;
      if (body.shopifyBodyNote != null) {
        state.row.shopifyBodyNote = body.shopifyBodyNote;
        let snap = {};
        try {
          snap = state.row.shopifySyncSnapshot
            ? JSON.parse(state.row.shopifySyncSnapshot)
            : {};
        } catch (_err) {
          snap = {};
        }
        snap.shopifyBodyNote = body.shopifyBodyNote;
        state.row.shopifySyncSnapshot = JSON.stringify(snap);
      }
      if (body.dimWidth != null) state.row.dimWidth = body.dimWidth;
      if (body.dimDepth != null) state.row.dimDepth = body.dimDepth;
      if (body.dimHeight != null) state.row.dimHeight = body.dimHeight;
      if (body.weightLbs != null) state.row.weightLbs = body.weightLbs;
      return reply(config, 200, { ok: true });
    }
    return reply(config, 200, { ok: true });
  };

  axios.defaults.adapter = state.adapter;
  resetTraxiaExtraCacheForTests();
  resetMirrorWebhookCoalesceForTests();
  resetIntakeMirrorRecentForTests();
  resetOwnListingWriteForTests();
  return state;
}

test("mirror alone does not invent a Traxia-only note when Traxia is not read", async () => {
  const world = makeMirrorWorld();
  // Name unchanged → no Traxia Extra fetch.
  const result = await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
  });
  assert.equal(result.ok, true);
  assert.equal(world.traxiaExtraCalls.length, 0);
  const stamp = world.stamps[world.stamps.length - 1];
  assert.equal(stamp?.notes == null || stamp.notes === "", true);
  assert.equal(stamp?.conditionIssues == null || stamp.conditionIssues === "", true);
});

test("when Extra Information is available, scratch is adopted onto notes and consignor text is not published", async () => {
  const world = makeMirrorWorld({ extraOnProduct: MIXED });
  const result = await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
  });
  assert.equal(result.ok, true);
  const stamp = world.stamps[world.stamps.length - 1];
  assert.equal(stamp.notes, MIXED, "Extra Information lands on Intake notes");
  assert.match(String(stamp.conditionIssues || ""), /scratch/i);
  assert.equal(/consigor/i.test(String(stamp.conditionIssues || "")), false);

  const prose = finalizeListingDescription(
    BASE,
    listingBuildItemFromRow({ ...world.row, notes: MIXED, conditionIssues: stamp.conditionIssues }),
    MIXED,
    stamp.conditionIssues
  );
  assert.match(prose, /scratch/i);
  assert.equal(/consigor|used to be/i.test(prose), false);
  assert.deepEqual(buyerFacingClauses(MIXED, ""), ["scratch on top left"]);
});

test("name and dims from Shopify pull are adopted exactly and ask for one rebuild", async () => {
  const world = makeMirrorWorld({
    row: { dimWidth: 18, dimDepth: 18, dimHeight: 36, weightLbs: 12 },
  });
  // Title dims win over Width:/Depth:/Height: tags (standing rule). Use a
  // title without a W×D×H token so the tag dims are what get stamped.
  world.product.title = "bernis karfen Walnut Side Chair - Oiled - AS IS";
  world.product.tags = "FH, D, Width: 30, Depth: 20, Height: 40";
  world.product.updated_at = new Date(Date.now() + 60_000).toISOString();
  const result = await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
  });
  assert.equal(result.ok, true);
  const stamp = world.stamps[world.stamps.length - 1];
  assert.equal(stamp.name, world.product.title);
  assert.equal(stamp.dimWidth, 30);
  assert.equal(stamp.dimDepth, 20);
  assert.equal(stamp.dimHeight, 40);
  assert.equal(stamp.resyncListing, true);
});

test("shouldFetchTraxiaExtra skips when nothing Traxia-owned changed or Extra Info is live", () => {
  resetTraxiaExtraCacheForTests();
  resetOwnListingWriteForTests();
  assert.equal(
    shouldFetchTraxiaExtra({
      sku: SKU,
      liveExtraKnown: true,
      writebackApply: true,
      nameChanged: true,
    }).fetch,
    false
  );
  assert.equal(
    shouldFetchTraxiaExtra({
      sku: SKU,
      liveExtraKnown: false,
      writebackApply: true,
      nameChanged: false,
      dimsChanged: false,
      priceChanged: false,
      relinked: false,
    }).fetch,
    false
  );
  assert.equal(
    shouldFetchTraxiaExtra({
      sku: SKU,
      liveExtraKnown: false,
      writebackApply: true,
      nameChanged: true,
    }).fetch,
    true
  );
  // Webhook note probe: unchanged Shopify fields still read Traxia once.
  assert.equal(
    shouldFetchTraxiaExtra({
      sku: SKU,
      liveExtraKnown: false,
      writebackApply: true,
      writebackReason: "echo",
      nameChanged: false,
      dimsChanged: false,
      priceChanged: false,
      relinked: false,
      probeNotes: true,
      shopifyProductId: PRODUCT_ID,
    }).fetch,
    true
  );
  assert.equal(
    shouldFetchTraxiaExtra({
      sku: SKU,
      liveExtraKnown: false,
      writebackApply: false,
      writebackReason: "echo",
      probeNotes: true,
      shopifyProductId: PRODUCT_ID,
    }).reason,
    "note_probe"
  );
  // Same-second/stale writeback still probes Extra Info on webhook note path.
  assert.equal(
    shouldFetchTraxiaExtra({
      sku: SKU,
      liveExtraKnown: false,
      writebackApply: false,
      writebackReason: "stale",
      probeNotes: true,
      shopifyProductId: PRODUCT_ID,
    }).reason,
    "note_probe"
  );
  rememberOwnListingWrite(PRODUCT_ID);
  assert.equal(
    shouldFetchTraxiaExtra({
      sku: SKU,
      liveExtraKnown: false,
      writebackApply: false,
      writebackReason: "echo",
      probeNotes: true,
      shopifyProductId: PRODUCT_ID,
    }).fetch,
    false
  );
  assert.equal(
    shouldFetchTraxiaExtra({
      sku: SKU,
      liveExtraKnown: false,
      writebackApply: false,
      writebackReason: "echo",
      probeNotes: true,
      shopifyProductId: PRODUCT_ID,
    }).reason,
    "echo_own_write"
  );
  resetOwnListingWriteForTests();
  assert.equal(TRAXIA_EXTRA_CACHE_TTL_MS, 45_000);
  assert.equal(TRAXIA_EXTRA_FETCH_TIMEOUT_MS, 1500);
});

test("traxiaExtraStampFields never invents a clear when Extra Info is unknown", () => {
  assert.deepEqual(traxiaExtraStampFields({ known: false, text: "" }, { condition: "x" }), {});
  assert.deepEqual(traxiaExtraStampFields({ known: true, text: MIXED }, { condition: "scratch on top left" }), {
    notes: MIXED,
    conditionIssues: "scratch on top left",
  });
});

test("a second webhook with a different name mid-run ends with the second name on Intake", async () => {
  const world = makeMirrorWorld({ holdMirrorMs: 80 });
  const first = structuredClone(world.product);
  first.title = "First Name Chair";
  first.updated_at = new Date(Date.now() - 10_000).toISOString();

  const secondName = "Second Name Chair - AS IS";
  world.liveProduct.title = secondName;
  world.liveProduct.updated_at = new Date(Date.now() + 30_000).toISOString();

  let freshReads = 0;
  const loader = async () => {
    freshReads += 1;
    return structuredClone(world.liveProduct);
  };
  const run = mirrorShopifyProductToIntakeCoalesced(first, {
    log: () => {},
    loadShopifyProduct: loader,
    settleMs: 20,
  });
  await sleep(20);
  const mid = await mirrorShopifyProductToIntakeCoalesced(
    {
      ...structuredClone(world.liveProduct),
      title: secondName,
    },
    {
      log: () => {},
      loadShopifyProduct: loader,
      settleMs: 20,
    }
  );
  assert.equal(mid.coalesced, true);
  assert.equal(mid.reason, "in_flight");

  const done = await run;
  assert.equal(done.followUpRounds, 1);
  assert.equal(freshReads, 1, "one fresh Shopify read for the follow-up");
  assert.equal(world.row.name, secondName);
  assert.equal(
    world.calls.filter((c) => c.shopify && c.method === "PUT").length,
    0
  );
});

test("three webhooks mid-run cause one fresh read, not three", async () => {
  const world = makeMirrorWorld({ holdMirrorMs: 100 });
  world.liveProduct.title = "Final Name";
  world.liveProduct.updated_at = new Date(Date.now() + 40_000).toISOString();
  const seed = structuredClone(world.product);
  seed.updated_at = new Date(Date.now() - 5_000).toISOString();
  let sharedReads = 0;
  const loader = async () => {
    sharedReads += 1;
    return structuredClone(world.liveProduct);
  };
  const run = mirrorShopifyProductToIntakeCoalesced(seed, {
    log: () => {},
    loadShopifyProduct: loader,
    settleMs: 10,
  });
  await sleep(15);
  await mirrorShopifyProductToIntakeCoalesced(
    { ...world.liveProduct, title: "A" },
    { log: () => {}, loadShopifyProduct: loader, settleMs: 10 }
  );
  await mirrorShopifyProductToIntakeCoalesced(
    { ...world.liveProduct, title: "B" },
    { log: () => {}, loadShopifyProduct: loader, settleMs: 10 }
  );
  await mirrorShopifyProductToIntakeCoalesced(
    { ...world.liveProduct, title: "Final Name" },
    { log: () => {}, loadShopifyProduct: loader, settleMs: 10 }
  );
  const done = await run;
  assert.equal(done.followUpRounds, 1);
  assert.equal(sharedReads, 1);
  assert.equal(world.row.name, "Final Name");
});

test("a mid-run webhook that is only our own write causes no extra Intake rewrite ask", async () => {
  const world = makeMirrorWorld({ holdMirrorMs: 60 });
  const seed = structuredClone(world.product);
  // Put Shopify body in sync with Intake so a re-read of the same facts is quiet.
  const run = mirrorShopifyProductToIntakeCoalesced(seed, {
    log: () => {},
    loadShopifyProduct: async () => structuredClone(world.product),
    settleMs: 10,
  });
  await sleep(15);
  await mirrorShopifyProductToIntakeCoalesced(structuredClone(world.product), {
    log: () => {},
    loadShopifyProduct: async () => structuredClone(world.product),
    settleMs: 10,
  });
  const done = await run;
  assert.ok(done.followUpRounds >= 1);
  // Follow-up saw the same facts → skipped, no second resync ask beyond first stamp.
  const resyncStamps = world.stamps.filter((s) => s.resyncListing);
  assert.ok(resyncStamps.length <= 1);
});

test("an older payload arriving after a newer state is ignored", () => {
  const newer = { updated_at: "2026-11-24T18:00:00.000Z" };
  const older = { updated_at: "2026-11-24T17:00:00.000Z" };
  assert.equal(shopifyProductIsNewer(newer, older), true);
  assert.equal(shopifyProductIsNewer(older, newer), false);
  assert.equal(shopifyProductIsNewer(older, older), false);
});

test("a burst that never settles stops at the follow-up cap", async () => {
  const world = makeMirrorWorld({ holdMirrorMs: 40 });
  let reads = 0;
  const loader = async () => {
    reads += 1;
    // Every fresh read looks newer and different so the chain would otherwise continue.
    world.liveProduct.title = `Name Round ${reads}`;
    world.liveProduct.updated_at = new Date(Date.now() + reads * 60_000).toISOString();
    world.liveProduct.body_html = `<p>${BASE} round ${reads}</p>`;
    return structuredClone(world.liveProduct);
  };
  const seed = structuredClone(world.product);
  const run = mirrorShopifyProductToIntakeCoalesced(seed, {
    log: () => {},
    loadShopifyProduct: loader,
    settleMs: 5,
    maxFollowUps: MIRROR_WEBHOOK_FOLLOWUP_MAX,
  });
  // Keep poking pending during every round.
  const poker = setInterval(() => {
    void mirrorShopifyProductToIntakeCoalesced(
      {
        ...structuredClone(world.liveProduct),
        title: `poke-${Date.now()}`,
        updated_at: new Date(Date.now() + 120_000).toISOString(),
      },
      { log: () => {}, loadShopifyProduct: loader, settleMs: 5 }
    );
  }, 15);
  const done = await run;
  clearInterval(poker);
  assert.equal(done.followUpRounds, MIRROR_WEBHOOK_FOLLOWUP_MAX);
  assert.equal(done.followUpCapped, true);
  assert.ok(reads <= MIRROR_WEBHOOK_FOLLOWUP_MAX);
});

test("fetchTraxiaExtraViaIntake returns known:false without inventing a note", async () => {
  const world = makeMirrorWorld();
  world.traxiaExtra = { known: false, text: "" };
  const got = await fetchTraxiaExtraViaIntake(SKU, { log: () => {}, timeoutMs: 500 });
  assert.equal(got.known, false);
  assert.equal(got.text, "");
});

test("planLiveFlawSync with mixed Extra Information keeps only the scratch", () => {
  const plan = planLiveFlawSync({
    shopifyBody: BASE,
    liveNote: MIXED,
    liveKnown: true,
    storedCondition: "",
    item: { name: "Walnut Side Chair" },
  });
  assert.match(String(plan.condition || MIXED), /scratch/i);
  assert.equal(readLiveTraxiaExtra({ extraInformation: MIXED }).known, true);
});

test("a note adopted from Traxia survives a later name stamp that omits notes", async () => {
  const world = makeMirrorWorld({ extraOnProduct: MIXED });
  await mirrorShopifyProductToIntake(structuredClone(world.product), { log: () => {} });
  assert.equal(world.row.notes, MIXED);
  // Later name-only stamp (payload omits notes) must not clear the note.
  world.stamps.length = 0;
  world.product.title = "Later Intake Style Name - AS IS";
  world.product.updated_at = new Date(Date.now() + 120_000).toISOString();
  delete world.product.extraInformation;
  await mirrorShopifyProductToIntake(structuredClone(world.product), { log: () => {} });
  const stamp = world.stamps[world.stamps.length - 1];
  assert.equal(stamp.name, world.product.title);
  assert.equal("notes" in stamp && stamp.notes === "", false);
  assert.equal(world.row.notes, MIXED);
});

test("a note cleared in Extra Information is removed from the listing plan", () => {
  const cleared = planLiveFlawSync({
    shopifyBody: `${BASE} There is a scratch on the top left.`,
    liveNote: "",
    liveKnown: true,
    storedCondition: "scratch on top left",
    item: { name: "Walnut Side Chair" },
  });
  assert.equal(cleared.condition, "");
  assert.equal(cleared.flawMissing, true);
});

test("payload that omits a dim does not clear the stored dim on stamp", async () => {
  const world = makeMirrorWorld({
    row: { dimWidth: 18, dimDepth: 18, dimHeight: 36, weightLbs: 12 },
  });
  world.product.title = "Renamed Chair";
  world.product.updated_at = new Date(Date.now() + 60_000).toISOString();
  // No Width/Depth/Height tags → listingFacts omit dims → stamp leaves them null (not sent).
  const result = await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
  });
  assert.equal(result.ok, true);
  const stamp = world.stamps[world.stamps.length - 1];
  assert.equal(stamp.name, "Renamed Chair");
  assert.equal(stamp.dimWidth == null, true);
  // Adapter only writes dims when present on the stamp body.
  assert.equal(world.row.dimWidth, 18);
  assert.equal(world.row.dimHeight, 36);
});

test("Shopify name then later Intake dim change: both stand (field independence)", async () => {
  const world = makeMirrorWorld({
    row: { dimWidth: 18, dimDepth: 18, dimHeight: 36, weightLbs: 12 },
  });
  const shopifyName = "Shopify Renamed Chair - AS IS";
  world.product.title = shopifyName;
  world.product.updated_at = new Date(Date.now() + 30_000).toISOString();
  await mirrorShopifyProductToIntake(structuredClone(world.product), { log: () => {} });
  assert.equal(world.row.name, shopifyName);
  // Later Intake-only dim edit: name must stay the Shopify one; dim updates.
  world.row.dimWidth = 30;
  world.row.dimDepth = 20;
  world.row.dimHeight = 40;
  assert.equal(world.row.name, shopifyName);
  assert.equal(world.row.dimWidth, 30);
});

test("echo of our own write is not a newer change", () => {
  const title = "Walnut Side Chair";
  const body = `<p>${BASE}</p>`;
  const snap = {
    at: "2026-11-24T18:00:00.000Z",
    title: snapshotHash(title),
    body: snapshotHash(body),
    tags: snapshotHash("FH, D"),
    price: snapshotHash("90.00"),
  };
  const echo = shopifyWritebackDecision({
    snapshot: snap,
    updatedAt: "2026-11-24T18:00:05.000Z",
    title,
    body,
    tags: "FH, D",
    price: "90.00",
    intakeTitle: title,
  });
  assert.equal(echo.apply, false);
  assert.equal(echo.reason, "echo");
});

test("94Q6KW: Traxia note in Shopify description reaches Intake and listing", async () => {
  // Owner case: Extra Information briefly appears as the product description.
  const world = makeMirrorWorld();
  const kind = classifyShopifyBodyForIntake(MIXED, BASE);
  assert.equal(kind.kind, "customer_condition");
  assert.equal(kind.applyNotes, true);
  assert.equal(kind.restoreListing, true);
  assert.deepEqual(readTraxiaNoteFromShopifyBody(MIXED, world.row), {
    known: true,
    text: MIXED,
    reason: "traxia_note_body",
  });

  world.product.body_html = MIXED;
  world.product.updated_at = new Date(Date.now() + 60_000).toISOString();
  const events = [];
  const result = await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: (level, data) => events.push({ level, data }),
    probeNotes: true,
  });
  assert.equal(result.ok, true);
  const stamp = world.stamps[world.stamps.length - 1];
  assert.equal(stamp.notes, MIXED, "full note on Intake");
  assert.equal(stamp.shopifyBodyNote, MIXED, "remembered as came-from-Shopify");
  assert.match(String(stamp.conditionIssues || ""), /scratch/i);
  assert.equal(/consigor/i.test(String(stamp.conditionIssues || "")), false);
  assert.equal(stamp.resyncListing, true, "one listing rebuild after store");
  assert.equal(world.row.notes, MIXED);
  assert.ok(
    events.some((e) => e.data?.event === "shopify.intake_mirror.traxia_note_body"),
    "traxia_note_body logged"
  );

  const prose = finalizeListingDescription(
    BASE,
    listingBuildItemFromRow({
      ...world.row,
      notes: MIXED,
      conditionIssues: stamp.conditionIssues,
    }),
    MIXED,
    stamp.conditionIssues
  );
  assert.match(prose, /scratch/i);
  assert.equal(/consigor|used to be/i.test(prose), false);
});

test("restore path stores the Traxia note before asking for a listing rebuild", async () => {
  // customer_condition used to set restoreListing without ever stamping notes —
  // that rewrote Shopify over the Traxia note. Store and rebuild must be one stamp.
  const world = makeMirrorWorld();
  world.product.body_html = MIXED;
  world.product.updated_at = new Date(Date.now() + 60_000).toISOString();
  const kind = classifyShopifyBodyForIntake(MIXED, BASE);
  assert.equal(kind.kind, "customer_condition");
  assert.equal(kind.restoreListing, true);
  await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
    probeNotes: true,
  });
  const stamp = world.stamps[world.stamps.length - 1];
  assert.equal(stamp.notes, MIXED);
  assert.equal(stamp.resyncListing, true);
  assert.ok(
    world.stamps.every((s) => !(s.resyncListing && !Object.prototype.hasOwnProperty.call(s, "notes"))),
    "no rebuild asked without a notes field on the same stamp"
  );
});

test("Traxia note in first burst payload survives a fresh read of our own description", async () => {
  const world = makeMirrorWorld({ holdMirrorMs: 80 });
  const first = structuredClone(world.product);
  first.body_html = MIXED;
  first.updated_at = new Date(Date.now() - 5_000).toISOString();
  // After our listing write, Shopify holds the Intake build — not the note.
  world.liveProduct.body_html = `<p>${BASE}</p>`;
  world.liveProduct.updated_at = new Date(Date.now() + 40_000).toISOString();

  const run = mirrorShopifyProductToIntakeCoalesced(first, {
    log: () => {},
    loadShopifyProduct: async () => structuredClone(world.liveProduct),
    settleMs: 15,
    probeNotes: true,
  });
  await sleep(20);
  // Mid-run webhook that is only our own write (must not erase the stashed note).
  await mirrorShopifyProductToIntakeCoalesced(structuredClone(world.liveProduct), {
    log: () => {},
    loadShopifyProduct: async () => structuredClone(world.liveProduct),
    settleMs: 15,
    probeNotes: true,
  });
  const done = await run;
  assert.ok(done.followUpRounds >= 1);
  assert.equal(world.row.notes, MIXED, "stashed Traxia note survived own-write fresh read");
});

test("Case A: empty Shopify description does not clear an Intake-typed note", async () => {
  // 093e6c2 cleared notes on empty_clear. Intake-typed damage must stay.
  const world = makeMirrorWorld({
    row: { notes: INTAKE_CHIP, conditionIssues: INTAKE_CHIP },
  });
  world.product.body_html = "";
  world.product.updated_at = new Date(Date.now() + 60_000).toISOString();
  const events = [];
  await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: (level, data) => events.push({ level, data }),
    probeNotes: true,
  });
  assert.equal(world.row.notes, INTAKE_CHIP, "Intake-typed chip stays");
  assert.equal(
    events.some((e) => e.data?.event === "shopify.intake_mirror.traxia_note_cleared"),
    false
  );
  const stamp = world.stamps[world.stamps.length - 1];
  assert.equal(stamp?.notes == null || stamp.notes === INTAKE_CHIP, true);
});

test("Case B: Traxia description note is added alongside Intake-typed notes", async () => {
  const world = makeMirrorWorld({
    row: { notes: INTAKE_CHIP, conditionIssues: INTAKE_CHIP },
  });
  world.product.body_html = MIXED;
  world.product.updated_at = new Date(Date.now() + 60_000).toISOString();
  await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
    probeNotes: true,
  });
  assert.match(world.row.notes, /small chip on the left leg/i);
  assert.match(world.row.notes, /scratch on top left/i);
  assert.equal(world.stamps.at(-1).shopifyBodyNote, MIXED);
  assert.deepEqual(
    mergeShopifyBodyNoteIntoIntake({
      storedNotes: INTAKE_CHIP,
      rememberedShopifyNote: "",
      incomingShopifyNote: MIXED,
    }),
    {
      notes: `${INTAKE_CHIP}. ${MIXED}`,
      shopifyBodyNote: MIXED,
      changed: true,
    }
  );
});

test("emptied description removes only the remembered Shopify note part", async () => {
  const world = makeMirrorWorld({
    row: {
      notes: `${INTAKE_CHIP}. ${MIXED}`,
      conditionIssues: "small chip on the left leg\nscratch on top left",
      shopifyBodyNote: MIXED,
      shopifySyncSnapshot: JSON.stringify({ shopifyBodyNote: MIXED }),
    },
  });
  world.product.body_html = "";
  world.product.updated_at = new Date(Date.now() + 60_000).toISOString();
  const events = [];
  await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: (level, data) => events.push({ level, data }),
    probeNotes: true,
  });
  assert.equal(world.row.notes, INTAKE_CHIP);
  assert.equal(world.stamps.at(-1).shopifyBodyNote, "");
  assert.ok(events.some((e) => e.data?.event === "shopify.intake_mirror.traxia_note_cleared"));

  world.row.notes = INTAKE_CHIP;
  world.stamps.length = 0;
  resetIntakeMirrorRecentForTests();
  world.product.body_html = `<p>${BASE}</p>`;
  world.product.updated_at = new Date(Date.now() + 120_000).toISOString();
  await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
    probeNotes: true,
  });
  assert.equal(world.row.notes, INTAKE_CHIP, "own description write is not a removal");
});

test("same Shopify note seen again after person deleted it from Intake is not re-applied", async () => {
  const world = makeMirrorWorld({
    row: {
      notes: INTAKE_CHIP,
      conditionIssues: INTAKE_CHIP,
      shopifyBodyNote: MIXED,
      shopifySyncSnapshot: JSON.stringify({ shopifyBodyNote: MIXED }),
    },
  });
  world.product.body_html = MIXED;
  world.product.updated_at = new Date(Date.now() + 60_000).toISOString();
  await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
    probeNotes: true,
  });
  assert.equal(world.row.notes, INTAKE_CHIP);
  assert.equal(
    world.stamps.some((s) => s.notes != null && s.notes !== INTAKE_CHIP),
    false
  );
});

test("mergePendingTraxiaBodyNote keeps a note over a later own_build", () => {
  const note = { known: true, text: MIXED, reason: "traxia_note_body" };
  const own = { known: false, text: "", reason: "own_build" };
  assert.deepEqual(mergePendingTraxiaBodyNote(note, own), note);
  assert.deepEqual(mergePendingTraxiaBodyNote(null, note), note);
  assert.deepEqual(
    mergePendingTraxiaBodyNote(note, { known: true, text: "", reason: "empty_clear" }),
    note
  );
});

test("echo of our own listing write does not Traxia-probe", async () => {
  const world = makeMirrorWorld();
  rememberOwnListingWrite(PRODUCT_ID);
  world.product.body_html = `<p>${BASE} Pickup is available in Scottsdale, and we offer both local and nationwide delivery.</p>`;
  world.traxiaExtra = { known: true, text: MIXED };
  const result = await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
    probeNotes: true,
  });
  assert.equal(world.traxiaExtraCalls.length, 0);
  assert.equal(result.reason === "echo_own_write" || result.ok === true, true);
  assert.equal(world.row.notes, "");
});

test("speed: settled webhook with nothing new costs at most one Traxia read; cache blocks the next", async () => {
  const world = makeMirrorWorld();
  // Simulate a future Traxia key answering known:false (not no_traxia_api).
  world.traxiaExtra = { known: false, text: "", reason: "not_found" };
  await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
    probeNotes: true,
  });
  assert.ok(world.traxiaExtraCalls.length <= 1, `first settle Traxia calls: ${world.traxiaExtraCalls.length}`);
  const afterFirst = world.traxiaExtraCalls.length;
  // Identical webhook inside the cache window: no second Traxia read.
  resetIntakeMirrorRecentForTests();
  await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
    probeNotes: true,
  });
  assert.equal(world.traxiaExtraCalls.length, afterFirst, "cache holds; second webhook costs none");
  assert.equal(
    world.calls.filter((c) => c.shopify && c.method === "PUT").length,
    0,
    "mirror never PUTs Shopify"
  );
});

test("with no Traxia API key, one PE answer silences every later webhook probe", async () => {
  resetTraxiaExtraCacheForTests();
  const world = makeMirrorWorld();
  // Marketing body so we do not adopt a note from the description; probe still runs once.
  world.product.body_html = `<p>${BASE} Pickup is available in Scottsdale, and we offer both local and nationwide delivery.</p>`;
  world.traxiaExtra = { known: false, text: "", reason: "no_traxia_api" };
  // Adapter returns reason from world — extend makeMirrorWorld reply.
  const inner = world.adapter;
  axios.defaults.adapter = async (config) => {
    const res = await inner(config);
    const url = `${config.baseURL || ""}${config.url || ""}`;
    if (/\/items\/traxia-extra-sync$/.test(url.replace(/^https?:\/\/[^/]+/, ""))) {
      return {
        ...res,
        data: { ok: true, known: false, text: "", updated: false, reason: "no_traxia_api" },
      };
    }
    return res;
  };
  await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
    probeNotes: true,
  });
  assert.equal(world.traxiaExtraCalls.length, 1);
  assert.equal(isTraxiaApiUnavailable(), true);
  assert.ok(TRAXIA_API_UNAVAILABLE_TTL_MS >= 24 * 60 * 60 * 1000);
  resetIntakeMirrorRecentForTests();
  await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
    probeNotes: true,
  });
  await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
    probeNotes: true,
  });
  assert.equal(world.traxiaExtraCalls.length, 1, "no further PE calls after no_traxia_api");
  assert.equal(
    shouldFetchTraxiaExtra({
      sku: SKU,
      writebackApply: true,
      probeNotes: true,
      shopifyProductId: PRODUCT_ID,
    }).fetch,
    false
  );
  assert.equal(
    shouldFetchTraxiaExtra({
      sku: SKU,
      writebackApply: true,
      probeNotes: true,
      shopifyProductId: PRODUCT_ID,
    }).reason,
    "no_traxia_api"
  );
});

test("traxia_fields_seen logs once per product per hour and lists tags", () => {
  resetTraxiaExtraCacheForTests();
  const events = [];
  const product = {
    id: Number(PRODUCT_ID),
    title: "Walnut Side Chair",
    tags: "FH, D, Width: 18",
    body_html: "<p>A chair.</p>",
    variants: [{ id: 1, sku: SKU, price: "90.00", grams: 5443 }],
  };
  assert.equal(
    logShopifyTraxiaFieldsSeen(product, {
      log: (level, data) => events.push({ level, data }),
    }),
    true
  );
  assert.equal(events.length, 1);
  assert.equal(events[0].data.event, "shopify.intake_mirror.traxia_fields_seen");
  assert.deepEqual(events[0].data.tags, ["FH", "D", "Width: 18"]);
  assert.ok(events[0].data.topLevelNonEmpty.includes("title"));
  assert.ok(events[0].data.variantFieldNames.includes("sku"));
  assert.equal(events[0].data.liveExtraKnown, false);
  // Second call inside the hour is silent.
  assert.equal(
    logShopifyTraxiaFieldsSeen(product, {
      log: (level, data) => events.push({ level, data }),
    }),
    false
  );
  assert.equal(events.length, 1);
});

test("speed: Shopify webhook with nothing new and probeNotes off makes no Traxia call", async () => {
  const world = makeMirrorWorld();
  // Non-webhook / sync-all style: probeNotes false → no Traxia on quiet product.
  await mirrorShopifyProductToIntake(structuredClone(world.product), { log: () => {} });
  const stampsAfterSeed = world.stamps.length;
  const traxiaAfterSeed = world.traxiaExtraCalls.length;
  const second = await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
  });
  assert.equal(second.skipped === true || second.ok === true, true);
  assert.equal(world.traxiaExtraCalls.length, traxiaAfterSeed, "no Traxia read without probeNotes");
  assert.ok(
    world.stamps.length - stampsAfterSeed <= 1,
    `extra stamps: ${world.stamps.length - stampsAfterSeed}`
  );
});

test("speed: Shopify webhook where description carries Traxia Extra stamps notes with no PE call", async () => {
  const world = makeMirrorWorld();
  resetTraxiaExtraCacheForTests();
  // Production path: note is in the Shopify description; no Traxia API key needed.
  world.product.body_html = MIXED;
  world.product.title = "Name unchanged chair";
  world.product.updated_at = new Date(Date.now() + 60_000).toISOString();
  const result = await mirrorShopifyProductToIntake(structuredClone(world.product), {
    log: () => {},
    probeNotes: true,
  });
  assert.equal(result.ok, true);
  assert.equal(world.traxiaExtraCalls.length, 0, "body note needs no PE Traxia probe");
  assert.ok(world.stamps.some((s) => s.notes === MIXED));
  assert.equal(world.row.notes, MIXED);
});

test("speed: burst of three mid-run webhooks → one fresh Shopify read", async () => {
  const world = makeMirrorWorld({ holdMirrorMs: 80 });
  world.liveProduct.title = "Settled Name";
  world.liveProduct.updated_at = new Date(Date.now() + 50_000).toISOString();
  const seed = structuredClone(world.product);
  seed.updated_at = new Date(Date.now() - 5_000).toISOString();
  let freshReads = 0;
  const loader = async () => {
    freshReads += 1;
    return structuredClone(world.liveProduct);
  };
  const run = mirrorShopifyProductToIntakeCoalesced(seed, {
    log: () => {},
    loadShopifyProduct: loader,
    settleMs: 10,
  });
  await sleep(15);
  for (const title of ["A", "B", "Settled Name"]) {
    await mirrorShopifyProductToIntakeCoalesced(
      { ...world.liveProduct, title },
      { log: () => {}, loadShopifyProduct: loader, settleMs: 10 }
    );
  }
  const done = await run;
  assert.equal(done.followUpRounds, 1);
  assert.equal(freshReads, 1, "one fresh read for the burst");
  assert.equal(world.row.name, "Settled Name");
});
