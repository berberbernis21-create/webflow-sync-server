import test from "node:test";
import assert from "node:assert/strict";
import axios from "axios";
import {
  handleIntakeListingUpdate,
  publishShopifyProductIfDraft,
  resetListingUpdateCoalesceForTests,
  shopifyListingPublishStatus,
} from "../lib/shopifyIntakeImages.js";
import { resetShopifyThrottleForTests } from "../lib/shopifyThrottle.js";

/**
 * A listing write publishes. Payload shopifyStatus "draft" must not leave the
 * product unpublished, and the product PUT must not carry variant price.
 */

const ITEM_ID = "cccccccc-cccc-4ccc-8ccc-cccccccccccc";
const PRODUCT_ID = "9857731264771";
const PRICE = "125.00";
const BODY =
  "A cast aluminum and bronze patina bell with a weathered surface. The tall form stands on its own as a sculptural piece.";

process.env.SHOPIFY_STORE = "publish-status-store";
process.env.SHOPIFY_ACCESS_TOKEN = "test-token";
process.env.INTAKE_SESSION_COOKIE = "session=test";
process.env.INTAKE_API_BASE = "https://intake.publish.test";
delete process.env.INTAKE_SYNC_HOOK_SECRET;

function arm({ status = "draft" } = {}) {
  const state = {
    calls: [],
    product: {
      id: Number(PRODUCT_ID),
      title: "Vintage Paolo Soleri Cast Aluminum & Bronze Patina Bell- 20X8X62H",
      body_html: "",
      tags: "FH, A",
      status,
      variants: [{ id: 701, sku: "BELL1", price: PRICE, inventory_quantity: 1 }],
    },
  };
  const reply = (config, statusCode, data) => ({
    data,
    status: statusCode,
    statusText: String(statusCode),
    headers: {},
    config,
    request: {},
  });
  axios.defaults.adapter = async (config) => {
    const url = `${config.baseURL || ""}${config.url || ""}`;
    const method = String(config.method || "get").toUpperCase();
    const body = typeof config.data === "string" && config.data ? JSON.parse(config.data) : config.data;
    const path = url.replace(/^https?:\/\/[^/]+/, "").replace(/^\/admin\/api\/[^/]+/, "");
    const shopify = /myshopify\.com\/admin\//.test(url);
    state.calls.push({ method, path, shopify, body });
    if (shopify) {
      if (path === `/products/${PRODUCT_ID}.json` && method === "GET") {
        return reply(config, 200, { product: state.product });
      }
      if (path === `/products/${PRODUCT_ID}.json` && method === "PUT") {
        Object.assign(state.product, body.product);
        return reply(config, 200, { product: state.product });
      }
      if (/metafields/.test(path) && method === "GET") return reply(config, 200, { metafields: [] });
      if (/metafields/.test(path)) return reply(config, 201, { metafield: { id: 1 } });
      return reply(config, 404, {});
    }
    return reply(config, 200, { ok: true, item: { id: ITEM_ID } });
  };
  state.puts = () =>
    state.calls.filter((call) => call.shopify && call.method === "PUT" && call.path === `/products/${PRODUCT_ID}.json`);
  resetShopifyThrottleForTests();
  resetListingUpdateCoalesceForTests();
  return state;
}

function payload(extra = {}) {
  return {
    intakeItemId: ITEM_ID,
    shopifyProductId: PRODUCT_ID,
    allowOpenAi: false,
    name: "Vintage Paolo Soleri Cast Aluminum & Bronze Patina Bell- 20X8X62H",
    description: BODY,
    replaceBody: true,
    rewriteBody: true,
    shopifyStatus: "draft",
    status: "draft",
    price: "999.00",
    retailPrice: "999.00",
    notes: "",
    conditionIssues: "",
    ecommerceTags: "FH, A",
    merchType: "furniture",
    websiteCategory: "A",
    category: "ART",
    brand: "",
    intakeItem: {
      id: ITEM_ID,
      name: "Vintage Paolo Soleri Cast Aluminum & Bronze Patina Bell- 20X8X62H",
      description: BODY,
      ecommerceTags: "FH, A",
      merchType: "furniture",
      websiteCategory: "A",
      category: "ART",
      retailPrice: 999,
    },
    ...extra,
  };
}

test("shopifyListingPublishStatus publishes draft and leaves active and archived alone", () => {
  assert.equal(shopifyListingPublishStatus("draft"), "active");
  assert.equal(shopifyListingPublishStatus("DRAFT"), "active");
  assert.equal(shopifyListingPublishStatus("active"), null);
  assert.equal(shopifyListingPublishStatus("archived"), null);
  assert.equal(shopifyListingPublishStatus(""), null);
});

test("a listing write publishes a draft even when the payload says draft, and does not send price", async () => {
  const backend = arm({ status: "draft" });
  const result = await handleIntakeListingUpdate(payload(), { log: () => {} });
  assert.equal(result.ok, true);
  const puts = backend.puts();
  assert.ok(puts.length >= 1);
  assert.equal(puts.some((put) => put.body?.product?.status === "active"), true);
  for (const put of puts) {
    assert.notEqual(put.body?.product?.status, "draft");
    assert.equal(put.body?.product?.variants, undefined);
    assert.equal(put.body?.product?.title, undefined);
  }
  assert.equal(backend.product.status, "active");
  assert.equal(backend.product.variants[0].price, PRICE);
  assert.equal(backend.product.variants[0].inventory_quantity, 1);
});

test("an active product is not forced back to draft by a draft payload", async () => {
  const backend = arm({ status: "active" });
  await handleIntakeListingUpdate(payload(), { log: () => {} });
  for (const put of backend.puts()) {
    assert.notEqual(put.body?.product?.status, "draft");
    assert.equal(put.body?.product?.variants, undefined);
  }
  assert.equal(backend.product.status, "active");
  assert.equal(backend.product.variants[0].price, PRICE);
});

test("an archived product is not republished by a listing write", async () => {
  const backend = arm({ status: "archived" });
  await handleIntakeListingUpdate(payload(), { log: () => {} });
  for (const put of backend.puts()) {
    assert.equal(put.body?.product?.status, undefined);
    assert.equal(put.body?.product?.variants, undefined);
  }
  assert.equal(backend.product.status, "archived");
  assert.equal(backend.product.variants[0].price, PRICE);
});

test("publishShopifyProductIfDraft sends status only", async () => {
  const backend = arm({ status: "draft" });
  const product = backend.product;
  const result = await publishShopifyProductIfDraft(product, { log: () => {} });
  assert.equal(result.published, true);
  const puts = backend.puts();
  assert.equal(puts.length, 1);
  assert.deepEqual(puts[0].body.product, { id: Number(PRODUCT_ID), status: "active" });
  assert.equal(backend.product.variants[0].price, PRICE);
  const again = await publishShopifyProductIfDraft(product, { log: () => {} });
  assert.equal(again.published, false);
  assert.equal(backend.puts().length, 1);
});
