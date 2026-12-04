import test from "node:test";
import assert from "node:assert/strict";
import {
  bodyIsWeakDump,
  decideShopifyBodyWrite,
  decideShopifyPriceWrite,
} from "../lib/shopifyIntakeImages.js";

const SHOPIFY_AT = "2026-12-03T20:00:00.000Z";
const BEFORE = "2026-12-03T18:00:00.000Z";
const AFTER = "2026-12-03T22:00:00.000Z";

const LIVE =
  "A polished gold-tone charm with the monogram hardware gives a bag a small, finished clip. " +
  "The Facettes key holder is a small Louis Vuitton piece for everyday carry.";

const SOFA =
  "Softly rounded arms and three plush seat sections give this large gray upholstered sofa " +
  "a clean modern profile with generous, room-anchoring presence. " +
  "Lee Industries 3 Seat Sofa is a three-cushion upholstered sofa designed for comfortable, " +
  "full-size seating and everyday lounging.";

const ITEMS = [
  {
    label: "luxury bag",
    item: { name: "Louis Vuitton Facettes Bag Charm & Key Holder", brand: "Louis Vuitton", category: "JEWELRY" },
    dump:
      "Louis Vuitton Facettes Bag Charm & Key Holder. On Metal. On Metal. " +
      "It measures 2 inches wide, 0.25 inches deep, and 6 inches tall. On Metal. On Metal.",
  },
  {
    label: "furniture",
    item: { name: "Lee Industries 3 Seat Sofa - 96X36X35H", brand: "Lee Industries", category: "SOFA" },
    dump:
      "Lee Industries 3 Seat Sofa. On Fabric. On Fabric. " +
      "It measures 96 inches wide, 36 inches deep, and 35 inches tall.",
  },
  {
    label: "accessory",
    item: { name: "Vintage Copper Tinned Box W/ Lid- 6X6.5X9", brand: "", category: "ACCESSORIES" },
    dump:
      "Vintage Copper Tinned Box W/ Lid. On Handles. On Handles. " +
      "It measures 6 inches wide, 6.5 inches deep, and 9 inches tall, sized to display on a console.",
  },
];

test("weak dumps are the same failure on a bag, a sofa, and a box", () => {
  for (const row of ITEMS) {
    assert.equal(bodyIsWeakDump(row.dump, row.item), true, row.label);
    const kept = decideShopifyBodyWrite({
      intakeBody: row.dump,
      shopifyBody: `<p>${LIVE}</p>`,
      syncFields: null,
      item: row.item,
    });
    assert.equal(kept.send, false, row.label);
    assert.equal(kept.reason, "weak_keep_shopify", row.label);
    const empty = decideShopifyBodyWrite({
      intakeBody: row.dump,
      shopifyBody: "",
      syncFields: ["body"],
      bodyEditedAt: AFTER,
      item: row.item,
    });
    assert.equal(empty.send, false, `${row.label} empty`);
    assert.equal(empty.reason, "weak_not_published", `${row.label} empty`);
  }
});

test("sofa-level copy publishes when Intake is the later writer, for every shape", () => {
  for (const row of ITEMS) {
    const published = decideShopifyBodyWrite({
      intakeBody: SOFA,
      shopifyBody: `<p>${row.dump}</p>`,
      shopifyBodyAt: SHOPIFY_AT,
      bodyEditedAt: AFTER,
      syncFields: ["body", "tags"],
      item: row.item,
    });
    assert.equal(published.send, true, row.label);
    const held = decideShopifyBodyWrite({
      intakeBody: SOFA,
      shopifyBody: `<p>${LIVE}</p>`,
      shopifyBodyAt: SHOPIFY_AT,
      bodyEditedAt: BEFORE,
      syncFields: ["body"],
      item: row.item,
    });
    assert.equal(held.send, false, `${row.label} older`);
    assert.equal(held.reason, "shopify_body_newer", `${row.label} older`);
  }
});

test("a full refresh does not stomp a live description or an older price", () => {
  for (const row of ITEMS) {
    const body = decideShopifyBodyWrite({
      intakeBody: SOFA,
      shopifyBody: `<p>${LIVE}</p>`,
      syncFields: null,
      item: row.item,
    });
    assert.equal(body.send, false, row.label);
    assert.equal(body.reason, "shopify_body_kept", row.label);
    const price = decideShopifyPriceWrite({
      intakePrice: "3499.00",
      priceEditedAt: BEFORE,
      syncFields: ["price"],
      shopifyPrice: "4499.00",
      shopifyPriceAt: SHOPIFY_AT,
    });
    assert.equal(price.send, false, row.label);
    assert.equal(price.reason, "shopify_price_newer", row.label);
    const unscoped = decideShopifyPriceWrite({
      intakePrice: 3499,
      syncFields: null,
      shopifyPrice: "4499.00",
      shopifyPriceAt: SHOPIFY_AT,
    });
    assert.equal(unscoped.send, false, `${row.label} unscoped`);
    assert.equal(unscoped.reason, "not_intake_price_edit", `${row.label} unscoped`);
  }
});

test("a newer Intake price edit is sent and an unchanged price is omitted", () => {
  const newer = decideShopifyPriceWrite({
    intakePrice: 5000,
    priceEditedAt: AFTER,
    syncFields: ["price"],
    shopifyPrice: "4499.00",
    shopifyPriceAt: SHOPIFY_AT,
  });
  assert.equal(newer.send, true);
  assert.equal(newer.reason, "intake_price_newer");
  const same = decideShopifyPriceWrite({
    intakePrice: "4499",
    priceEditedAt: AFTER,
    syncFields: ["price"],
    shopifyPrice: "4499.00",
    shopifyPriceAt: SHOPIFY_AT,
  });
  assert.equal(same.send, false);
  assert.equal(same.reason, "unchanged");
});
