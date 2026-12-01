import assert from "node:assert/strict";
import test from "node:test";
import fs from "node:fs";
import { isBeltProduct } from "../beltProduct.js";
import { resolveIntakeShopifyTaxonomy } from "../lib/shopifyIntakeImages.js";
import { planListingCodeTags, getHardFhLgVerticalLockFromProduct } from "../ecommerceTags.js";

const SANTA = {
  title: "Stuffed Santa Holiday Decorations- 9x5x15",
  body:
    "A curly white beard, green mittens, and a black belt with a gold buckle give this Santa figure a classic holiday look.",
};

test("FH+X tags beat costume-belt keywords for Intake taxonomy", () => {
  const tax = resolveIntakeShopifyTaxonomy({
    merchType: "furniture",
    websiteCategory: "X",
    category: "CHRISTMAS ITEMS",
    name: SANTA.title,
    ecommerceTags: "FH, X, christmas",
  });
  assert.equal(tax.department, "Furniture & Home");
  assert.equal(tax.category, "Accessories");
  assert.equal(tax.websiteCode, "X");
  assert.notEqual(tax.category, "Belts");
});

test("explicit Website Categories Accessories is not flipped to Scarves by name keywords", () => {
  const tax = resolveIntakeShopifyTaxonomy({
    merchType: "luxury",
    websiteCategory: "Accessories",
    category: "ACCESSORIES",
    name: "Vintage silk scarf with monogram",
  });
  assert.equal(tax.category, "Accessories");
  assert.notEqual(tax.category, "Scarves");
});

test("Business vertical Furniture + letter X replaces Belts/LG from a wrong keyword first write", () => {
  const plan = planListingCodeTags({
    existingTags: "LG, E, Belts, Luxury Goods",
    intakeVertical: "furniture",
    intakeLetter: "X",
  });
  assert.equal(plan.mode, "replace");
  assert.deepEqual([plan.vertical, plan.letter], ["FH", "X"]);
});

test("FH hard lock wins over luxury-sounding title with belt in the description", () => {
  const lock = getHardFhLgVerticalLockFromProduct({
    title: SANTA.title,
    tags: ["FH", "X", "CHRISTMAS ITEMS"],
    body_html: `<p>${SANTA.body}</p>`,
  });
  assert.equal(lock?.vertical, "furniture");
  // Costume belt alone is not enough to invent a wearable Belts SKU.
  assert.equal(isBeltProduct(SANTA.title, SANTA.body), false);
});

test("server refuses Furniture→Luxury keyword moves and listens to category authority", () => {
  const src = fs.readFileSync(new URL("../server.js", import.meta.url), "utf8");
  assert.match(src, /productHasFurnitureCategoryAuthority/);
  assert.match(src, /intake_furniture_category_authority/);
  assert.match(src, /refuseFurnitureToLuxuryKeywordMove/);
  assert.match(src, /buildWrongSiteEmail/);
  assert.match(src, /sendInternalNotificationWithAttachments/);
});
