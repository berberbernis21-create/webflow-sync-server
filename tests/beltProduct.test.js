import assert from "node:assert/strict";
import test from "node:test";
import { isBeltProduct, productLooksLikeHolidayHomeDecor } from "../beltProduct.js";
import { ecommerceVerticalCode, planListingCodeTags } from "../ecommerceTags.js";
import { resolveIntakeShopifyTaxonomy } from "../lib/shopifyIntakeImages.js";

const SANTA_TITLE = "Stuffed Santa Holiday Decorations- 9x5x15";
const SANTA_DESC =
  "A curly white beard, green mittens, and a black belt with a gold buckle give this Santa figure a classic holiday look for seasonal decorating.";

test("Santa costume belt in description is NOT a wearable Belts product", () => {
  assert.equal(isBeltProduct(SANTA_TITLE, SANTA_DESC), false);
  assert.equal(isBeltProduct("Gucci Leather Belt", "Black leather belt with gold buckle"), true);
  assert.equal(isBeltProduct("Chain Belt", "Gold tone chain belt accessory"), true);
  assert.equal(
    isBeltProduct("Vintage Handbag", "Comes with a removable leather belt strap"),
    true
  );
});

test("holiday home decor cues keep Santa on Furniture", () => {
  assert.equal(
    productLooksLikeHolidayHomeDecor({
      title: SANTA_TITLE,
      bodyHtml: SANTA_DESC,
      tags: "FH, X, CHRISTMAS ITEMS",
    }),
    true
  );
});

test("Accessories is not a Luxury vertical synonym", () => {
  assert.equal(ecommerceVerticalCode("accessories"), "");
  assert.equal(ecommerceVerticalCode("Accessories"), "");
  assert.equal(ecommerceVerticalCode("luxury"), "LG");
  assert.equal(ecommerceVerticalCode("furniture"), "FH");
});

test("Santa Intake taxonomy is Furniture & Home + Accessories, never Belts", () => {
  const tax = resolveIntakeShopifyTaxonomy({
    merchType: "furniture",
    websiteCategory: "Accessories",
    category: "CHRISTMAS ITEMS",
    name: SANTA_TITLE,
  });
  assert.equal(tax.department, "Furniture & Home");
  assert.equal(tax.category, "Accessories");
  assert.equal(tax.websiteCode, "X");
  assert.notEqual(tax.category, "Belts");
});

test("Intake FH+X replaces a wrong first-write LG+E Belts lock", () => {
  const plan = planListingCodeTags({
    existingTags: "LG, E, Belts, Luxury Goods, Used",
    intakeVertical: "furniture",
    intakeLetter: "X",
  });
  assert.equal(plan.mode, "replace");
  assert.deepEqual([plan.vertical, plan.letter], ["FH", "X"]);
  assert.ok(plan.remove.includes("LG"));
  assert.ok(plan.remove.includes("E"));
});

test("wrong-site email copy points at Intake Save, not Traxia title", async () => {
  const fs = await import("node:fs");
  const src = fs.readFileSync(new URL("../server.js", import.meta.url), "utf8");
  assert.match(src, /buildWrongSiteEmail/);
  assert.match(src, /sendInternalNotificationWithAttachments/);
  assert.match(src, /refuseFurnitureToLuxuryKeywordMove/);
  assert.match(src, /cleanup\.blocked_furniture_to_luxury_keyword/);
  assert.match(src, /productHasFurnitureCategoryAuthority/);
  const emailSrc = fs.readFileSync(new URL("../lib/wrongSiteEmail.js", import.meta.url), "utf8");
  assert.match(emailSrc, /Open the Intake app/i);
  assert.match(emailSrc, /Business vertical/i);
  assert.match(emailSrc, /Website categories/i);
  assert.match(emailSrc, /Click Save/i);
  assert.match(emailSrc, /auto-syncs Shopify/i);
  assert.equal(/update the product in Traxia/i.test(emailSrc), false);
});
