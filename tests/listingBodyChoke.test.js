import test from "node:test";
import assert from "node:assert/strict";
import { planListingCodeTags } from "../ecommerceTags.js";
import {
  appendIntakeNotesToDescription,
  composeShopifyBodyHtml,
  looksLikeFullMarketingBody,
  readTraxiaNoteFromShopifyBody,
  applyListingWriteGuard,
  bodyIsWeakDump,
  bodyOmitsCalledOutDetail,
  mergeShopifyBodyNoteIntoIntake,
  resolveShopifyExtraInformation,
  decideShopifyPriceWrite,
  diffShopifyWebhook,
  enforceOpeningWithoutSize,
  mirrorWantsListingResync,
} from "../lib/shopifyIntakeImages.js";

const SOFA =
  "Softly rounded arms and three plush seat sections give this large gray upholstered sofa " +
  "a clean modern profile with generous, room-anchoring presence. " +
  "Lee Industries 3 Seat Sofa is a three-cushion upholstered sofa designed for comfortable, " +
  "full-size seating and everyday lounging.";

const GARBAGE = [
  {
    name: "Louis Vuitton Facettes Bag Charm & Key Holder",
    body:
      "Louis Vuitton Facettes Bag Charm & Key Holder. On Metal. On Metal. " +
      "It measures 2 inches wide, 0.25 inches deep, and 6 inches tall.",
  },
  {
    name: "Louis Vuitton Monogram Mahina Hobo XL Vintage",
    body:
      "Louis Vuitton Monogram Mahina Hobo XL Vintage. On Handles. On Handles. " +
      "It measures 13.5 inches wide, 6.5 inches deep, and 12 inches tall.",
  },
  {
    name: "Vintage Copper Tinned Box W/ Lid- 6X6.5X9",
    body:
      "Vintage Copper Tinned Box W/ Lid. It measures 6 inches wide, 6.5 inches deep, " +
      "and 9 inches tall, sized to display on a console.",
  },
  {
    name: "Holiday at Central Park - LE Canvas By Thomas Kincaid- 38X28 (Canvas 24X20)- AS IS",
    body: "Holiday at Central Park. It is listed under Art.",
  },
  {
    name: "Threshold Faux Fig Tree- 37H",
    body: "Threshold Faux Fig Tree. On Metal. On Metal.",
  },
  {
    name: "Waterford Marquis Brookside Wine Goblets - Set of 4 - 3.5X3.5X8.5",
    body: "It measures 3.5 inches wide, 3.5 inches deep, and 8.5 inches tall.",
  },
  {
    name: "Ancient Rome History of a Civilization That Ruled the World By Liberati Bourbon",
    body: "Ancient Rome History of a Civilization. It is listed under Books.",
  },
];

test("an Intake note of light wear on metal is called out and cannot be left out of the body", () => {
  const sell =
    "Polished gold-tone metal and a hexagonal medallion carrying the Louis Vuitton monogram make this Facettes charm something you notice on a handle. " +
    "It hangs from its own ring, and a swivel clasp lets the monogram face out.";
  const item = {
    name: "Louis Vuitton Facettes Bag Charm & Key Holder",
    notes: "Light Wear on Metal",
  };
  const woven = appendIntakeNotesToDescription(sell, item.notes, "", item);
  assert.match(woven, /light wear on the metal/i);
  assert.doesNotMatch(woven, /there is light wear on the metal\./i);
  assert.equal(bodyOmitsCalledOutDetail(woven, item), false);
  const omitted = applyListingWriteGuard(
    { bodyHtml: `<p>${sell}</p>`, price: "199.00" },
    { title: item.name, variants: [{ id: 1, price: "199.00" }] },
    item
  );
  assert.equal(omitted.patch.bodyHtml, undefined);
  assert.equal(omitted.patch.bodyBlocked, "note_omitted");
  assert.equal(omitted.updatedKeys.includes("price"), false);
  const fromExtra = appendIntakeNotesToDescription(sell, "", "", {
    ...item,
    notes: "",
    extraInformation: "Light Wear on Metal",
  });
  assert.match(
    appendIntakeNotesToDescription(sell, "", "Light Wear on Metal", { ...item, notes: "" }),
    /light wear on the metal/i
  );
  assert.match(fromExtra, /light wear on the metal/i);
});

test("wear and extra information are blended into the sell paragraph, and a clear removes only the extra fact", () => {
  const extra = "Has some stuff cursor need to figure out so he can see wher it si coming from";
  const sell =
    "Polished gold-tone metal and a hexagonal medallion carrying the Louis Vuitton monogram make this Facettes charm something you notice on a handle, not a blank key tag. " +
    "It hangs from its own ring, and a small connecting ring plus a swivel clasp let the monogram turn to face out when the charm is clipped to a bag or left on keys. " +
    "Facettes is this faceted metal charm from Louis Vuitton, finished like a piece of jewelry for the bag.";
  const item = {
    name: "Louis Vuitton Facettes Bag Charm & Key Holder",
    notes: "Light Wear on Metal",
    extraInformation: extra,
  };
  const body = appendIntakeNotesToDescription(sell, item.notes, "", item);
  assert.match(body, /light wear on the metal/i);
  assert.doesNotMatch(body, /there is light wear on the metal\./i);
  assert.doesNotMatch(body, /metal with light wear on the metal/i);
  assert.doesNotMatch(body, /cursor/i);
  assert.doesNotMatch(body, /figure out/i);
  assert.doesNotMatch(body, /There is light wear on the metal\.\s+Has some stuff/i);
  assert.doesNotMatch(body, /\.\s+Has some stuff cursor need/i);
  const webhook = {
    id: 9858346680579,
    title: item.name,
    tags: "ACTIVE, JEWELRY, Used",
    variants: [{ price: "199.00" }],
  };
  const live = { ...webhook, body_html: `<p>${extra}</p>` };
  const found = resolveShopifyExtraInformation(webhook, live);
  assert.equal(found.known, true);
  assert.match(found.text, /some stuff cursor need to figure out/);
  assert.equal(resolveShopifyExtraInformation(webhook).known, false);
  const saved = mergeShopifyBodyNoteIntoIntake({
    storedNotes: "Light Wear on Metal",
    rememberedShopifyNote: "",
    incomingShopifyNote: extra,
  });
  assert.match(saved.notes, /Light Wear on Metal/);
  assert.match(saved.notes, /some stuff cursor/);
  const cleared = mergeShopifyBodyNoteIntoIntake({
    storedNotes: saved.notes,
    rememberedShopifyNote: extra,
    incomingShopifyNote: "",
  });
  assert.match(cleared.notes, /Light Wear on Metal/);
  assert.doesNotMatch(cleared.notes, /some stuff/);
  const afterClear = appendIntakeNotesToDescription(sell, "Light Wear on Metal", "", {
    ...item,
    extraInformation: "",
  });
  assert.match(afterClear, /light wear on the metal/i);
  assert.doesNotMatch(afterClear, /some stuff cursor/i);
  const echo = resolveShopifyExtraInformation({
    body_html: `<p>${sell} Pickup is available in Scottsdale, and we offer both local and nationwide delivery.</p>`,
  });
  assert.equal(echo.known, false);
});

const FACETTES = {
  name: "Louis Vuitton Facettes Bag Charm & Key Holder",
  brand: "Louis Vuitton",
  merchType: "luxury",
  ecommerceTags: "LG, JEWELRY, Accessories, Luxury Goods",
  notes: "Light Wear on Metal",
  dimWidth: 2,
  dimDepth: 0.25,
  dimHeight: 6,
  weightLbs: 2,
};

const FACETTES_SELL =
  "Gold-tone metal and a hexagonal tag with the LV monogram make this Facettes charm " +
  "a clip for a bag or a set of keys. " +
  "A ring holds the tag, and a swivel clasp lets the monogram turn to face out.";

const FLUFF =
  "This exquisite accessory features a striking gold-tone metal design that embodies " +
  "the luxury and sophistication associated with Louis Vuitton. " +
  "The Facettes Bag Charm & Key Holder showcases a distinctive hexagonal tag with the " +
  "iconic LV logo, making it a perfect addition to elevate your handbag or keys. " +
  "With a convenient swivel clasp, this designer keychain not only serves a practical " +
  "purpose but also adds a touch of elegance to your everyday essentials. " +
  "It measures 2 inches wide, 0.25 inches deep, and 6 inches tall.";

const FURNITURE_CLOSING =
  "Pickup is available in Scottsdale, and we offer both local and nationwide delivery.";
const LUXURY_CLOSING = "See our authentication commitment below.";

test("LG and furniture closings, and the intake note, stay on the right items", () => {
  const body = appendIntakeNotesToDescription(FACETTES_SELL, FACETTES.notes, "", FACETTES);
  const lowered = body.toLowerCase();
  assert.match(body, /light wear on the metal/i);
  assert.doesNotMatch(body, /there is light wear on the metal\./i);
  assert.doesNotMatch(body, /light wear on metal/i);
  assert.match(body, /we offer global shipping\./i);
  assert.ok(body.includes(LUXURY_CLOSING));
  assert.equal(/nationwide/i.test(body), false);
  assert.equal(/return policy/i.test(body), false);
  assert.equal(body.includes(FURNITURE_CLOSING), false);
  assert.equal(/it measures/i.test(body), false);
  assert.equal(/exquisite|embodies the luxury|perfect addition|touch of elegance/i.test(body), false);
  const html = composeShopifyBodyHtml(
    body,
    { width: 2, depth: 0.25, height: 6, weightLbs: 2 },
    FACETTES
  );
  assert.match(html, /Dimensions: Width: 2/);
  assert.ok(html.trim().endsWith("Weight: 2 lb.</p>") || html.includes("Weight: 2 lb."));
  assert.ok(html.lastIndexOf("Dimensions:") > html.lastIndexOf("authentication commitment"));

  const furniture = appendIntakeNotesToDescription(
    "Square legs and a tight seat give this oak side chair a spare, useful profile. It sits at a desk or a dining table.",
    "",
    "",
    {
      name: "Oak Side Chair",
      merchType: "furniture",
      ecommerceTags: "FH, D",
      dimWidth: 18,
      dimDepth: 20,
      dimHeight: 34,
      weightLbs: 12,
    }
  );
  assert.ok(furniture.includes(FURNITURE_CLOSING));
  assert.match(furniture, /nationwide/i);
  assert.equal(/global/i.test(furniture), false);
  assert.equal(furniture.includes(LUXURY_CLOSING), false);

  const stripped = appendIntakeNotesToDescription(FLUFF, FACETTES.notes, "", FACETTES);
  assert.equal(/exquisite|embodies the luxury|perfect addition|touch of elegance/i.test(stripped), false);
  assert.equal(/with light wear on the metal design/i.test(stripped), false);
  assert.match(stripped, /light wear/i);
  assert.doesNotMatch(stripped, /there is light wear on the metal\./i);
  assert.equal(/it measures/i.test(stripped), false);
  assert.match(stripped, /we offer global shipping\./i);
  assert.equal(/return policy/i.test(stripped), false);
  const strippedHtml = composeShopifyBodyHtml(
    stripped,
    { width: 2, depth: 0.25, height: 6, weightLbs: 2 },
    FACETTES
  );
  assert.ok(strippedHtml.includes("Weight: 2 lb."));
  assert.ok(strippedHtml.lastIndexOf("Dimensions:") > strippedHtml.lastIndexOf("light wear"));
});

test("a luxury listing that already states light wear is not read back as extra information", () => {
  const body =
    "Gold-tone metal, with light wear on the metal, and a hexagonal tag with the LV monogram make this Facettes charm a clip for a bag or a set of keys. " +
    "A ring holds the tag, and a swivel clasp lets the monogram turn to face out. " +
    "We offer global shipping. See our authentication commitment below.";
  assert.equal(looksLikeFullMarketingBody(body), true);
  assert.doesNotMatch(body, /there is light wear on the metal\./i);
  assert.match(body, /light wear on the metal/i);
  const read = readTraxiaNoteFromShopifyBody(`<p>${body}</p>`);
  assert.equal(read.known, false);
  assert.equal(read.reason, "full_listing");
});

test("a Facettes sentence that is mostly the measurements cannot be the Shopify body", () => {
  const sentence =
    "The faceted face catches light along a slim 6-inch drop, about 2 inches wide and a quarter-inch deep, " +
    "so it reads as jewelry for the bag rather than a bulky fob.";
  const item = { name: "Louis Vuitton Facettes Bag Charm & Key Holder", brand: "Louis Vuitton" };
  assert.equal(bodyIsWeakDump(sentence, item), true);
  const guarded = applyListingWriteGuard(
    { bodyHtml: `<p>${sentence}</p>`, price: "199.00" },
    { title: item.name, variants: [{ id: 1, price: "199.00" }] },
    item
  );
  assert.equal(guarded.patch.bodyHtml, undefined);
  assert.equal(guarded.updatedKeys.includes("price"), false);
});

test("garbage fallbacks are weak for every shape and cannot be the Shopify body", () => {
  for (const row of GARBAGE) {
    assert.equal(bodyIsWeakDump(row.body, { name: row.name }), true, row.name);
    const guarded = applyListingWriteGuard(
      { bodyHtml: `<p>${row.body}</p>`, price: "199", retailPrice: "199" },
      { title: row.name, body_html: "", variants: [{ id: 1, price: "200.00" }] },
      { name: row.name }
    );
    assert.equal(guarded.patch.bodyHtml, undefined, row.name);
    assert.equal(guarded.updatedKeys.includes("bodyHtml"), false, row.name);
    assert.equal(guarded.updatedKeys.includes("price"), false, row.name);
  }
});

test("a strong sell paragraph is allowed and a strong Shopify body is not replaced by garbage", () => {
  const item = { name: "Lee Industries 3 Seat Sofa - 96X36X35H", brand: "Lee Industries" };
  assert.equal(bodyIsWeakDump(SOFA, item), false);
  const published = applyListingWriteGuard(
    { bodyHtml: `<p>${SOFA}</p>`, priceWrite: false, price: "3499" },
    { title: item.name, body_html: "", variants: [{ id: 1, price: "4499.00" }] },
    item
  );
  assert.match(published.patch.bodyHtml, /room-anchoring presence/);
  assert.equal(published.updatedKeys.includes("price"), false);

  const kept = applyListingWriteGuard(
    {
      bodyHtml:
        "<p>Louis Vuitton Facettes Bag Charm & Key Holder. On Metal. On Metal.</p>",
    },
    { title: "Louis Vuitton Facettes Bag Charm & Key Holder", body_html: `<p>${SOFA}</p>` },
    { name: "Louis Vuitton Facettes Bag Charm & Key Holder" }
  );
  assert.equal(kept.patch.bodyHtml, undefined);
});

test("a Shopify size change is adopted, woven into the sell copy, and the old price is not written back", () => {
  const title = "Vintage Paolo Soleri Cast Aluminum Bell";
  const item = {
    name: title,
    brand: "Paolo Soleri",
    category: "DECOR",
    dimWidth: 20,
    dimDepth: 8,
    dimHeight: 62,
  };
  const delta = diffShopifyWebhook({
    product: {
      title,
      tags: "Width: 20, Depth: 8, Height: 62",
      variants: [{ price: "4499.00" }],
    },
    intake: {
      name: title,
      retailPrice: 3499,
      dimWidth: 10,
      dimDepth: 4,
      dimHeight: 30,
    },
  });
  assert.deepEqual(delta.adopt.dims, { width: 20, depth: 8, height: 62 });
  assert.equal(delta.adopt.price, 4499);
  assert.equal(delta.updatedKeys.includes("price"), false);
  assert.equal(delta.updatedKeys.includes("dims"), false);
  assert.equal(mirrorWantsListingResync({ dimsChanged: true, priceChanged: true }), true);
  assert.equal(mirrorWantsListingResync({ priceChanged: true }), false);

  const woven = enforceOpeningWithoutSize(SOFA, item);
  assert.match(woven, /\b20\b/);
  assert.match(woven, /\b62\b/);
  assert.doesNotMatch(woven, /On Metal|listed under/i);
  assert.equal(bodyIsWeakDump(woven, item), false);
  const published = applyListingWriteGuard(
    { bodyHtml: `<p>${woven}</p>`, price: "3499", retailPrice: 3499 },
    { title, body_html: `<p>${SOFA}</p>`, variants: [{ id: 1, price: "4499.00" }] },
    item
  );
  assert.match(published.patch.bodyHtml, /\b20\b/);
  assert.equal(published.updatedKeys.includes("price"), false);
  const price = decideShopifyPriceWrite({
    intakePrice: 3499,
    shopifyPrice: "4499.00",
    syncFields: ["body"],
    shopifyPriceAt: "2026-12-04T05:18:07Z",
  });
  assert.equal(price.send, false);
});

test("a Shopify ecommerce tag is kept and adopted, not replaced with the old Intake tag", () => {
  const plan = planListingCodeTags({
    existingTags: "FH, X, Used",
    intakeVertical: "luxury",
    intakeLetter: "A",
  });
  assert.equal(plan.mode, "protect");
  assert.equal(plan.vertical, "FH");
  assert.equal(plan.letter, "X");
  assert.equal(plan.add.includes("LG"), false);
  const delta = diffShopifyWebhook({
    product: {
      title: "Gold Glass Cactus Ornament",
      tags: "FH, X",
      extraInformation: "Small chip on one arm",
      variants: [{ price: "200.00" }],
    },
    intake: {
      name: "Gold Glass Cactus Ornament",
      retailPrice: 199,
      notes: "old note",
      ecommerceTags: "LG, A",
    },
  });
  assert.equal(delta.adopt.extra, "Small chip on one arm");
  assert.equal(delta.adopt.price, 200);
  assert.deepEqual(delta.updatedKeys, []);
});

test("a webhook price change is adopted and is not in the Shopify write", () => {
  for (const [live, stale, title] of [
    ["200.00", 199, "Louis Vuitton Facettes Bag Charm & Key Holder"],
    ["800.00", 799, "Holiday at Central Park - LE Canvas By Thomas Kincaid- 38X28 (Canvas 24X20)- AS IS"],
    ["4499.00", 3499, "Vintage Paolo Soleri Cast Aluminum & Bronze Patina Bell- 20X8X62H"],
  ]) {
    const delta = diffShopifyWebhook({
      product: { title, variants: [{ price: live }] },
      intake: { name: title, retailPrice: stale },
    });
    assert.equal(delta.adopt.price, Number(live));
    assert.equal(delta.updatedKeys.includes("price"), false, title);
    assert.equal(delta.bodyOmitted, true, title);
    assert.equal(delta.restoreListing, false, title);
    const price = decideShopifyPriceWrite({
      intakePrice: stale,
      shopifyPrice: live,
      syncFields: ["body"],
      shopifyPriceAt: "2026-12-04T05:30:20Z",
    });
    assert.equal(price.send, false, title);
  }
});
