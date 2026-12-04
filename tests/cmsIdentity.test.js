import test from "node:test";
import assert from "node:assert/strict";
import { planCmsWriteForShopifyProduct } from "../lib/cmsIdentity.js";

const SHOPIFY_ID = "9857729233155";

test("same Shopify product id with a different title spelling updates the existing CMS item and does not create another", () => {
  const existing = {
    id: "cms-dining-original",
    createdOn: "2026-12-03T21:23:00.000Z",
    lastPublished: "2026-12-03T21:23:00.000Z",
    fieldData: {
      name: 'Round Carved Mesquite Dinin Table W/ Turquoise Inlay - 60"',
      slug: "round-carved-mesquite-dinin-table-w-turquoise-inlay-60-45173",
      "shopify-product-id": SHOPIFY_ID,
    },
  };
  const plan = planCmsWriteForShopifyProduct({
    items: [existing],
    shopifyProductId: SHOPIFY_ID,
    name: 'Round Carved Mesquite Dining Table W/ Turquoise Inlay - 60"',
    slug: "round-carved-mesquite-dining-table-w-turquoise-inlay-60-45173",
  });

  assert.equal(plan.operation, "update");
  assert.equal(plan.item.id, existing.id);
  assert.deepEqual(plan.extras, []);

  const typoCopy = {
    id: "cms-dinin-duplicate",
    createdOn: "2026-12-04T02:17:00.000Z",
    lastPublished: "2026-12-04T02:17:00.000Z",
    fieldData: {
      name: 'Round Carved Mesquite Dinin Table W/ Turquoise Inlay - 60"',
      slug: "round-carved-mesquite-dinin-table-w-turquoise-inlay-60-45173-b080d",
      "shopify-product-id": SHOPIFY_ID,
    },
  };
  const diningCopy = {
    id: "cms-dining-copy",
    createdOn: "2026-12-03T21:23:00.000Z",
    lastPublished: "2026-12-03T21:23:00.000Z",
    fieldData: {
      name: 'Round Carved Mesquite Dining Table W/ Turquoise Inlay - 60"',
      slug: "round-carved-mesquite-dinin-table-w-turquoise-inlay-60-45173",
      "shopify-product-id": SHOPIFY_ID,
    },
  };
  const collapsed = planCmsWriteForShopifyProduct({
    items: [typoCopy, diningCopy],
    shopifyProductId: SHOPIFY_ID,
    name: diningCopy.fieldData.name,
    slug: "round-carved-mesquite-din-table-w-turquoise-inlay-60-45173",
  });

  assert.equal(collapsed.operation, "update");
  assert.equal(collapsed.item.id, diningCopy.id);
  assert.deepEqual(
    collapsed.extras.map((item) => item.id),
    [typoCopy.id]
  );
});
