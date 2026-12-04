/**
 * One Shopify product is one Webflow CMS item.
 * Title, slug, and spelling never decide that a second item should be created.
 */

export function readCmsShopifyProductId(item) {
  const fd = item?.fieldData || {};
  const raw = fd["shopify-product-id"];
  if (raw == null || raw === "") return "";
  return String(raw).trim();
}

export function cmsItemsForShopifyProductId(items, shopifyProductId) {
  const want = String(shopifyProductId || "").trim();
  if (!want) return [];
  return (Array.isArray(items) ? items : []).filter(
    (item) => item?.id && readCmsShopifyProductId(item) === want
  );
}

function identityName(value) {
  return String(value || "")
    .replace(/\s+/g, " ")
    .trim()
    .toLowerCase();
}

function itemName(item) {
  return item?.fieldData?.name || item?.name || "";
}

function createdMs(item) {
  const ms = Date.parse(item?.createdOn || item?.created || "");
  return Number.isFinite(ms) ? ms : Number.POSITIVE_INFINITY;
}

function isArchivedItem(item) {
  return item?.isArchived === true;
}

/**
 * Among rows that already store this Shopify product id, pick one survivor.
 * A matching current Shopify title wins so the published spelling stays.
 * Otherwise the earliest created row wins. Spelling never means "create".
 */
export function chooseCmsItemForShopifyProduct(items, shopifyProductId, options = {}) {
  const matches = cmsItemsForShopifyProductId(items, shopifyProductId);
  if (!matches.length) {
    return { operation: "create", item: null, extras: [] };
  }
  const preferred = identityName(options.preferredName);
  const ranked = [...matches].sort((a, b) => {
    const archived = Number(isArchivedItem(a)) - Number(isArchivedItem(b));
    if (archived !== 0) return archived;
    if (preferred) {
      const nameRank =
        Number(identityName(itemName(b)) === preferred) -
        Number(identityName(itemName(a)) === preferred);
      if (nameRank !== 0) return nameRank;
    }
    const created = createdMs(a) - createdMs(b);
    if (created !== 0) return created;
    return String(a.id).localeCompare(String(b.id));
  });
  return {
    operation: "update",
    item: ranked[0],
    extras: ranked.slice(1),
  };
}

/**
 * Decide create vs update for a Shopify product whose title spelling changed.
 * Name and slug are ignored whenever any CMS row already has this product id.
 */
export function planCmsWriteForShopifyProduct({
  items,
  shopifyProductId,
  name,
  slug,
} = {}) {
  const choice = chooseCmsItemForShopifyProduct(items, shopifyProductId, {
    preferredName: name,
  });
  return {
    operation: choice.operation,
    item: choice.item,
    extras: choice.extras,
    ignoredName: name ?? null,
    ignoredSlug: slug ?? null,
  };
}
