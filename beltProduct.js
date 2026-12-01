/**
 * Wearable belt SKU detection for Luxury Goods → Belts.
 * Costume / holiday / furniture copy that mentions a belt (Santa suit) must NOT
 * force Belts on the first Shopify write.
 */

const BELT_KEYWORDS = [
  "belt",
  "belts",
  "chain belt",
  "belt accessory",
  "belt accessories",
  "waist belt",
  "leather belt",
];

const BELT_DESCRIPTION_STRONG = [
  "chain belt",
  "belt accessory",
  "belt accessories",
  "waist belt",
  "leather belt",
];

const BELT_FALSE_POSITIVE_CUES = [
  "santa",
  "christmas",
  "holiday decoration",
  "holiday decorations",
  "stuffed",
  "figurine",
  "figurines",
  "doll",
  "dolls",
  "decoration",
  "decorations",
  "mantel",
  "ornament",
  "ornaments",
  "plush",
  "costume",
  "black belt with",
  "belt with a gold",
];

function matchWordBoundary(text, keyword) {
  const k = String(keyword || "").trim().toLowerCase();
  if (!k) return false;
  const escaped = k.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  try {
    return new RegExp(`\\b${escaped}\\b`, "i").test(text);
  } catch {
    return text.includes(k);
  }
}

function stripHtml(html) {
  return String(html || "")
    .replace(/<[^>]*>/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

/**
 * Title-first: a belt word in the title is a wearable belt.
 * Description-only "belt" is Belts only with a strong phrase and no decor cues.
 */
export function isBeltProduct(title, descriptionHtml) {
  const titleText = String(title || "").trim().toLowerCase();
  const desc = stripHtml(descriptionHtml).toLowerCase();
  if (!titleText && !desc) return false;
  if (BELT_KEYWORDS.some((kw) => matchWordBoundary(titleText, kw))) return true;
  if (!BELT_KEYWORDS.some((kw) => matchWordBoundary(desc, kw))) return false;
  const combined = `${titleText} ${desc}`.trim();
  if (BELT_FALSE_POSITIVE_CUES.some((cue) => combined.includes(cue))) return false;
  return BELT_DESCRIPTION_STRONG.some((kw) => matchWordBoundary(desc, kw));
}

export function productLooksLikeHolidayHomeDecor({ title = "", bodyHtml = "", tags = "" } = {}) {
  const text = `${title} ${stripHtml(bodyHtml)} ${tags}`.toLowerCase();
  if (!text.trim()) return false;
  return (
    /\b(santa|christmas|holiday\s+decor(?:ation)?s?|stuffed\s+santa|mantel\s+decor)\b/i.test(text) ||
    /\b(ornament|ornaments|figurine|figurines|plush\s+(?:santa|snowman|reindeer))\b/i.test(text)
  );
}
