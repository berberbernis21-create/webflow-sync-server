/**
 * Wrong-site / duplicate-placement alert: Intake-first instructions + imagery.
 * Used by server.js sendDuplicatePlacementEmail.
 */
import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";

const __dirname = path.dirname(fileURLToPath(import.meta.url));

export const WRONG_SITE_EMAIL_SUBJECT =
  "[Backend / Webflow sync] Product was on the wrong site (we fixed it)";

export const INTAKE_TAXONOMY_IMAGE_CID = "intake-taxonomy-dropdowns";
export const INTAKE_TAXONOMY_IMAGE_FILENAME = "intake-taxonomy-dropdowns.png";

/** Absolute path to the annotated Intake grid screenshot (three taxonomy columns). */
export function intakeTaxonomyImagePath() {
  return path.join(__dirname, "..", "assets", INTAKE_TAXONOMY_IMAGE_FILENAME);
}

export function loadIntakeTaxonomyImageAttachment() {
  const filePath = intakeTaxonomyImagePath();
  if (!fs.existsSync(filePath)) return null;
  const content = fs.readFileSync(filePath);
  return {
    filename: INTAKE_TAXONOMY_IMAGE_FILENAME,
    content,
    contentType: "image/png",
    contentId: INTAKE_TAXONOMY_IMAGE_CID,
  };
}

function escapeHtml(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

export function verticalSiteLabel(vertical) {
  const v = String(vertical || "").toLowerCase();
  if (v === "luxury") return "Luxury / Handbags";
  if (v === "furniture") return "Furniture & Home";
  return String(vertical || "Unknown");
}

function whatHappenedCopy(previousVertical) {
  const prev = String(previousVertical || "").toLowerCase();
  if (prev === "luxury") {
    return "It was listed on Luxury / Handbags, but placement needed to be Furniture & Home. We removed the Handbags Webflow copy so it only shows in one place for now.";
  }
  if (prev === "furniture") {
    return "It was listed on Furniture & Home, but placement needed to be Luxury / Handbags. We removed the Furniture Webflow copy so it only shows in one place for now.";
  }
  return "It was listed on one site, but placement needed to move to the other site. We removed the extra Webflow copy so it only shows in one place for now.";
}

/** Inline HTML mock of the three Intake taxonomy dropdowns (works even if image is blocked). */
export function intakeTaxonomyFieldsMockHtml() {
  const cell = (label, value) => `
    <td style="padding:10px 12px;border:1px solid #3a4a5c;background:#1a2330;min-width:140px;">
      <div style="font-size:11px;letter-spacing:0.04em;text-transform:uppercase;color:#9fb3c8;margin-bottom:6px;">${label}</div>
      <div style="font-size:14px;color:#f3f6fa;border:1px solid #4f6f8f;border-radius:4px;padding:8px 10px;background:#243447;">${value}</div>
    </td>`;
  return `
  <table role="presentation" cellpadding="0" cellspacing="0" style="border-collapse:collapse;margin:12px 0 4px;width:100%;max-width:560px;">
    <tr>
      ${cell("Business vertical", "Furniture / Home")}
      ${cell("Category", "CABINET")}
      ${cell("Website categories", "Choose website categ…")}
    </tr>
  </table>
  <p style="margin:6px 0 0;font-size:12px;color:#555;">These are the three Intake columns that control site placement. Set them, then Save.</p>`;
}

/**
 * Build plain-text + HTML bodies (and optional CID attachment) for the wrong-site alert.
 * @param {{ productTitle?: string, shopifyProductId?: string|number, previousVertical?: string, detectedVertical?: string, removedId?: string }} detail
 */
export function buildWrongSiteEmail(detail = {}) {
  const productTitle = String(detail.productTitle || "(none)");
  const shopifyProductId = String(detail.shopifyProductId ?? "n/a");
  const prevLabel = verticalSiteLabel(detail.previousVertical);
  const detectedLabel = verticalSiteLabel(detail.detectedVertical);
  const removedId = String(detail.removedId || "n/a");
  const happened = whatHappenedCopy(detail.previousVertical);
  const includeImage = detail.includeImage !== false;
  const attachment = includeImage ? loadIntakeTaxonomyImageAttachment() : null;

  const text = [
    "Product was on the wrong site — we fixed the duplicate",
    "",
    productTitle,
    "",
    "What happened",
    happened,
    "",
    "What to do (Intake only — not Traxia)",
    "1. Open the Intake app.",
    "2. Find this product by name or store product ID.",
    "3. Set these three dropdowns:",
    "   - Business vertical (Furniture / Home or Luxury Goods)",
    "   - Category (Traxia/Intake category, e.g. CABINET)",
    "   - Website categories (Accessories, Bedroom, Handbags, …)",
    "4. Click Save. That Save auto-syncs Shopify and Webflow placement from Intake.",
    "",
    "Intake is the source of truth. Do not fix placement by editing a Traxia title or guessing from description keywords.",
    "",
    "Details",
    `  Product: ${productTitle}`,
    `  Store product ID: ${shopifyProductId}`,
    `  Used to be on: ${prevLabel}`,
    `  Moved to: ${detectedLabel}`,
    `  Backend / Webflow ID we removed (support logs): ${removedId}`,
  ].join("\n");

  const imageBlock = attachment
    ? `
      <div style="margin:16px 0;">
        <p style="margin:0 0 8px;font-size:13px;color:#333;"><strong>Where to click in Intake</strong> (red box = the three taxonomy dropdowns):</p>
        <img src="cid:${INTAKE_TAXONOMY_IMAGE_CID}" alt="Intake grid highlighting Business vertical, Category, and Website categories" width="640" style="max-width:100%;height:auto;border:1px solid #ccd3db;border-radius:6px;display:block;" />
      </div>`
    : "";

  const html = `
<!DOCTYPE html>
<html>
<body style="margin:0;padding:0;background:#f4f6f8;">
  <div style="font-family:Segoe UI,Arial,sans-serif;line-height:1.5;color:#111;max-width:680px;margin:0 auto;padding:20px;">
    <h1 style="font-size:20px;margin:0 0 12px;color:#0f2744;">Product was on the wrong site — we fixed the duplicate</h1>
    <p style="margin:0 0 16px;font-size:16px;"><strong>${escapeHtml(productTitle)}</strong></p>

    <h2 style="font-size:15px;margin:20px 0 8px;color:#0f2744;">What happened</h2>
    <p style="margin:0 0 12px;">${escapeHtml(happened)}</p>

    <h2 style="font-size:15px;margin:20px 0 8px;color:#0f2744;">What to do (Intake only)</h2>
    <ol style="margin:0 0 12px;padding-left:22px;">
      <li style="margin-bottom:6px;">Open the <strong>Intake</strong> app.</li>
      <li style="margin-bottom:6px;">Find this product by name or store product ID.</li>
      <li style="margin-bottom:6px;">Set these three dropdowns, then click <strong>Save</strong> (Save auto-syncs Shopify / Webflow):
        <ul style="margin:8px 0 0;padding-left:18px;">
          <li><strong>Business vertical</strong> — Furniture / Home or Luxury Goods</li>
          <li><strong>Category</strong> — e.g. CABINET, CHRISTMAS ITEMS</li>
          <li><strong>Website categories</strong> — Accessories, Bedroom, Handbags, …</li>
        </ul>
      </li>
    </ol>
    <p style="margin:0 0 12px;padding:10px 12px;background:#fff7e6;border-left:4px solid #d97706;color:#333;">
      Do <strong>not</strong> fix placement in Traxia by editing the title. Intake dropdowns are the source of truth.
    </p>

    <h2 style="font-size:15px;margin:20px 0 8px;color:#0f2744;">The three Intake fields</h2>
    ${intakeTaxonomyFieldsMockHtml()}
    ${imageBlock}

    <h2 style="font-size:15px;margin:24px 0 8px;color:#0f2744;">Details</h2>
    <table role="presentation" cellpadding="0" cellspacing="0" style="border-collapse:collapse;font-size:14px;">
      <tr><td style="padding:4px 12px 4px 0;color:#555;">Product</td><td style="padding:4px 0;">${escapeHtml(productTitle)}</td></tr>
      <tr><td style="padding:4px 12px 4px 0;color:#555;">Store product ID</td><td style="padding:4px 0;">${escapeHtml(shopifyProductId)}</td></tr>
      <tr><td style="padding:4px 12px 4px 0;color:#555;">Used to be on</td><td style="padding:4px 0;">${escapeHtml(prevLabel)}</td></tr>
      <tr><td style="padding:4px 12px 4px 0;color:#555;">Moved to</td><td style="padding:4px 0;">${escapeHtml(detectedLabel)}</td></tr>
      <tr><td style="padding:4px 12px 4px 0;color:#555;">Webflow ID removed</td><td style="padding:4px 0;">${escapeHtml(removedId)}</td></tr>
    </table>
  </div>
</body>
</html>`.trim();

  return {
    subject: WRONG_SITE_EMAIL_SUBJECT,
    text,
    html,
    attachments: attachment ? [attachment] : [],
  };
}
