/**
 * Branded local delivery document for the customer to sign.
 * Local Arizona delivery only (not pickup — customer is not on-site for pickup).
 * Attached on internal emails. Prefer one page; overflow items continue on page 2.
 */

import fs from "fs";
import path from "path";
import { fileURLToPath } from "url";
import PDFDocument from "pdfkit";
import { sanitizeFilenamePart } from "./consignmentFilenames.js";
import { accessAnswerRows } from "./freightQuotePdf.js";
import {
  customerAssemblyTimeLines,
  LOST_FOUND_PHONE,
  CRUZ_PRO_LINE_NAME,
  CRUZ_PRO_LINE_PHONE,
  isCruzProLineSelected,
  isLocalThreePersonJob,
  isLocalOversizeConfirmItem,
  LOCAL_AZ_BASE_PRICE,
  LOCAL_AZ_THREE_PERSON_HOURLY,
} from "./freightPalletize.js";
import { customerFacingTitle } from "./listingTitleDisplay.js";
import { loadSignPdfThumbs } from "./freightSignPdfImages.js";

const NAVY = "#07127c";
const MUTED = "#555555";
const INK = "#111111";
const RED = "#9c2f2f";
const BORDER = "#d4cfc3";
const MARGIN = 22;
const CONTENT_WIDTH = 568;
const FIELD_ROW = 28;
/** Max item thumbnails on a 3-person sign PDF (one tidy row). */
const MAX_THUMBS = 5;
const THUMB_GAP = 10;
const THUMB_MIN = 90;
const THUMB_MAX = 130;
const THUMB_LABEL_SIZE = 6.5;
const THUMB_LABEL_H = THUMB_LABEL_SIZE + 3;
const THUMB_TOP_GAP = 6;

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const BRAND_DIR = path.join(__dirname, "..", "public", "brand");

function money(n) {
  const num = Number(n);
  if (!Number.isFinite(num)) return String(n ?? "—");
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 0,
  }).format(num);
}

function dims(w, d, h) {
  const ww = Number(w);
  const dd = Number(d);
  const hh = Number(h);
  if (
    !Number.isFinite(ww) ||
    !Number.isFinite(dd) ||
    !Number.isFinite(hh) ||
    ww <= 0 ||
    dd <= 0 ||
    hh <= 0
  ) {
    return "Unknown";
  }
  return `${ww}"×${dd}"×${hh}"`;
}

function preferredScheduleText(text) {
  return String(text || "")
    .replace(/\r\n/g, "\n")
    .replace(/[^\S\n]+/g, " ")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
}

function formatPhone(raw) {
  const digits = String(raw || "").replace(/\D/g, "");
  if (digits.length === 11 && digits.startsWith("1")) {
    return `(${digits.slice(1, 4)}) ${digits.slice(4, 7)}-${digits.slice(7)}`;
  }
  if (digits.length === 10) {
    return `(${digits.slice(0, 3)}) ${digits.slice(3, 6)}-${digits.slice(6)}`;
  }
  return String(raw || "").trim() || "—";
}

function readBrand(filename) {
  try {
    const p = path.join(BRAND_DIR, filename);
    if (!fs.existsSync(p)) return null;
    return fs.readFileSync(p);
  } catch {
    return null;
  }
}

/**
 * Printable form field: value sits above the rule; label sits below.
 * @param {{ valueSize?: number, labelSize?: number, valuePad?: number, boldLabel?: boolean }} [opts]
 */
function drawLineField(doc, label, x, y, width, value = "", opts = {}) {
  const valueSize = opts.valueSize ?? 12;
  const labelSize = opts.labelSize ?? 8;
  const labelGap = opts.labelGap ?? 3;
  const boldLabel = opts.boldLabel !== false;
  const valueText = value == null ? "" : String(value).trim();
  // Value sits above the rule; label below. Pad must clear glyphs (incl. descenders
  // like "y" in Royer) so the prefilled name never stamps over its label.
  const valuePad = Math.max(
    opts.valuePad ?? 15,
    valueText ? valueSize + 8 : opts.valuePad ?? 15
  );
  if (valueText) {
    doc.font("Helvetica-Bold").fontSize(valueSize).fillColor(INK).text(valueText, x, y, {
      width,
      lineBreak: false,
      ellipsis: true,
    });
  }
  const lineY = y + valuePad;
  doc
    .moveTo(x, lineY)
    .lineTo(x + width, lineY)
    .strokeColor(BORDER)
    .lineWidth(1.15)
    .stroke();
  const labelY = lineY + labelGap;
  doc
    .font(boldLabel ? "Helvetica-Bold" : "Helvetica")
    .fontSize(labelSize)
    .fillColor(boldLabel ? INK : MUTED)
    .text(String(label || ""), x, labelY, {
      width,
      lineBreak: false,
    });
  // Trailing pad must clear real glyph bbox (search/render taller than fontSize),
  // so the next row's value never kisses this label.
  return labelY + labelSize + 10;
}

/**
 * Left column is the delivery company. Right column is the confirmed rate.
 * "$95/hr" sits just above the CONFIRMED RATE label. The underline under
 * that label stays blank (write-in line).
 * The delivery-only note stays in the left column, under the company
 * name, so it cannot share a line with DELIVERY COMPANY or cover the name.
 * @returns {number} y below the panel
 */
function drawCompanyRatePanel(doc, y, access, { rateText = "$95/hr", threePerson = false } = {}) {
  const selected = isCruzProLineSelected(access);
  const baseNote = `(${rateText}) is for delivery only. Additional "tasks" will be an additional charge.`;
  // 3-person jobs are quoted at the 3-person rate; say so (final may drop to base rate).
  const note =
    threePerson && rateText !== `$${LOCAL_AZ_BASE_PRICE}/hr`
      ? `${baseNote} Final may be lower (~$${LOCAL_AZ_BASE_PRICE}/hr) if two people are enough.`
      : baseNote;
  const colGap = 22;
  const colW = (CONTENT_WIDTH - colGap) / 2;
  const leftX = MARGIN + 10;
  const rightX = MARGIN + colW + colGap;
  const fieldW = colW - 20;
  const padTop = 8;
  const labelSize = 9;
  const nameLine = 15;
  const names = selected ? [CRUZ_PRO_LINE_NAME, CRUZ_PRO_LINE_PHONE] : [];

  doc.font("Helvetica").fontSize(8);
  const noteH = doc.heightOfString(note, { width: fieldW, lineGap: 1 });
  const namesH = names.length ? names.length * nameLine : 18;
  const panelH = padTop + labelSize + 4 + namesH + 10 + noteH + 8;

  doc.roundedRect(MARGIN, y, CONTENT_WIDTH, panelH, 4).lineWidth(1.1).strokeColor(BORDER).stroke();

  const labelY = y + padTop;
  doc.font("Helvetica-Bold").fontSize(labelSize).fillColor(INK);
  doc.text("DELIVERY COMPANY", leftX, labelY, { width: fieldW, lineBreak: false });
  // Right column only. Leave the left column (Cruz Pro Line) where it is.
  const rateSize = 12;
  doc.font("Helvetica-Bold").fontSize(rateSize).fillColor(INK).text(rateText, rightX, labelY, {
    width: fieldW,
    lineBreak: false,
  });
  const confirmedLabelY = labelY + rateSize + 3;
  doc.font("Helvetica-Bold").fontSize(labelSize).fillColor(INK).text("CONFIRMED RATE", rightX, confirmedLabelY, {
    width: fieldW,
    lineBreak: false,
  });

  let cursor = labelY + labelSize + 4;
  if (names.length) {
    doc.font("Helvetica-Bold").fontSize(12).fillColor(INK);
    for (const line of names) {
      doc.text(line, leftX, cursor, { width: fieldW, lineBreak: false });
      cursor += nameLine;
    }
  } else {
    const ruleY = cursor + 12;
    doc.save();
    doc.strokeColor(BORDER).lineWidth(1.15);
    doc.moveTo(leftX, ruleY).lineTo(leftX + fieldW, ruleY).stroke();
    doc.restore();
    cursor = ruleY + 4;
  }

  const rateRuleY = confirmedLabelY + labelSize + 4;
  doc.save();
  doc.strokeColor(BORDER).lineWidth(1.15);
  doc.moveTo(rightX, rateRuleY).lineTo(rightX + fieldW, rateRuleY).stroke();
  doc.restore();

  const noteY = cursor + 8;
  doc.font("Helvetica").fontSize(8).fillColor(MUTED).text(note, leftX, noteY, {
    width: fieldW,
    lineGap: 1,
  });

  return y + panelH + 8;
}

/**
 * One ACCESS label+value cell. Values wrap within the column and return the
 * height used so the next row / preferred-days block can shift down.
 */
function drawAccessCell(doc, label, value, x, y, labelW, valW) {
  const labelText = String(label || "");
  const valueText = String(value ?? "");
  const fontSize = 9;
  const lineGap = 1;
  doc.font("Helvetica").fontSize(fontSize);
  const labelH = doc.heightOfString(labelText, { width: labelW, lineGap });
  doc.font("Helvetica-Bold").fontSize(fontSize);
  const valueH = doc.heightOfString(valueText, { width: valW, lineGap });
  const h = Math.max(11, labelH, valueH);

  doc.font("Helvetica").fontSize(fontSize).fillColor(MUTED).text(labelText, x, y, {
    width: labelW,
    lineGap,
  });
  doc.font("Helvetica-Bold").fontSize(fontSize).fillColor(INK).text(valueText, x + labelW, y, {
    width: valW,
    lineGap,
  });
  return h;
}

/**
 * ACCESS (YES ANSWERS) grid. Long values (e.g. disassembly timing) wrap in
 * place and push later rows / preferred days down — never stamp over them.
 * Oversized values take a full-width row so wrapping stays readable.
 * @returns {number} y below the section
 */
function drawAccessYesSection(doc, y, accessRows, colW) {
  if (!accessRows.length) return y;

  doc.font("Helvetica-Bold").fontSize(10).fillColor(NAVY).text("ACCESS (YES ANSWERS)", MARGIN, y);
  y = doc.y + 2;
  doc.moveTo(MARGIN, y).lineTo(MARGIN + CONTENT_WIDTH, y).strokeColor(NAVY).lineWidth(1).stroke();
  y += 5;

  const accessLabelW = 118;
  const colGap = 14;
  const halfValW = colW - accessLabelW;
  const fullValW = CONTENT_WIDTH - accessLabelW;
  const fontSize = 9;
  const lineGap = 1;

  const needsFullWidth = (value) => {
    const valueText = String(value ?? "");
    if (!valueText) return false;
    doc.font("Helvetica-Bold").fontSize(fontSize);
    return doc.heightOfString(valueText, { width: halfValW, lineGap }) > fontSize + lineGap + 2;
  };

  const fullWidth = [];
  const compact = [];
  for (const row of accessRows) {
    if (needsFullWidth(row[1])) fullWidth.push(row);
    else compact.push(row);
  }

  // Compact two-column rows first (short Yes answers).
  const mid = Math.ceil(compact.length / 2);
  const left = compact.slice(0, mid);
  const right = compact.slice(mid);
  const rowCount = Math.max(left.length, right.length);
  for (let i = 0; i < rowCount; i++) {
    const L = left[i];
    const R = right[i];
    let rowH = 0;
    if (L) {
      rowH = Math.max(rowH, drawAccessCell(doc, L[0], L[1], MARGIN, y, accessLabelW, halfValW));
    }
    if (R) {
      rowH = Math.max(
        rowH,
        drawAccessCell(doc, R[0], R[1], MARGIN + colW + colGap, y, accessLabelW, halfValW)
      );
    }
    y += Math.max(11, rowH) + 2;
  }

  // Long strings (disassembly timing, notes) get a full-width wrapped row.
  for (const [label, value] of fullWidth) {
    const h = drawAccessCell(doc, label, value, MARGIN, y, accessLabelW, fullValW);
    y += Math.max(11, h) + 3;
  }

  return y + 2;
}

/**
 * Preferred days in their own box at full natural height — never squeeze/ellipsis
 * multi-window customer text into leftover space above a pinned signature block.
 * Items / IMPORTANT shift down (or to page 2) instead.
 * @returns {number} y for the next section
 */
function drawPreferredDaysField(doc, y, text) {
  doc.font("Helvetica-Bold").fontSize(8).fillColor(RED).text("CUSTOMER PREFERRED DAYS / WINDOW", MARGIN, y, {
    width: CONTENT_WIDTH,
  });
  const boxY = doc.y + 3;
  const innerW = CONTENT_WIDTH - 16;
  doc.font("Helvetica-Bold").fontSize(11);
  const naturalH = doc.heightOfString(text, { width: innerW, lineGap: 2 });
  const boxH = Math.max(28, naturalH + 12);
  doc.roundedRect(MARGIN, boxY, CONTENT_WIDTH, boxH, 3).lineWidth(1.1).strokeColor(RED).stroke();
  doc
    .font("Helvetica-Bold")
    .fontSize(11)
    .fillColor(RED)
    .text(text, MARGIN + 8, boxY + 6, {
      width: innerW,
      lineGap: 2,
    });
  return boxY + boxH + 10;
}

/** Clean navy box-truck icon (generic — not Cruz / CPL branded). */
function drawDeliveryTruckIcon(doc, x, y, w, h) {
  const scale = Math.min(w / 120, h / 64);
  const ox = x + (w - 120 * scale) / 2;
  const oy = y + (h - 64 * scale) / 2;
  const s = (n) => n * scale;
  const px = (n) => ox + s(n);
  const py = (n) => oy + s(n);

  doc.save();
  // Soft plate behind icon
  doc.roundedRect(x, y, w, h, 6).fill("#f7f4ee");

  // Cargo box
  doc
    .roundedRect(px(8), py(10), s(70), s(34), 2)
    .fill(NAVY);
  // Cab
  doc
    .path(
      `M ${px(78)} ${py(18)} L ${px(104)} ${py(18)} L ${px(112)} ${py(30)} L ${px(112)} ${py(44)} L ${px(78)} ${py(44)} Z`
    )
    .fill(NAVY);
  // Cab window
  doc
    .path(`M ${px(84)} ${py(22)} L ${px(100)} ${py(22)} L ${px(105)} ${py(30)} L ${px(84)} ${py(30)} Z`)
    .fill("#dce3f5");
  // Bumper / lower rail
  doc.rect(px(8), py(42), s(104), s(3)).fill("#0a0f3a");
  // Wheels
  doc.circle(px(28), py(50), s(7)).fill("#222");
  doc.circle(px(28), py(50), s(3)).fill("#bbb");
  doc.circle(px(92), py(50), s(7)).fill("#222");
  doc.circle(px(92), py(50), s(3)).fill("#bbb");
  // Accent stripe on box
  doc.rect(px(14), py(24), s(58), s(3)).fill("#c9a227");
  doc.restore();
}

export function buildLocalSignPdfFilename(submission = {}, ctx = {}) {
  const name = sanitizeFilenamePart(submission.customer_name || "Customer", "Customer");
  const stamp = String(ctx.requestId || new Date().toISOString().slice(0, 10))
    .replace(/[^a-zA-Z0-9._-]/g, "-")
    .slice(0, 40);
  return `${name}_Local-Delivery_Document_${stamp}.pdf`;
}

/**
 * Local delivery document for customer signature (not pickup / nationwide).
 * @returns {Promise<Buffer|null>}
 */
export async function generateLocalSignPdf(submission, ctx = {}) {
  if (submission.delivery_path !== "local_az") return null;

  const {
    requestId = "",
    submittedAt = "",
    route = null,
    localEstimate = null,
  } = ctx;

  const addr =
    submission.delivery_address?.full ||
    [submission.street, submission.unit, submission.city, submission.state, submission.zip]
      .filter(Boolean)
      .join(", ");

  const estimate =
    localEstimate?.estimated_price != null ? money(localEstimate.estimated_price) : "TBD";
  const oneWay = route?.drive_minutes ?? localEstimate?.drive_minutes ?? null;
  const roundTrip = oneWay != null ? Number(oneWay) * 2 : null;
  const miles = route?.distance_miles ?? localEstimate?.distance_miles ?? null;
  const gate =
    submission.access?.gate_code_or_instructions ||
    (submission.access?.gated_access ? "Yes (code TBD)" : "—");

  // Only show access answers that are Yes / affirmative (skip all Nos).
  const accessRows = accessAnswerRows(submission.access || {}, {
    isPickup: false,
    includeLiftgate: false,
  }).filter(([, v]) => {
    const s = String(v || "").trim();
    if (!s || s === "—" || s === "-") return false;
    if (/^no$/i.test(s)) return false;
    if (/^not sure$/i.test(s)) return false;
    return true;
  });
  const items = submission.items || [];

  // Center header uses the LOST + FOUND wordmark (not the circular seal).
  const logoBuf =
    readBrand("logo-wordmark.png") ||
    readBrand("logo-rectangular.png") ||
    readBrand("seal.png") ||
    readBrand("logo-seal-card.png");
  const deliverySceneBuf = readBrand("delivery-scene.png");
  const storeBuf =
    readBrand("showroom-exterior-sign.png") ||
    readBrand("showroom-exterior-v2.png") ||
    readBrand("showroom-exterior.png");

  const assemblyMinsAmt = Number(localEstimate?.assembly_extra_minutes) || 0;
  const assemblyLines = customerAssemblyTimeLines(assemblyMinsAmt);

  // 3-person job: same flag as the internal email "Confirm crew size" callout.
  const threePerson = isLocalThreePersonJob(localEstimate, submission.access);
  // Presentation only — show the rate the quote actually used (never change pricing math).
  const quotedHourly = Number(localEstimate?.hourly_rate);
  const rateNum = threePerson
    ? Number.isFinite(quotedHourly) && quotedHourly > 0
      ? quotedHourly
      : LOCAL_AZ_THREE_PERSON_HOURLY
    : LOCAL_AZ_BASE_PRICE;
  const rateText = `$${rateNum}/hr`;
  const estimateLine = `Local Arizona delivery  ·  Estimate ${estimate}  ·  (${rateText})`;
  const crewNote = threePerson ? "Quoted for 3-person job" : "";

  // Item thumbnails (3-person jobs only). Large / driving items first, capped; failures
  // are omitted silently and never block the PDF beyond the loader's deadline.
  let thumbs = [];
  if (threePerson) {
    const ranked = items
      .filter((it) => it && String(it.image_url || "").trim())
      .map((it, idx) => ({ it, idx }))
      .sort((a, b) => {
        const ao = isLocalOversizeConfirmItem(a.it) ? 1 : 0;
        const bo = isLocalOversizeConfirmItem(b.it) ? 1 : 0;
        if (ao !== bo) return bo - ao;
        const aw = Number(a.it.weight) || 0;
        const bw = Number(b.it.weight) || 0;
        return bw - aw || a.idx - b.idx;
      })
      .slice(0, MAX_THUMBS)
      .map((r) => r.it);
    try {
      thumbs = await loadSignPdfThumbs(ranked, {
        fetchImpl: ctx.imageFetch,
        timeoutMs: ctx.imageTimeoutMs,
      });
    } catch {
      thumbs = [];
    }
  }

  return new Promise((resolve, reject) => {
    const doc = new PDFDocument({
      size: "LETTER",
      autoFirstPage: true,
      bufferPages: false,
      margins: { top: MARGIN, bottom: MARGIN, left: MARGIN, right: MARGIN },
      info: {
        Title: `Local delivery document — ${estimate}`,
        Author: "Lost & Found Resale Interiors",
      },
    });
    const chunks = [];
    doc.on("data", (c) => chunks.push(c));
    doc.on("end", () => resolve(Buffer.concat(chunks)));
    doc.on("error", reject);

    let y = MARGIN;

    // Header: delivery scene (left) · LF wordmark (center) · showroom (right)
    const headerH = 48;
    const logoW = 168;
    const logoH = 48;
    const sceneW = 118;
    const sceneH = 52;
    const storeW = 90;
    const storeH = 52;
    const headerMidY = y + headerH / 2;

    if (deliverySceneBuf) {
      try {
        doc.image(deliverySceneBuf, MARGIN, headerMidY - sceneH / 2, {
          width: sceneW,
          height: sceneH,
          fit: [sceneW, sceneH],
          align: "center",
          valign: "center",
        });
      } catch {
        drawDeliveryTruckIcon(doc, MARGIN, headerMidY - sceneH / 2, sceneW, sceneH);
      }
    } else {
      drawDeliveryTruckIcon(doc, MARGIN, headerMidY - sceneH / 2, sceneW, sceneH);
    }

    const logoX = MARGIN + (CONTENT_WIDTH - logoW) / 2;
    if (logoBuf) {
      try {
        doc.image(logoBuf, logoX, headerMidY - logoH / 2, {
          width: logoW,
          height: logoH,
          fit: [logoW, logoH],
          align: "center",
          valign: "center",
        });
      } catch {
        doc
          .font("Helvetica-Bold")
          .fontSize(11)
          .fillColor(NAVY)
          .text("LOST + FOUND", logoX, headerMidY - 6, { width: logoW, align: "center" });
      }
    } else {
      doc
        .font("Helvetica-Bold")
        .fontSize(11)
        .fillColor(NAVY)
        .text("LOST + FOUND", logoX, headerMidY - 6, { width: logoW, align: "center" });
    }

    if (storeBuf) {
      try {
        doc.image(storeBuf, MARGIN + CONTENT_WIDTH - storeW, headerMidY - storeH / 2, {
          width: storeW,
          height: storeH,
          fit: [storeW, storeH],
          align: "center",
          valign: "center",
        });
      } catch {
        /* ignore */
      }
    }
    y += headerH + 2;
    doc
      .moveTo(MARGIN, y)
      .lineTo(MARGIN + CONTENT_WIDTH, y)
      .strokeColor(NAVY)
      .lineWidth(1.25)
      .stroke();
    y += 4;

    doc
      .font("Helvetica-Bold")
      .fontSize(12)
      .fillColor(NAVY)
      .text("PRELIMINARY DELIVERY ESTIMATE — SIGN", MARGIN, y, {
        width: CONTENT_WIDTH,
        align: "center",
      });
    y = doc.y + 2;
    doc
      .font("Helvetica")
      .fontSize(7.5)
      .fillColor(RED)
      .text(
        "This is a preliminary estimate from our online tool. Pricing may change based on access, stairs, crew needs, item size, drive time, and day-of conditions. Confirm exact pricing before scheduling.",
        MARGIN,
        y,
        { width: CONTENT_WIDTH, align: "center", lineGap: 0.4 }
      );
    y = doc.y + 4;

    // Estimate strip. The 3-person note sits right-aligned on the estimate line when it
    // fits (measured); otherwise it wraps to its own line and the strip grows.
    const stripInnerW = CONTENT_WIDTH - 20;
    let noteOnOwnLine = false;
    let noteSize = 9.5;
    if (crewNote) {
      doc.font("Helvetica-Bold").fontSize(12);
      const estW = doc.widthOfString(estimateLine);
      doc.font("Helvetica-Bold").fontSize(noteSize);
      const noteW = doc.widthOfString(crewNote);
      noteOnOwnLine = estW + 14 + noteW > stripInnerW;
    }
    const baseStripH = assemblyLines ? 44 : 28;
    const noteLineExtra = noteOnOwnLine ? 13 : 0;
    const stripH = baseStripH + noteLineExtra;
    doc.roundedRect(MARGIN, y, CONTENT_WIDTH, stripH, 4).fill("#f4f1ea");
    doc
      .font("Helvetica-Bold")
      .fontSize(12)
      .fillColor(NAVY)
      .text(estimateLine, MARGIN + 10, y + 6, {
        width: stripInnerW,
        lineBreak: false,
      });
    if (crewNote) {
      doc.font("Helvetica-Bold").fontSize(noteSize).fillColor(RED);
      if (noteOnOwnLine) {
        doc.text(crewNote, MARGIN + 10, y + 21, { width: stripInnerW, lineBreak: false });
      } else {
        // Baseline-align with the 12pt estimate line (smaller font sits ~1.5pt lower).
        doc.text(crewNote, MARGIN + 10, y + 7.5, {
          width: stripInnerW,
          align: "right",
          lineBreak: false,
        });
      }
    }
    if (assemblyLines) {
      doc
        .font("Helvetica")
        .fontSize(8)
        .fillColor(MUTED)
        .text(
          `${assemblyLines.extraTitle} | ${assemblyLines.extraLabel}`,
          MARGIN + 10,
          y + 20 + noteLineExtra,
          { width: stripInnerW, lineBreak: false }
        );
      doc
        .font("Helvetica-Bold")
        .fontSize(8.5)
        .fillColor(NAVY)
        .text(
          `${assemblyLines.totalTitle} | ${assemblyLines.totalLabel}`,
          MARGIN + 10,
          y + 31 + noteLineExtra,
          { width: stripInnerW, lineBreak: false }
        );
    }
    y += stripH + 8;

    y = drawCompanyRatePanel(doc, y, submission.access, { rateText, threePerson });

    // Customer + logistics — advance y from drawLineField's return height so
    // long values (email/address) never stamp over the next row's labels.
    const colW = (CONTENT_WIDTH - 18) / 2;
    const infoOpts = { valueSize: 11, labelSize: 7.5, valuePad: 12, boldLabel: true };
    const afterName = drawLineField(
      doc,
      "NAME",
      MARGIN,
      y,
      colW,
      submission.customer_name || "",
      infoOpts
    );
    const afterPhone = drawLineField(
      doc,
      "PHONE",
      MARGIN + colW + 18,
      y,
      colW,
      formatPhone(submission.customer_phone),
      infoOpts
    );
    y = Math.max(afterName, afterPhone);
    y = drawLineField(doc, "EMAIL", MARGIN, y, CONTENT_WIDTH, submission.customer_email || "", infoOpts);
    y = drawLineField(doc, "DELIVERY ADDRESS", MARGIN, y, CONTENT_WIDTH, addr, infoOpts);
    const driveText =
      oneWay != null
        ? `${oneWay} min one way / ${roundTrip} min RT${miles != null ? ` · ${miles} mi` : ""}`
        : miles != null
          ? `${miles} mi`
          : "";
    const afterGate = drawLineField(
      doc,
      "GATE CODE / ACCESS",
      MARGIN,
      y,
      colW,
      gate === "—" ? "" : gate,
      infoOpts
    );
    const afterDrive = drawLineField(
      doc,
      "DRIVE / DISTANCE",
      MARGIN + colW + 18,
      y,
      colW,
      driveText,
      infoOpts
    );
    // Blank lines are for the driver team after they confirm — not the customer's request.
    y = Math.max(afterGate, afterDrive) + 4;
    const scheduleOpts = { valueSize: 12, labelSize: 7, valuePad: 16, boldLabel: true };
    const afterDate = drawLineField(
      doc,
      "DRIVER TEAM CONFIRMED DATE",
      MARGIN,
      y,
      colW,
      "",
      scheduleOpts
    );
    const afterWindow = drawLineField(
      doc,
      "DRIVER TEAM CONFIRMED TIME WINDOW",
      MARGIN + colW + 18,
      y,
      colW,
      "",
      scheduleOpts
    );
    y = Math.max(afterDate, afterWindow) + 6;

    // Access answers — Yes answers only (section omitted when none).
    // Long values wrap and advance y so preferred days / items never get stamped over.
    y = drawAccessYesSection(doc, y, accessRows, colW);

    // Fit preferred days + items first, then place IMPORTANT + signatures below.
    // Prefer one page via smaller type / tighter item rows; if still overflowing,
    // move the legal + signature block to page 2 (never overlap).
    const pageBottom = doc.page.height - MARGIN;
    const footerBand = 14;
    const usableBottom = pageBottom - footerBand;
    let bodySize = 8;
    const bodyGap = 0.55;
    const dw = CONTENT_WIDTH - 16;
    const dx = MARGIN + 8;
    const discPlainLead =
      "Preliminary estimate only — final price must be confirmed and may change based on access, stairs, item size/weight, and conditions on the day of service. Third-party movers (e.g. Cruz Pro Line) are paid directly (cash, check, or Zelle). Full furniture installation, ";
    const discBoldMid = "electrical, plumbing, gas, wall anchoring, and any utility or fixture work";
    const discPlainTail =
      " are NOT included and are NOT the responsibility or liability of Lost & Found. By signing, customer agrees to pay all fees and understands this is not a final locked rate.";
    // Signature fields: value above rule, label below — roomy enough that prefilled
    // names (descenders) never crowd the label under the line.
    const sigOpts = { valueSize: 10.5, labelSize: 7, valuePad: 20, labelGap: 5, boldLabel: true };
    const sigRowH =
      Math.max(sigOpts.valuePad, sigOpts.valueSize + 8) +
      (sigOpts.labelGap ?? 3) +
      sigOpts.labelSize +
      10;
    const agreeGap = 12;
    const afterAgreeGap = 12;
    const betweenSigRows = 14;
    const agreeTextH = 11;
    const fieldsH = sigRowH + betweenSigRows + sigRowH;
    const agreeBlockH = agreeTextH + afterAgreeGap;
    const measureDiscBoxH = (size) => {
      doc.font("Helvetica").fontSize(size);
      const discBodyH = doc.heightOfString(discPlainLead + discBoldMid + discPlainTail, {
        width: dw,
        lineGap: bodyGap,
      });
      // title pad + title + gap + body + bottom pad
      return Math.max(50, 6 + 10 + 4 + discBodyH + 8);
    };
    const measureBottomStack = (size) => {
      const boxH = measureDiscBoxH(size);
      return { discBoxH: boxH, bottomStackH: boxH + agreeGap + agreeBlockH + fieldsH + 6 };
    };
    let { discBoxH, bottomStackH } = measureBottomStack(bodySize);
    let idealDisclosureTop = usableBottom - bottomStackH;

    // Preferred windows first at full height — do not clamp to idealDisclosureTop
    // (that leftover-room squeeze was truncating multi-window text to one token).
    const preferredDaysWindows = preferredScheduleText(submission.access?.preferred_days_windows);
    if (preferredDaysWindows) {
      y = drawPreferredDaysField(doc, y, preferredDaysWindows);
    } else {
      y += 2;
    }
    // Recompute ideal disclosure top after preferred box consumed vertical space.
    ({ discBoxH, bottomStackH } = measureBottomStack(bodySize));
    idealDisclosureTop = usableBottom - bottomStackH;

    const qtyColW = 36;
    const textWidth = CONTENT_WIDTH - qtyColW - 4;
    const itemsHeaderH = 28;
    const itemCount = Math.max(items.length, 1);
    // Only use space actually available above the legal block — never invent extra height.
    const availableForRows = Math.max(0, idealDisclosureTop - 8 - y - itemsHeaderH);
    const rowH = Math.min(15, Math.max(9, Math.floor(availableForRows / itemCount) || 9));
    const itemFont = rowH >= 14 ? 10.5 : rowH >= 12 ? 9.5 : 8.5;

    const itemsTitleY = y;
    doc.font("Helvetica-Bold").fontSize(10).fillColor(NAVY).text("ITEMS", MARGIN, itemsTitleY, {
      width: CONTENT_WIDTH,
    });
    const itemsRuleY = itemsTitleY + 13;
    doc.moveTo(MARGIN, itemsRuleY).lineTo(MARGIN + CONTENT_WIDTH, itemsRuleY).strokeColor(NAVY).lineWidth(1.1).stroke();
    const itemsColY = itemsRuleY + 4;
    doc.font("Helvetica-Bold").fontSize(8).fillColor(MUTED).text("QTY", MARGIN, itemsColY, {
      width: qtyColW,
    });
    doc
      .font("Helvetica-Bold")
      .fontSize(8)
      .fillColor(MUTED)
      .text("DESCRIPTION / ITEMS FROM LOST + FOUND", MARGIN + qtyColW, itemsColY, {
        width: textWidth,
      });
    let itemsY = itemsColY + 11;

    const itemRows = items.length
      ? items
      : [{ title: "No items listed", quantity: "", width: null, depth: null, height: null, weight: null }];
    for (const row of itemRows) {
      const qty = row.quantity === "" ? "" : String(Math.max(1, Number(row.quantity) || 1));
      const title = row.quantity === "" ? "No items listed" : customerFacingTitle(row, "Item");
      const weightBit =
        row.quantity === ""
          ? ""
          : row.weight != null && Number(row.weight) > 0
            ? `${row.weight} lb`
            : "";
      const meta =
        row.quantity === ""
          ? ""
          : [dims(row.width, row.depth, row.height), weightBit].filter(Boolean).join("  ·  ");
      const desc = meta ? `${title}  ·  ${meta}` : title;
      doc.font("Helvetica-Bold").fontSize(itemFont).fillColor(INK).text(qty, MARGIN, itemsY, {
        width: qtyColW,
        lineBreak: false,
        ellipsis: true,
      });
      doc.font("Helvetica-Bold").fontSize(itemFont).fillColor(INK).text(desc, MARGIN + qtyColW, itemsY, {
        width: textWidth,
        height: rowH,
        lineBreak: false,
        ellipsis: true,
      });
      itemsY += rowH;
    }

    // 3-person jobs: product thumbnails right below the items list so the driver team can
    // see what they are moving. Only images that actually loaded get a frame. Height is
    // measured; the legal block below flows from the returned y (never a fixed Y).
    if (thumbs.length) {
      const n = thumbs.length;
      const labelLines = 2;
      const labelBlockH = THUMB_LABEL_SIZE * 1.2 * labelLines + 2;
      const widthCap = Math.max(THUMB_MIN, Math.floor((CONTENT_WIDTH - (n - 1) * THUMB_GAP) / n));
      // Room on this page above the footer band (hard limit) vs. above where the legal
      // block would ideally start (preferred, keeps IMPORTANT + signatures on this page).
      const availPage = usableBottom - (itemsY + THUMB_TOP_GAP) - labelBlockH - 2;
      const availIdeal = idealDisclosureTop - 14 - (itemsY + THUMB_TOP_GAP) - labelBlockH - 2;
      // If the legal block cannot fit on this page even without thumbs, it goes to
      // page 2 anyway — so use the free space under the items for bigger photos.
      const legalFitsWithoutThumbs =
        itemsY + 14 + measureBottomStack(6.5).bottomStackH <= usableBottom;
      const budget = availIdeal >= THUMB_MIN || legalFitsWithoutThumbs ? availIdeal : availPage;
      let size = Math.max(THUMB_MIN, Math.min(THUMB_MAX, Math.floor(budget), widthCap));
      let ty = itemsY + THUMB_TOP_GAP;
      if (size > availPage) {
        // Not even the minimum size fits on this page — continue on page 2 (labelled).
        doc.addPage();
        size = Math.min(THUMB_MAX, widthCap);
        doc.font("Helvetica-Bold").fontSize(10).fillColor(NAVY).text("ITEM PHOTO(S)", MARGIN, MARGIN + 4, {
          width: CONTENT_WIDTH,
        });
        const ruleY = doc.y + 2;
        doc.moveTo(MARGIN, ruleY).lineTo(MARGIN + CONTENT_WIDTH, ruleY).strokeColor(NAVY).lineWidth(1.1).stroke();
        ty = ruleY + 6;
      }
      const cols = Math.max(1, Math.floor((CONTENT_WIDTH + THUMB_GAP) / (size + THUMB_GAP)));
      for (let i = 0; i < n; i += cols) {
        const rowThumbs = thumbs.slice(i, i + cols);
        let rowLabelH = 0;
        rowThumbs.forEach((t, c) => {
          const tx = MARGIN + c * (size + THUMB_GAP);
          doc.roundedRect(tx, ty, size, size, 3).lineWidth(0.9).fillAndStroke("#ffffff", BORDER);
          try {
            doc.image(t.jpeg, tx + 3, ty + 3, {
              fit: [size - 6, size - 6],
              align: "center",
              valign: "center",
            });
          } catch {
            /* undecodable image — leave the white frame only for this tile */
          }
          const cap = customerFacingTitle(t.item, "Item");
          doc.font("Helvetica").fontSize(THUMB_LABEL_SIZE).fillColor(MUTED);
          const capH = Math.min(
            doc.heightOfString(cap, { width: size, align: "center" }),
            THUMB_LABEL_SIZE * 1.2 * labelLines
          );
          doc.text(cap, tx, ty + size + 2, {
            width: size,
            height: capH,
            align: "center",
            ellipsis: true,
          });
          rowLabelH = Math.max(rowLabelH, capH);
        });
        ty += size + 2 + rowLabelH + 6;
      }
      itemsY = ty;
    }
    // IMPORTANT always starts below the last item line (gap), never stamped over items.
    // PDFKit user y grows downward — larger y is lower on the page.
    const minGapAfterItems = 14;
    let disclosureTop = Math.max(itemsY + minGapAfterItems, idealDisclosureTop);
    // Prefer one page: shrink disclosure type and remeasure until it fits.
    while (disclosureTop + bottomStackH > usableBottom && bodySize > 6.5) {
      bodySize -= 0.5;
      ({ discBoxH, bottomStackH } = measureBottomStack(bodySize));
      idealDisclosureTop = usableBottom - bottomStackH;
      disclosureTop = Math.max(itemsY + minGapAfterItems, idealDisclosureTop);
    }
    // Still too tall after shrinking → page 2 for legal + signatures (crowding is worse).
    if (disclosureTop + bottomStackH > usableBottom) {
      doc.addPage();
      disclosureTop = MARGIN + 4;
      bodySize = Math.max(bodySize, 7.5);
      ({ discBoxH, bottomStackH } = measureBottomStack(bodySize));
    }

    const discTitleSize = 9.5;
    doc
      .font("Helvetica-Bold")
      .fontSize(discTitleSize)
      .fillColor(NAVY)
      .text("IMPORTANT — PLEASE READ BEFORE SIGNING", MARGIN + 8, disclosureTop + 6, {
        width: CONTENT_WIDTH - 16,
      });

    const dy = disclosureTop + 6 + discTitleSize + 3;
    // One continuous flowing paragraph (bold only the exclusion list).
    doc.font("Helvetica").fontSize(bodySize).fillColor(INK).text(discPlainLead, dx, dy, {
      width: dw,
      align: "left",
      lineGap: bodyGap,
      continued: true,
    });
    doc.font("Helvetica-Bold").fontSize(bodySize).fillColor(INK).text(discBoldMid, {
      width: dw,
      align: "left",
      lineGap: bodyGap,
      continued: true,
    });
    doc.font("Helvetica").fontSize(bodySize).fillColor(INK).text(discPlainTail, {
      width: dw,
      align: "left",
      lineGap: bodyGap,
    });
    // Box must enclose the wrapped body with padding — never let text bleed past the rect.
    const disclosureBottom = Math.max(doc.y + 8, disclosureTop + discBoxH);
    doc
      .roundedRect(MARGIN, disclosureTop, CONTENT_WIDTH, disclosureBottom - disclosureTop, 4)
      .lineWidth(1)
      .strokeColor(BORDER)
      .stroke();

    // Agreement + signature rows always flow downward from the box — never clamp upward.
    let cursorY = disclosureBottom + agreeGap;
    doc
      .font("Helvetica-Bold")
      .fontSize(9)
      .fillColor(INK)
      .text("Customer agrees to pay all fees and understands price is subject to change", MARGIN, cursorY, {
        width: CONTENT_WIDTH,
        align: "center",
      });
    cursorY = doc.y + afterAgreeGap;

    // If signatures would collide with the footer band, spill to page 2.
    if (cursorY + fieldsH > usableBottom) {
      doc.addPage();
      cursorY = MARGIN + 8;
    }

    const fieldsY = cursorY;
    const sigW = CONTENT_WIDTH * 0.42;
    const nameW = CONTENT_WIDTH * 0.34;
    const dateW = CONTENT_WIDTH - sigW - nameW - 16;
    drawLineField(doc, "CUSTOMER SIGNATURE", MARGIN, fieldsY, sigW, "", sigOpts);
    drawLineField(
      doc,
      "PRINT NAME",
      MARGIN + sigW + 8,
      fieldsY,
      nameW,
      submission.customer_name || "",
      sigOpts
    );
    const afterCustomerRow = drawLineField(
      doc,
      "DATE",
      MARGIN + sigW + nameW + 16,
      fieldsY,
      dateW,
      "",
      sigOpts
    );

    // Blank line for handwriting which L+F employee handled the delivery / form.
    const employeeY = Math.max(afterCustomerRow + betweenSigRows, fieldsY + sigRowH + betweenSigRows);
    const empNameW = CONTENT_WIDTH * 0.62;
    const empDateW = CONTENT_WIDTH - empNameW - 8;
    drawLineField(doc, "L+F EMPLOYEE", MARGIN, employeeY, empNameW, "", sigOpts);
    drawLineField(doc, "DATE", MARGIN + empNameW + 8, employeeY, empDateW, "", sigOpts);

    // Draw footer inside the margin band without PDFKit auto-adding a page.
    const savedBottom = doc.page.margins.bottom;
    doc.page.margins.bottom = 0;
    const footerY = doc.page.height - 18;
    doc
      .font("Helvetica")
      .fontSize(7)
      .fillColor(MUTED)
      .text(
        `Lost & Found Resale Interiors · Scottsdale · ${LOST_FOUND_PHONE} · Print for delivery clipboard`,
        MARGIN,
        footerY,
        { width: CONTENT_WIDTH, align: "center", lineBreak: false }
      );
    doc.page.margins.bottom = savedBottom;

    doc.end();
  });
}
