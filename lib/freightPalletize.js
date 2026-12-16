/**
 * Lost & Found FreightCenter Quote SOP | server-side palletize (never trust browser alone).
 *
 * Listing rules for sets (e.g. "Set of 4" chairs):
 * - Form quantity stays 1 (one listing / one SKU line).
 * - Title/description dims are PER PIECE.
 * - Listing weight is TOTAL for the set.
 * - Pallet plan stacks/layers pieces (SOP nested-stack example for chairs).
 */

import { stripNoLongerAvailableSuffix, listingLooksSold } from "./listingTitleDisplay.js";

export const SHOWROOM_ORIGIN =
  "15530 N Greenway Hayden Loop Ste 100, Scottsdale, AZ 85260";
export const STANDARD_PALLET_W = 48;
export const STANDARD_PALLET_D = 40;
export const PALLET_HEIGHT_IN = 5;
export const PALLET_WEIGHT_LB = 30;
export const FREIGHTCENTER_PHONE = "800-716-7608";
export const LOST_FOUND_PHONE = "480-588-7006";
export const LOST_FOUND_EMAIL = "info@lostandfoundresale.com";
export const CRUZ_PRO_LINE_NAME = "Cruz Pro Line";
export const CRUZ_PRO_LINE_PHONE = "480-376-9485";
export const CRUZ_PRO_LINE_ID = "cruz_pro_line";

/** Only Cruz Pro Line is a selectable partner. Anything else stays blank. */
export function normalizeDeliveryPartner(value) {
  const s = String(value ?? "")
    .trim()
    .toLowerCase()
    .replace(/[\s-]+/g, "_");
  if (s === CRUZ_PRO_LINE_ID || s === "cruzproline") return CRUZ_PRO_LINE_ID;
  return "";
}

export function isCruzProLineSelected(access) {
  return normalizeDeliveryPartner(access?.delivery_partner) === CRUZ_PRO_LINE_ID;
}
export const LOCAL_AZ_BASE_PRICE = 95;
/** Covered by the base $95 | internal calc window for ~$95/hour round-trip. */
export const LOCAL_AZ_BASE_MINUTES = 15;
/** Add to mapped car route time for local truck travel (delivery + pickup). */
export const LOCAL_AZ_TRUCK_DRIVE_PAD_MINUTES = 3;
/** Map car route minutes to local truck one-way drive time. */
export function applyLocalTruckDriveMinutes(driveMinutes) {
  const m = Number(driveMinutes);
  if (!Number.isFinite(m) || m <= 0) return null;
  return Math.max(1, Math.ceil(m) + LOCAL_AZ_TRUCK_DRIVE_PAD_MINUTES);
}

/**
 * Customer-facing total disassembly/reassembly minutes.
 * Form stores minutes *beyond* the included 15; display = 15 + billable extra.
 */
export function assemblyTotalMinutes(billableExtraMinutes) {
  const extra = Math.max(0, Math.floor(Number(billableExtraMinutes) || 0));
  return extra > 0 ? LOCAL_AZ_BASE_MINUTES + extra : 0;
}

/** e.g. "20 Minutes" for customer quotes / PDFs / emails. */
export function formatCustomerAssemblyTimeLabel(billableExtraMinutes) {
  const total = assemblyTotalMinutes(billableExtraMinutes);
  return total > 0 ? `${total} Minutes` : "";
}

/**
 * Crystal-clear customer lines: billable extra + total (first 15 included).
 * Minutes only — never show a dollar amount or “charge applied” wording.
 * @returns {{ extraLabel: string, totalLabel: string, extraMinutes: number, totalMinutes: number, extraTitle: string, totalTitle: string } | null}
 */
export function customerAssemblyTimeLines(billableExtraMinutes) {
  const extra = Math.max(0, Math.floor(Number(billableExtraMinutes) || 0));
  if (extra <= 0) return null;
  const total = LOCAL_AZ_BASE_MINUTES + extra;
  return {
    extraMinutes: extra,
    totalMinutes: total,
    extraLabel: `${extra} Minutes`,
    totalLabel: `${total} Minutes`,
    extraTitle: "Additional Disassembly & Reassembly Time",
    totalTitle: "Total Disassembly & Reassembly Time",
  };
}

/**
 * Local/pickup item assembly questionnaire:
 * - required yes / no / idk (idk treated as no for pricing)
 * - if yes and over 15 min, bill only the extra minutes beyond 15
 * - over 15 also accepts idk (treated as no extra time)
 * - >60 extra minutes flags confirm-with-customer
 */
export function normalizeAssemblyAnswer(raw) {
  const s = String(raw ?? "")
    .trim()
    .toLowerCase();
  if (s === "yes" || s === "true" || s === "1") return "yes";
  if (s === "no" || s === "false" || s === "0") return "no";
  if (
    s === "idk" ||
    s === "i don't know" ||
    s === "i dont know" ||
    s === "dont know" ||
    s === "don't know" ||
    s === "unsure" ||
    s === "not_sure" ||
    s === "unknown"
  ) {
    return "idk";
  }
  return "";
}

export function summarizeLocalAssemblyMinutes(items = []) {
  let billableMinutes = 0;
  let anyRequired = false;
  let confirmOver60 = false;
  const details = [];

  for (const it of Array.isArray(items) ? items : []) {
    const required = normalizeAssemblyAnswer(it.assembly_required ?? it.assemblyRequired);
    if (required !== "yes") {
      if (required === "no" || required === "idk") {
        details.push({
          title: it.title || "Item",
          assembly_required: required,
          over_15: "",
          extra_minutes: 0,
          over_60: false,
        });
      }
      continue;
    }
    anyRequired = true;
    const over15 = normalizeAssemblyAnswer(it.assembly_over_15 ?? it.assemblyOver15);
    if (over15 !== "yes") {
      details.push({
        title: it.title || "Item",
        assembly_required: "yes",
        over_15: over15 || "no",
        extra_minutes: 0,
        over_60: false,
      });
      continue;
    }
    const mins = Math.max(0, Math.floor(Number(it.assembly_extra_minutes ?? it.assemblyExtraMinutes) || 0));
    const over60 = mins > 60;
    if (over60) confirmOver60 = true;
    billableMinutes += mins;
    details.push({
      title: it.title || "Item",
      assembly_required: "yes",
      over_15: "yes",
      extra_minutes: mins,
      over_60: over60,
    });
  }

  return {
    any_required: anyRequired,
    billable_minutes: billableMinutes,
    confirm_over_60: confirmOver60,
    items: details,
  };
}
/** Billable assembly minutes beyond the included 15 at $95/hr (not route drive time). */
export function localAssemblyFeeUsd(billableExtraMinutes = 0) {
  const mins = Math.max(0, Math.floor(Number(billableExtraMinutes) || 0));
  if (mins <= 0) return 0;
  const perMinute = LOCAL_AZ_BASE_PRICE / 60;
  return Math.ceil((mins * perMinute) / 5) * 5;
}
/** Reference rate: $15 per 8 minutes → applied to route drive time beyond base, then round up to $5. */
export const LOCAL_AZ_REF_MINUTES = 8;
export const LOCAL_AZ_REF_PRICE = 15;

/** @deprecated Prefer customerAssemblyTimeLines — minutes only, no fee math. */
export function formatInternalAssemblyFeeDetail(localEstimate = {}) {
  const lines = customerAssemblyTimeLines(localEstimate.assembly_extra_minutes);
  if (!lines) return "";
  return `${lines.extraTitle} ${lines.extraLabel} · ${lines.totalTitle} ${lines.totalLabel}`;
}
/** 1 extra person (3 total) local truck rate. */
export const LOCAL_AZ_THREE_PERSON_HOURLY = 130;
/** Round-trip miles above this → out-of-town callout (still billed at full $95/hr). */
export const LOCAL_AZ_LONG_HAUL_ROUND_TRIP_MILES = 100;
/** @deprecated Long-haul no longer reduces the hourly rate; always use full $95/hr. */
export const LOCAL_AZ_LONG_HAUL_RATE_FACTOR = 1;
/** First flight free; each flight after that adds this fee (local AZ only). */
export const LOCAL_AZ_STAIR_FEE_PER_EXTRA_FLIGHT = 7;
/** Heavy+tall together, or very heavy alone, force the 3-person ($130/hr) estimate. */
export const LOCAL_OVERSIZE_WEIGHT_LB = 299;
export const LOCAL_OVERSIZE_HEIGHT_IN = 72;
/** Alone (any height): this weight or more forces the 3-person ($130/hr) estimate. */
export const LOCAL_OVERSIZE_ALWAYS_WEIGHT_LB = 450;
/** When customer says qty 2+ can flip/stack on one pallet, add ~this many inches per extra piece. */
export const CUSTOMER_FLIP_STACK_ADD_IN = 3;
/** Multi-item handling after the first 2 pieces (local AZ delivery + consignor pickup). */
export const LOCAL_AZ_MULTI_ITEM_FREE_COUNT = 2;
export const LOCAL_AZ_MULTI_ITEM_SMALL_MAX_IN = 24;
export const LOCAL_AZ_MULTI_ITEM_SMALL_ADDER_USD = 5;
export const LOCAL_AZ_MULTI_ITEM_LARGE_ADDER_USD = 10;
/** Large local pieces: +$10 when any side exceeds 60" (local delivery + pickup). */
export const LOCAL_AZ_LARGE_DIM_IN = 60;
export const LOCAL_AZ_LARGE_DIM_ADDER_USD = 10;
/** Heavy local pieces: +$10 when weight exceeds 300 lb (local delivery + pickup). */
export const LOCAL_AZ_HEAVY_WEIGHT_LB = 300;
export const LOCAL_AZ_HEAVY_WEIGHT_ADDER_USD = 10;
/** @deprecated use LOCAL_AZ_MULTI_ITEM_FREE_COUNT */
export const LOCAL_AZ_MULTI_ITEM_START_COUNT = 3;
/** @deprecated use LOCAL_AZ_MULTI_ITEM_LARGE_ADDER_USD */
export const LOCAL_AZ_MULTI_ITEM_BASE_ADDER_USD = 10;
/** @deprecated use LOCAL_AZ_MULTI_ITEM_SMALL_ADDER_USD */
export const LOCAL_AZ_MULTI_ITEM_STEP_ADDER_USD = 5;
/** @deprecated alias | same as LOCAL_AZ_REF_MINUTES */
export const LOCAL_AZ_BLOCK_MINUTES = LOCAL_AZ_REF_MINUTES;
/** @deprecated alias | same as LOCAL_AZ_REF_PRICE */
export const LOCAL_AZ_BLOCK_PRICE = LOCAL_AZ_REF_PRICE;
/** Soft ceiling for legacy item_1..item_N form fields only (JSON item arrays have no low cap). */
export const MAX_FREIGHT_ITEMS = 200;
export const MAX_DIM_IN = 240;
export const MAX_WEIGHT_LB = 5000;
export const MAX_STAIR_FLIGHTS = 20;

const SET_WORD_COUNTS = {
  two: 2,
  three: 3,
  four: 4,
  five: 5,
  six: 6,
  seven: 7,
  eight: 8,
  nine: 9,
  ten: 10,
  twelve: 12,
};

export function isArizonaStateOrZip({ state, zip } = {}) {
  const st = String(state || "").trim().toUpperCase();
  if (st === "AZ" || st === "ARIZONA") return true;
  const z = String(zip || "").replace(/\D/g, "").slice(0, 5);
  if (!/^\d{5}$/.test(z)) return false;
  const n = Number(z);
  return n >= 85001 && n <= 86556;
}

function num(value) {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? n : null;
}

function roundUpInches(value) {
  const n = num(value);
  if (n == null) return null;
  return Math.ceil(n);
}

/** SOP / Webflow calculator: oversized sides round up to the next 5" (e.g. 55.6 → 60). */
function roundUpTo5(value) {
  const n = num(value);
  if (n == null) return null;
  return Math.ceil(n / 5) * 5;
}

/**
 * How many pieces are in this listing (Set of 4 → 4). Defaults to 1.
 * Does NOT change form quantity | qty stays 1 for a single set listing.
 */
export function parseSetCountFromTitle(title) {
  const t = String(title || "");
  let m = t.match(/\bsets?\s+of\s+(\d{1,2})\b/i);
  if (m) return Math.min(24, parseInt(m[1], 10));
  m = t.match(/\bsets?\s+of\s+(two|three|four|five|six|seven|eight|nine|ten|twelve)\b/i);
  if (m) return SET_WORD_COUNTS[m[1].toLowerCase()] || 1;
  if (/\bpair\b/i.test(t)) return 2;
  m = t.match(/\b(\d{1,2})\s*-?\s*(?:pc|pcs|piece|pieces)\b/i);
  if (m) return Math.min(24, parseInt(m[1], 10));
  m = t.match(/\b(\d{1,2})\s+chairs?\b/i);
  if (m) return Math.min(24, parseInt(m[1], 10));
  m = t.match(/\b(\d{1,2})\s+stools?\b/i);
  if (m) return Math.min(24, parseInt(m[1], 10));
  return 1;
}

/**
 * Why a nationwide item needs warehouse stacking confirmation.
 * Distinguishes customer qty 2+ (flip/stack asked) from Set-of-N with qty 1 (customer not asked).
 * @returns {null | { kind: "customer_qty"|"set_listing"|"packing", quantity: number, set_count: number, claim: string|null }}
 */
export function describeStackConfirmNeed(item = {}) {
  const quantity = Math.max(1, Math.floor(Number(item.quantity) || 1));
  const setCount = Math.max(
    1,
    Math.floor(
      Number(item.set_count ?? item.pallet?.set_count ?? item.packing?.set_count) || 0
    ) || parseSetCountFromTitle(item.title) || 1
  );
  const required =
    quantity >= 2 ||
    setCount > 1 ||
    Boolean(item.pallet?.stack_confirm_required || item.packing?.stack_confirm_required);
  if (!required) return null;

  const rawClaim = String(
    item.flip_stack_claimed ?? item.pallet?.flip_stack_claimed ?? item.packing?.flip_stack_claimed ?? ""
  )
    .trim()
    .toLowerCase();
  const claim = ["yes", "no", "unsure"].includes(rawClaim) ? rawClaim : null;

  if (quantity >= 2) {
    return { kind: "customer_qty", quantity, set_count: setCount, claim: claim || "unanswered" };
  }
  if (setCount > 1) {
    return { kind: "set_listing", quantity, set_count: setCount, claim: null };
  }
  return { kind: "packing", quantity, set_count: setCount, claim };
}

/**
 * Chairs/stools/ottomans that can be stacked on a pallet for freight.
 * Swivel/barrel do not nest tightly, but a pair still stacks with more height add —
 * freight height should not be 2× the piece height when non-stackable is off.
 */
export function canNestStackPieces(title, { nonStackable = false } = {}) {
  if (nonStackable) return false;
  const t = String(title || "").toLowerCase();
  if (/\b(recliner|sofa|loveseat|sectional|chaise|bench)\b/.test(t)) return false;
  return /\b(dining\s+chairs?|side\s+chairs?|chairs?|stools?|bar\s*stools?|barstools?|ottoman)\b/.test(
    t
  );
}

function estimateNestAddIn(pieceHeight, title = "") {
  const t = String(title || "").toLowerCase();
  // Swivel / barrel: padded stack, not a tight nest.
  if (/\b(swivel|barrel)\b/.test(t)) {
    return Math.max(8, Math.min(14, Math.round(Number(pieceHeight) * 0.28) || 10));
  }
  // Nested dining chairs: each additional piece typically adds ~3-6".
  return Math.max(3, Math.min(6, Math.round(Number(pieceHeight) * 0.12) || 4));
}

/** Max pieces of WxD that fit on a 48x40 footprint (tries both rotations). */
export function piecesPerPalletLayer(width, depth, palletW = STANDARD_PALLET_W, palletD = STANDARD_PALLET_D) {
  const w = num(width);
  const d = num(depth);
  if (!w || !d) return 1;
  let best = 0;
  for (const [pw, pd] of [
    [w, d],
    [d, w],
  ]) {
    const across = Math.floor(palletW / pw);
    const deep = Math.floor(palletD / pd);
    best = Math.max(best, Math.max(0, across) * Math.max(0, deep));
  }
  return Math.max(1, best);
}

/**
 * Plan how a multi-piece set sits on pallet(s) using individual dims + total weight.
 */
export function planSetPacking({
  title,
  width,
  depth,
  height,
  setCount,
  nonStackable = false,
  forceFlipStack = false,
}) {
  const count = Math.max(1, Math.floor(Number(setCount) || 1));
  const notes = [];

  if (count <= 1) {
    return {
      set_count: 1,
      packing_mode: "single",
      pieces_per_layer: 1,
      layers: 1,
      stacked_height_in: height,
      pallet_count: 1,
      notes: ["Single piece | standard SOP pallet entry."],
      stack_confirm_required: false,
    };
  }

  notes.push(
    `Listing is a set of ${count}: dims are per piece; weight is the TOTAL for the set.`
  );

  const nestable = canNestStackPieces(title, { nonStackable });
  if (forceFlipStack || nestable) {
    const nestAdd =
      forceFlipStack && !nestable
        ? CUSTOMER_FLIP_STACK_ADD_IN
        : estimateNestAddIn(height, title);
    const stackedHeight = height + (count - 1) * nestAdd;
    if (forceFlipStack) {
      notes.push(
        `Customer claims flip/stack on one pallet (${count} pcs) | est. height ${stackedHeight}" (+${nestAdd}" per extra piece). TEAM MUST CONFIRM before final freight rates.`
      );
    } else {
      notes.push(
        `Nest/stack plan (SOP-style): ${count} pieces stacked | est. stack height ${stackedHeight}" (${height}" + ${(count - 1) * nestAdd}" stack add — not ${count}× tall).`
      );
    }
    return {
      set_count: count,
      packing_mode: forceFlipStack ? "customer_flip_stack" : "nested_stack",
      pieces_per_layer: 1,
      layers: count,
      stacked_height_in: stackedHeight,
      nest_add_in: nestAdd,
      pallet_count: 1,
      notes,
      stack_confirm_required: true,
    };
  }

  const perLayer = piecesPerPalletLayer(width, depth);
  const layers = Math.ceil(count / perLayer);
  const stackedHeight = layers * height;
  const needsExtraPallets =
    perLayer === 1 && count > 1 && width > STANDARD_PALLET_W && depth > STANDARD_PALLET_D;
  const palletCount = needsExtraPallets ? count : 1;

  if (perLayer >= count) {
    notes.push(
      `Side-by-side on one pallet: all ${count} pieces fit in one layer on 48"×40" (no nesting).`
    );
  } else {
    notes.push(
      `Layered on pallet: ${perLayer} piece(s)/layer × ${layers} layer(s) (does not nest well | e.g. swivel/barrel/recliner). Est. stack height ${stackedHeight}".`
    );
  }
  if (palletCount > 1) {
    notes.push(`Oversized pieces may need ${palletCount} pallets | staff should confirm.`);
  }
  notes.push("TEAM MUST CONFIRM multi-piece packing before final freight rates.");

  return {
    set_count: count,
    packing_mode: perLayer >= count ? "side_by_side" : "layered",
    pieces_per_layer: perLayer,
    layers,
    stacked_height_in: stackedHeight,
    pallet_count: palletCount,
    notes,
    stack_confirm_required: true,
  };
}

export function inferFreightClass(item = {}) {
  if (item.freight_class != null && item.freight_class !== "" && Number(item.freight_class) > 0) {
    return Number(item.freight_class);
  }
  if (item.freightClass != null && item.freightClass !== "" && Number(item.freightClass) > 0) {
    return Number(item.freightClass);
  }
  const blob = [item.title, item.category, item.notes].filter(Boolean).join(" ").toLowerCase();
  if (
    /\b(glass\s*top|glass\s+desk|mirror|mirrored)\b/.test(blob) ||
    /\b(console|dining\s+table|dining\s+tables|coffee\s+table)\b/.test(blob)
  ) {
    return 175;
  }
  return 150;
}

/** Explicit class from customer, or null when "Not sure | Lost & Found will confirm". */
export function resolveFreightClass(item = {}) {
  const raw = item.freight_class ?? item.freightClass;
  if (raw === null || raw === undefined || raw === "") return null;
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? n : null;
}

export function shouldMarkNonStackable(item = {}) {
  if (
    item.non_stackable === true ||
    item.nonStackable === true ||
    item.non_stackable === "true" ||
    item.non_stackable === "yes"
  ) {
    return true;
  }
  if (
    item.non_stackable === false ||
    item.nonStackable === false ||
    item.non_stackable === "false" ||
    item.non_stackable === "no"
  ) {
    return false;
  }
  const blob = [item.title, item.category, item.notes].filter(Boolean).join(" ").toLowerCase();
  return /\b(glass|mirror|artwork|wicker|cane|rattan|antique|fragile|marble|stone|sculpture|high-?end)\b/.test(
    blob
  );
}

/** Match title dim numbers like 26, 24.5, or .5 (pile height). */
const TITLE_DIM_NUM = String.raw`(\d*\.\d+|\d+)`;

export function parseDimsFromTitle(title) {
  const t = String(title || "");
  let m = t.match(
    new RegExp(
      `${TITLE_DIM_NUM}\\s*[xX×]\\s*${TITLE_DIM_NUM}\\s*[xX×]\\s*${TITLE_DIM_NUM}\\s*H?\\b`,
      "i"
    )
  );
  if (m) {
    const width = num(m[1]);
    const depth = num(m[2]);
    const height = num(m[3]);
    if (width && depth && height) return { width, depth, height };
  }
  // 60X30H = footprint × height. Round tables state a diameter (width = depth).
  // A two-number "25 x 35H" painting states width and height only — never invent depth.
  m = t.match(new RegExp(`${TITLE_DIM_NUM}\\s*[xX×]\\s*${TITLE_DIM_NUM}\\s*H\\b`, "i"));
  if (m) {
    const a = num(m[1]);
    const b = num(m[2]);
    if (a && b) {
      if (/\bround\b/i.test(t)) return { width: a, depth: a, height: b };
      return { width: a, height: b };
    }
  }
  return null;
}

/**
 * Parse labeled dims from listing description body.
 * Accepts full or partial sets, e.g.:
 * - Width: 98" × Depth: 2" × Height: 65"
 * - Width: 30" × Height: 26.5"  (depth missing — still return W+H)
 * Length: is treated as depth when Depth: is absent.
 */
export function parseDimsFromDescription(description) {
  const source = String(description || "");
  if (!source.trim()) return null;
  const w = source.match(/\bWidth:\s*([\d.]+)\s*"?/i);
  const d = source.match(/\bDepth:\s*([\d.]+)\s*"?/i);
  const l = source.match(/\bLength:\s*([\d.]+)\s*"?/i);
  const h = source.match(/\bHeight:\s*([\d.]+)\s*"?/i);
  const width = w ? num(w[1]) : null;
  const depth = d ? num(d[1]) : l ? num(l[1]) : null;
  const height = h ? num(h[1]) : null;
  if (width == null && depth == null && height == null) return null;
  return { width, depth, height };
}

/**
 * Recalculate SOP freight entry for one listing line.
 * Sets: qty=1, per-piece dims, TOTAL weight, stacked/layered pallet height.
 * @param {object} item
 * @param {{ allowTitleDimFallback?: boolean }} [opts]
 *   When false (Webflow form submit), never invent dims from the title | 
 *   use only the width/depth/height/weight the customer entered.
 */
export function palletizeItem(item = {}, { allowTitleDimFallback = true } = {}) {
  const title = String(item.title || item.itemName || "").trim();
  // Form quantity = how many of this listing line (almost always 1 for a set).
  const listingQty = Math.max(1, Math.min(99, Math.floor(num(item.quantity) || 1)));
  const setCount =
    num(item.set_count) || num(item.setCount) || parseSetCountFromTitle(title) || 1;

  let width = num(item.width ?? item.widthIn);
  let depth = num(item.depth ?? item.depthIn ?? item.length);
  let height = num(item.height ?? item.heightIn);
  // Explicit stacked height from staff overrides estimate.
  const explicitStacked = num(item.stacked_height ?? item.stackedHeightIn ?? item.stacked_height_in);
  // Weight is TOTAL for the listing/set | never multiply by set_count.
  let weight = num(item.weight ?? item.weightLb);

  // Title parse is ONLY a last resort when the client sent no dims at all.
  if (
    allowTitleDimFallback &&
    width == null &&
    depth == null &&
    height == null &&
    title
  ) {
    const parsed = parseDimsFromTitle(title);
    if (parsed) {
      width = parsed.width ?? null;
      depth = parsed.depth ?? null;
      height = parsed.height ?? null;
      // Freight may guess a missing depth for the pallet math only. That guess
      // must not leave this function as a stored Intake measurement.
      if (width != null && height != null && depth == null) {
        depth = Math.min(width, height);
      }
    }
  }

  const missing = [];
  if (width == null) missing.push("width");
  if (depth == null) missing.push("depth");
  if (height == null) missing.push("height");
  if (weight == null) missing.push("weight");

  const freightClass = resolveFreightClass(item);
  const suggestedFreightClass = freightClass ?? inferFreightClass({ ...item, title, freight_class: undefined });
  const nonStackable = shouldMarkNonStackable({ ...item, title });
  const flipClaim = String(
    item.flip_stack_claimed ?? item.flipStackClaimed ?? item.can_flip_stack ?? ""
  )
    .trim()
    .toLowerCase();
  const forceFlipStack =
    listingQty > 1 && (flipClaim === "yes" || flipClaim === "true" || flipClaim === "1");
  const stackConfirmRequired = listingQty > 1 || setCount > 1;

  const baseFail = {
    quantity: listingQty,
    set_count: setCount,
    product: { width, depth, height, weight },
    pallet: null,
    freight_class: freightClass,
    suggested_freight_class: suggestedFreightClass,
    non_stackable: nonStackable,
    packing: null,
  };

  if (missing.length) {
    return { ok: false, missing, ...baseFail };
  }

  if (width > MAX_DIM_IN || depth > MAX_DIM_IN || height > MAX_DIM_IN) {
    return { ok: false, missing: ["dimensions_out_of_range"], ...baseFail };
  }
  if (weight > MAX_WEIGHT_LB) {
    return { ok: false, missing: ["weight_out_of_range"], ...baseFail };
  }

  const packing = planSetPacking({
    title,
    width,
    depth,
    height,
    setCount: setCount * listingQty,
    nonStackable,
    forceFlipStack,
  });
  if (explicitStacked) {
    packing.stacked_height_in = explicitStacked;
    packing.packing_mode = "explicit_stacked_height";
    packing.notes = [
      ...(packing.notes || []),
      `Using provided stacked height ${explicitStacked}".`,
    ];
  }
  if (stackConfirmRequired && !(packing.notes || []).some((n) => /TEAM MUST CONFIRM/i.test(n))) {
    packing.notes = [
      ...(packing.notes || []),
      "TEAM MUST CONFIRM multi-piece packing before final freight rates.",
    ];
  }
  packing.stack_confirm_required = Boolean(
    packing.stack_confirm_required || stackConfirmRequired || forceFlipStack
  );
  packing.flip_stack_claimed = forceFlipStack
    ? "yes"
    : flipClaim === "no"
      ? "no"
      : flipClaim === "unsure"
        ? "unsure"
        : listingQty > 1
          ? "unanswered"
          : null;

  // Footprint: based on one piece (or layer arrangement still uses standard 48x40 when pieces fit).
  let freightW = STANDARD_PALLET_W;
  let freightD = STANDARD_PALLET_D;
  if (width > STANDARD_PALLET_W) freightW = roundUpTo5(width);
  if (depth > STANDARD_PALLET_D) freightD = roundUpTo5(depth);

  const freightH = roundUpInches(packing.stacked_height_in + PALLET_HEIGHT_IN);
  // Total listing weight × listing lines only (set weight already totals the pieces).
  const freightWeight = Math.ceil(weight * listingQty + PALLET_WEIGHT_LB * (packing.pallet_count || 1));

  const pallet = {
    width: freightW,
    depth: freightD,
    height: freightH,
    weight: freightWeight,
    freight_class: freightClass,
    suggested_freight_class: suggestedFreightClass,
    packaging_type: packing.pallet_count > 1 ? "Pallet(s)" : "Pallet(s)",
    non_stackable: nonStackable,
    set_count: packing.set_count,
    packing_mode: packing.packing_mode,
    pieces_per_layer: packing.pieces_per_layer,
    layers: packing.layers,
    stacked_height_in: packing.stacked_height_in,
    pallet_count: packing.pallet_count || 1,
    packing_notes: packing.notes,
    stack_confirm_required: Boolean(packing.stack_confirm_required),
    flip_stack_claimed: packing.flip_stack_claimed || null,
  };

  return {
    ok: true,
    missing: [],
    quantity: listingQty,
    set_count: setCount,
    product: {
      width,
      depth,
      height,
      weight,
      dims_are: setCount > 1 ? "per_piece" : "as_listed",
      weight_is: setCount > 1 ? "total_for_set" : "as_listed",
    },
    packing,
    pallet,
    freight_class: freightClass,
    suggested_freight_class: suggestedFreightClass,
    non_stackable: nonStackable,
  };
}

/** Exact Webflow Part 2 palletize | single source of truth for the calculator. */
export function webflowSimplePalletize(item = {}) {
  const w = num(item.width ?? item.widthIn);
  const d = num(item.depth ?? item.depthIn ?? item.length);
  const h = num(item.height ?? item.heightIn);
  const wt = num(item.weight ?? item.weightLb);
  const selectedClass =
    item.freight_class === null || item.freight_class === ""
      ? null
      : num(item.freight_class ?? item.freightClass);
  // Never invent a 48×40 freight footprint from missing/zero product dims.
  if (w == null || d == null || h == null || wt == null) return null;
  return {
    width: w <= STANDARD_PALLET_W ? STANDARD_PALLET_W : roundUpTo5(w),
    depth: d <= STANDARD_PALLET_D ? STANDARD_PALLET_D : roundUpTo5(d),
    height: Math.ceil(h + PALLET_HEIGHT_IN),
    weight: Math.ceil(wt + PALLET_WEIGHT_LB),
    freight_class: selectedClass,
    packaging_type: "Pallet(s)",
    non_stackable: Boolean(item.non_stackable ?? item.nonStackable),
    set_count: 1,
    packing_mode: "webflow_simple",
    pieces_per_layer: 1,
    layers: 1,
    stacked_height_in: h,
    pallet_count: 1,
    packing_notes: ["Webflow calculator SOP entry (48×40 when fits, +5 in H, +30 lb)."],
  };
}

export function palletizeItems(
  items = [],
  { allowTitleDimFallback = true, preferClientPallet = false, useWebflowCalculator = false } = {}
) {
  return (Array.isArray(items) ? items : []).map((item, index) => {
    const result = palletizeItem(item, { allowTitleDimFallback });
    const priceNum = Number(item.price);

    const width = num(item.width ?? item.widthIn) ?? result.product?.width ?? null;
    const depth = num(item.depth ?? item.depthIn ?? item.length) ?? result.product?.depth ?? null;
    const height = num(item.height ?? item.heightIn) ?? result.product?.height ?? null;
    const weight = num(item.weight ?? item.weightLb) ?? result.product?.weight ?? null;

    let pallet = result.pallet;

    // Webflow Part 2 sends item.pallet | trust that first so emails match the page summary.
    if (preferClientPallet) {
      const clientPallet = item.pallet && typeof item.pallet === "object" ? item.pallet : null;
      const cw = clientPallet ? num(clientPallet.width) : null;
      const cd = clientPallet ? num(clientPallet.depth) : null;
      const ch = clientPallet ? num(clientPallet.height) : null;
      const cwt = clientPallet ? num(clientPallet.weight) : null;
      if (cw && cd && ch && cwt) {
        const clientNotes = Array.isArray(clientPallet.packing_notes)
          ? clientPallet.packing_notes
          : result.pallet?.packing_notes || [];
        pallet = {
          width: cw,
          depth: cd,
          height: ch,
          weight: cwt,
          freight_class:
            clientPallet.freight_class === null || clientPallet.freight_class === ""
              ? null
              : num(clientPallet.freight_class) ?? result.freight_class,
          suggested_freight_class: result.suggested_freight_class,
          packaging_type: "Pallet(s)",
          non_stackable: Boolean(clientPallet.non_stackable ?? result.non_stackable),
          set_count: num(clientPallet.set_count) || result.pallet?.set_count || 1,
          packing_mode: clientPallet.packing_mode || "client_summary",
          pieces_per_layer: 1,
          layers: 1,
          stacked_height_in: Math.max(1, ch - PALLET_HEIGHT_IN),
          pallet_count: 1,
          packing_notes: clientNotes.length
            ? clientNotes
            : ["Matches calculator summary pallet entry."],
          stack_confirm_required: Boolean(
            clientPallet.stack_confirm_required ?? result.pallet?.stack_confirm_required
          ),
          flip_stack_claimed:
            clientPallet.flip_stack_claimed ?? result.pallet?.flip_stack_claimed ?? null,
        };
      } else if (useWebflowCalculator) {
        pallet =
          webflowSimplePalletize({
            width,
            depth,
            height,
            weight,
            freight_class: item.freight_class,
            non_stackable: item.non_stackable ?? item.nonStackable,
          }) || result.pallet;
      }
    } else if (useWebflowCalculator) {
      pallet =
        webflowSimplePalletize({
          width,
          depth,
          height,
          weight,
          freight_class: item.freight_class,
          non_stackable: item.non_stackable ?? item.nonStackable,
        }) || result.pallet;
    }

    const calculatorMode = useWebflowCalculator || preferClientPallet;

    return {
      index: index + 1,
      source: String(item.source || "manual").trim() || "manual",
      title: stripNoLongerAvailableSuffix(item.title || `Item ${index + 1}`),
      price: Number.isFinite(priceNum) ? priceNum : item.price || 0,
      product_url: String(item.product_url || item.productUrl || "").trim(),
      image_url: String(item.image_url || item.imageUrl || item.image || "").trim(),
      sold: listingLooksSold(item),
      quantity: result.quantity,
      set_count: calculatorMode ? 1 : result.set_count,
      width,
      depth,
      height,
      weight,
      dims_are: "as_entered",
      weight_is: "as_entered",
      freight_class: calculatorMode
        ? item.freight_class === null || item.freight_class === ""
          ? null
          : num(item.freight_class) ?? null
        : result.freight_class,
      suggested_freight_class: result.suggested_freight_class,
      non_stackable: Boolean(item.non_stackable ?? item.nonStackable ?? result.non_stackable),
      flip_stack_claimed:
        item.flip_stack_claimed ||
        result.pallet?.flip_stack_claimed ||
        result.packing?.flip_stack_claimed ||
        "",
      assembly_required: normalizeAssemblyAnswer(item.assembly_required ?? item.assemblyRequired),
      assembly_over_15: normalizeAssemblyAnswer(item.assembly_over_15 ?? item.assemblyOver15),
      assembly_extra_minutes: Math.max(
        0,
        Math.floor(Number(item.assembly_extra_minutes ?? item.assemblyExtraMinutes) || 0)
      ),
      packing: calculatorMode
        ? {
            set_count: Math.max(1, Number(result.quantity) || 1),
            packing_mode: pallet?.packing_mode || "webflow_simple",
            pieces_per_layer: 1,
            layers: 1,
            stacked_height_in: height,
            pallet_count: 1,
            notes: pallet?.packing_notes || ["Product dims as entered on the calculator form."],
            stack_confirm_required: Boolean(pallet?.stack_confirm_required),
            flip_stack_claimed: item.flip_stack_claimed || null,
          }
        : result.packing,
      pallet,
      ok: Boolean(width != null && depth != null && height != null && weight != null && pallet),
      missing: result.missing,
    };
  });
}

/** Local AZ preliminary route price from one-way drive minutes (matches Webflow). */
export function isLocalMultiItemSmallFootprint(item = {}) {
  const width = Number(item?.width);
  const depth = Number(item?.depth);
  if (
    !Number.isFinite(width) ||
    !Number.isFinite(depth) ||
    width <= 0 ||
    depth <= 0
  ) {
    return false;
  }
  return (
    width <= LOCAL_AZ_MULTI_ITEM_SMALL_MAX_IN &&
    depth <= LOCAL_AZ_MULTI_ITEM_SMALL_MAX_IN
  );
}

export function expandLocalMultiItemUnits(items = []) {
  const units = [];
  for (const it of Array.isArray(items) ? items : []) {
    const qty = Math.max(1, Math.floor(Number(it.quantity) || 1));
    for (let i = 0; i < qty; i++) {
      units.push({
        width: it.width,
        depth: it.depth,
        height: it.height,
        weight: it.weight,
        title: it.title,
      });
    }
  }
  return units;
}

export function localMultiItemAdderUsd(itemsOrCount = 0) {
  if (Array.isArray(itemsOrCount)) {
    const units = expandLocalMultiItemUnits(itemsOrCount);
    if (units.length <= LOCAL_AZ_MULTI_ITEM_FREE_COUNT) return 0;
    let adder = 0;
    for (let i = LOCAL_AZ_MULTI_ITEM_FREE_COUNT; i < units.length; i++) {
      adder += isLocalMultiItemSmallFootprint(units[i])
        ? LOCAL_AZ_MULTI_ITEM_SMALL_ADDER_USD
        : LOCAL_AZ_MULTI_ITEM_LARGE_ADDER_USD;
    }
    return adder;
  }

  const n = Math.max(0, Math.floor(Number(itemsOrCount) || 0));
  if (n <= LOCAL_AZ_MULTI_ITEM_FREE_COUNT) return 0;
  return (
    (n - LOCAL_AZ_MULTI_ITEM_FREE_COUNT) * LOCAL_AZ_MULTI_ITEM_LARGE_ADDER_USD
  );
}

export function isLocalLargeDimensionItem(item = {}) {
  const dims = [item?.width, item?.depth, item?.height]
    .map((v) => Number(v))
    .filter((v) => Number.isFinite(v) && v > 0);
  if (!dims.length) return false;
  return dims.some((v) => v > LOCAL_AZ_LARGE_DIM_IN);
}

export function countLocalLargeDimensionUnits(items = []) {
  return expandLocalMultiItemUnits(items).filter(isLocalLargeDimensionItem).length;
}

export function localLargeDimensionAdderUsd(items = []) {
  return countLocalLargeDimensionUnits(items) * LOCAL_AZ_LARGE_DIM_ADDER_USD;
}

export function isLocalHeavyWeightItem(item = {}) {
  const weight = Number(item?.weight);
  return Number.isFinite(weight) && weight > LOCAL_AZ_HEAVY_WEIGHT_LB;
}

export function countLocalHeavyWeightUnits(items = []) {
  return expandLocalMultiItemUnits(items).filter(isLocalHeavyWeightItem).length;
}

export function localHeavyWeightAdderUsd(items = []) {
  return countLocalHeavyWeightUnits(items) * LOCAL_AZ_HEAVY_WEIGHT_ADDER_USD;
}

/** Product dims: (299+ lb AND over 72" H) OR 450+ lb. Width alone does not trigger. */
export function isLocalOversizeConfirmItem(item = {}) {
  const weight = Number(item?.weight);
  const height = Number(item?.height);
  const heavyAndTall =
    Number.isFinite(weight) &&
    weight >= LOCAL_OVERSIZE_WEIGHT_LB &&
    Number.isFinite(height) &&
    height > LOCAL_OVERSIZE_HEIGHT_IN;
  const alwaysHeavy =
    Number.isFinite(weight) && weight >= LOCAL_OVERSIZE_ALWAYS_WEIGHT_LB;
  return heavyAndTall || alwaysHeavy;
}

export function findLocalOversizeConfirmItems(items = []) {
  return (Array.isArray(items) ? items : []).filter(isLocalOversizeConfirmItem);
}

/**
 * True when a LOCAL quote is a 3-person ($130/hr) job. Single source of truth:
 * - size hit the 3-person threshold (`localEstimate.oversize_confirm`) — the
 *   "Confirm crew size — size hit 3-person / ($130/hr) threshold" email callout, or
 * - the customer picked 1 extra person (3 total) — the other crew-size callout.
 * Mirrors the internal email crew-size callout branches (freightQuoteEmail.js) and
 * drives the local SIGN PDF note + item thumbnails (do not fork the rule).
 */
export function isLocalThreePersonJob(localEstimate = null, access = null) {
  if (localEstimate?.oversize_confirm) return true;
  const extra = Number(access?.extra_people);
  return Number.isFinite(extra) && extra === 1;
}

/** Stair fee: first flight free, then $7 per additional flight. */
export function localStairFeeUsd(stairFlights = 0) {
  const flights = Math.max(0, Math.floor(Number(stairFlights) || 0));
  if (flights <= 1) return 0;
  return (flights - 1) * LOCAL_AZ_STAIR_FEE_PER_EXTRA_FLIGHT;
}

/**
 * Resolve local hourly rate + truck multiplier from access / oversize / distance.
 * - Base: $95/hr (including out-of-town / long-haul routes)
 * - 1 extra person OR oversize item: $130/hr
 * - 2 extra people: two trucks → 2× the calculated amount at $95/hr
 * - Round trip > 100 mi: still $95/hr; flagged as out-of-town callout only
 */
export function resolveLocalCrewPricing({
  access = {},
  items = [],
  distanceMiles = null,
} = {}) {
  const oversizeItems = findLocalOversizeConfirmItems(items);
  const oversize = oversizeItems.length > 0;
  let extraPeople = Number(access.extra_people ?? access.extraPeople);
  if (!Number.isFinite(extraPeople) || extraPeople < 0) extraPeople = 0;
  extraPeople = Math.min(2, Math.floor(extraPeople));
  if (!access.needs_more_than_two_people && !oversize) extraPeople = 0;
  if (oversize && extraPeople < 1) extraPeople = 1;

  const oneWayMiles = Number(distanceMiles);
  const roundTripMiles =
    Number.isFinite(oneWayMiles) && oneWayMiles > 0 ? oneWayMiles * 2 : null;
  const longHaul =
    roundTripMiles != null && roundTripMiles > LOCAL_AZ_LONG_HAUL_ROUND_TRIP_MILES;

  let hourlyRate = LOCAL_AZ_BASE_PRICE;
  let truckMultiplier = 1;
  let rateLabel = longHaul
    ? "($95/hr) round-trip — out of town (100+ mile round trip)"
    : "($95/hr) round-trip (not one way)";

  if (extraPeople >= 2) {
    truckMultiplier = 2;
    hourlyRate = LOCAL_AZ_BASE_PRICE;
    rateLabel = longHaul
      ? "Two trucks (2×) at ($95/hr) — out of town (100+ mile round trip)"
      : "Two trucks (2×) at ($95/hr) round-trip";
  } else if (extraPeople === 1 || oversize) {
    hourlyRate = LOCAL_AZ_THREE_PERSON_HOURLY;
    rateLabel = oversize
      ? "($130/hr) size-based 3-person estimate; final may be lower if two people are enough"
      : "($130/hr) 1 extra person / 3-person crew";
  }

  return {
    extra_people: extraPeople,
    oversize_confirm: oversize,
    oversize_items: oversizeItems.map((it) => ({
      title: stripNoLongerAvailableSuffix(it.title || ""),
      width: it.width,
      height: it.height,
      weight: it.weight,
    })),
    long_haul: longHaul,
    round_trip_miles: roundTripMiles,
    hourly_rate: hourlyRate,
    truck_multiplier: truckMultiplier,
    rate_label: rateLabel,
  };
}

export function calculateLocalRouteEstimate(
  driveMinutes,
  {
    itemCount = 0,
    access = null,
    items = null,
    distanceMiles = null,
    stairFlights = null,
  } = {}
) {
  const mins = Number(driveMinutes);
  if (!Number.isFinite(mins) || mins < 0) return null;
  const drive = Math.max(0, Math.ceil(mins));

  const crew = resolveLocalCrewPricing({
    access: access || {},
    items: items || [],
    distanceMiles,
  });
  const hourlyRate = Number(crew.hourly_rate) || LOCAL_AZ_BASE_PRICE;
  const truckMultiplier = Math.max(1, Number(crew.truck_multiplier) || 1);
  const rateScale = hourlyRate / LOCAL_AZ_BASE_PRICE;
  const basePrice = LOCAL_AZ_BASE_PRICE * rateScale;
  const refPrice = LOCAL_AZ_REF_PRICE * rateScale;

  const extraMinutes = Math.max(0, drive - LOCAL_AZ_BASE_MINUTES);
  const perMinuteRate = refPrice / LOCAL_AZ_REF_MINUTES;
  const rawEstimate = basePrice + extraMinutes * perMinuteRate;
  const routeRounded = Math.ceil(rawEstimate / 5) * 5;
  const itemCountSafe = Math.max(0, Math.floor(Number(itemCount) || 0));
  const multiItemUnits =
    Array.isArray(items) && items.length > 0
      ? expandLocalMultiItemUnits(items)
      : null;
  const multiItemAdder = multiItemUnits
    ? localMultiItemAdderUsd(items)
    : localMultiItemAdderUsd(itemCountSafe);
  const largeDimAdder =
    Array.isArray(items) && items.length > 0
      ? localLargeDimensionAdderUsd(items)
      : 0;
  const largeDimCount =
    Array.isArray(items) && items.length > 0
      ? countLocalLargeDimensionUnits(items)
      : 0;
  const heavyWeightAdder =
    Array.isArray(items) && items.length > 0
      ? localHeavyWeightAdderUsd(items)
      : 0;
  const heavyWeightCount =
    Array.isArray(items) && items.length > 0
      ? countLocalHeavyWeightUnits(items)
      : 0;

  const flights =
    stairFlights != null
      ? Math.max(0, Math.floor(Number(stairFlights) || 0))
      : Math.max(0, Math.floor(Number(access?.stair_flights) || 0));
  const stairFee =
    access?.stairs || flights > 0 ? localStairFeeUsd(flights) : 0;

  const assembly = summarizeLocalAssemblyMinutes(
    access?.assembly_required
      ? [
          {
            title: "Disassembly & reassembly",
            assembly_required: access.assembly_required,
            assembly_over_15: access.assembly_over_15,
            assembly_extra_minutes: access.assembly_extra_minutes,
          },
        ]
      : items || []
  );
  const assemblyFee = localAssemblyFeeUsd(assembly.billable_minutes);

  const beforeTrucks =
    routeRounded + multiItemAdder + largeDimAdder + heavyWeightAdder;
  const afterTrucks = beforeTrucks * truckMultiplier;
  const estimatedPrice = afterTrucks + stairFee + assemblyFee;

  return {
    base_minutes: LOCAL_AZ_BASE_MINUTES,
    base_price: Math.round(basePrice * 100) / 100,
    block_minutes: LOCAL_AZ_REF_MINUTES,
    block_price: Math.round(refPrice * 100) / 100,
    per_minute_rate: perMinuteRate,
    drive_minutes: Math.round(mins) || drive,
    extra_minutes: extraMinutes,
    raw_estimate: rawEstimate,
    route_price: routeRounded,
    item_count: multiItemUnits ? multiItemUnits.length : itemCountSafe,
    multi_item_adder: multiItemAdder,
    large_dim_adder: largeDimAdder,
    large_dim_count: largeDimCount,
    heavy_weight_adder: heavyWeightAdder,
    heavy_weight_count: heavyWeightCount,
    hourly_rate: hourlyRate,
    truck_multiplier: truckMultiplier,
    stair_flights: flights,
    stair_fee: stairFee,
    assembly_required: assembly.any_required,
    assembly_extra_minutes: assembly.billable_minutes,
    assembly_fee: assemblyFee,
    assembly_confirm_over_60: assembly.confirm_over_60,
    assembly_items: assembly.items,
    long_haul: Boolean(crew.long_haul),
    round_trip_miles: crew.round_trip_miles,
    extra_people: crew.extra_people,
    oversize_confirm: Boolean(crew.oversize_confirm),
    oversize_items: crew.oversize_items,
    rate_label: crew.rate_label,
    estimated_price: estimatedPrice,
  };
}
