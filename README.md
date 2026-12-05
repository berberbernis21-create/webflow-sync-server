# Lost & Found Webflow Sync Server

Dual-pipeline sync: **Luxury / Accessories** and **Furniture & Home**. Each vertical has its own Webflow collection and SOLD behavior.

- **POST `/sync-all`** — Pull all Shopify products, detect vertical (luxury vs furniture), sync to the correct Webflow collection, write back metafields.
- **POST `/google/furniture/full-push`** — Push furniture items from Shopify to Google Merchant (availability from Shopify qty). Optional body `{ "limit": 10 }` for a small test batch.

## Environment variables

**Logging (optional)**  
`LOG_LEVEL` — `info` (default) | `warn` | `error`. Use `error` for production cron jobs to cut most I/O and speed up frequent syncs; use `info` for debugging.

**Performance (optional)**  
`SYNC_CONCURRENCY` — Number of products to process in parallel (default `3`, max `15`). Lower values reduce Webflow API load.  
`WEBFLOW_MIN_DELAY_MS` — Minimum ms between Webflow API requests (default `1000` ≈ 60/min). Use `600` for CMS/eCommerce plans (120/min).  
`WEBFLOW_429_MAX_RETRIES` — Max retries on 429 rate limit (default `3`). Waits per `Retry-After` header.

**Shopify (shared)**  
`SHOPIFY_STORE`, `SHOPIFY_ACCESS_TOKEN`

**Intake → Shopify images (before Webflow / Google)**  
Kickoff: Traxia Intake Push details-only Save → **POST `/intake-images/ensure-by-name`** (often `{ "async": true, "intervalMs": 2500 }`) polls Shopify by **exact full title** about every **2–3 seconds** until the product lands (or timeout), attaches Intake photos via Admin API, stamps Pricing Engine `shopifySyncStatus` / `shopifySyncNote`, then triggers the normal single-product sync (Webflow/Google). Once `shopifyProductId` is stamped, later photo/listing updates skip title poll and hit the product id directly. Optional body `imageUrls` (signed Intake `media/view` URLs) skips Intake login.  
On `/sync-all` / product webhooks: when a Shopify product has **no** display images, sync looks up the matching Intake item (External Link `item.html?id=…` if present, else exact title), attaches photos, and stamps. Products that already have images are left alone. If Intake matched but photos/upload are not ready, Webflow/Google are deferred until the next run.  
Later Intake photos: Pricing Engine **POST `/intake-images/photo-added`** reconciles the full Intake gallery onto Shopify (no Traxia) and updates the sync note. Downloads signed Intake URLs, attach as base64 (WebP/oversized recompressed to JPEG ≤5MB), match existing CDN images by fingerprint, upload missing, and **delete leftovers** so media count/order match Intake exactly (`exactGallery`). Strip a stale `no-images` tag when media lands.

**Exact gallery / cleanup:** Online sync and `ensure-by-name` with `imageUrls` (and `exactGallery: true`) replace product media with the Intake ordered set. Re-push after deploy cleans doubled/orphan images. **Risk:** Shopify-admin-only images not present in Intake are deleted.

Photo reorder / primary / partial delete: Pricing Engine **POST `/intake-images/reorder`** with ordered `imageUrls` (+ `shopifyProductId`) matches Intake gallery order onto Shopify image positions (primary first) and deletes Shopify orphans not in the Intake set. Triggered after Intake `photos/reorder`, primary-photo change, and photo delete when photos remain. Empty Intake gallery soft-skips — never wipes Shopify images or deletes the Shopify product.
  
Listing / taxonomy: Pricing Engine **POST `/intake-images/listing-update`** (also after ensure-by-name / Traxia push) writes Shopify **title**, **body_html** (Helper prose + one Dimensions/Weight footer — weight under dims, no `.0`), **tags** (full SEO set), optional **variant price**, and **product_type** from Intake in **one** product PUT. Never sends empty `body_html` or `images: []` (that was the price-wipe root cause). Triggered on Intake PATCH (incl. price), Traxia push/confirm auto-generate, generate-listing, Online sync, photo ensure, and after Shopify→Intake webhook mirrors.

### Direction of sync (Intake ↔ Shopify)

| Event | Direction | Fields |
| --- | --- | --- |
| Traxia push / confirm (item has **name**) | Intake ← Helper AI, then Intake → Shopify | Auto-fills Intake **DESCRIPTION** + full **ecommerceTags**; derives Business Vertical / Website Categories from tag codes (`FH`→Furniture/Home, `A`→Art/Mirrors, …); one coalesced `/intake-images/listing-update` |
| Intake PATCH (name, price, dims, notes, tags, …) | Intake → Shopify | Debounced (~2.5s) full listing-update; Helper prose redone; dims footer; tags; price in same PUT |
| Shopify `products/create` + `products/update` webhooks | Shopify → Intake, then Intake → Shopify | Mirror **title→name**, **variant price→retailPrice**, **SKU→traxiaSku**, **product id**; Shopify **Description** is filtered — warehouse/ops notes (e.g. `Box In Warehouse…`) are **ignored** and Intake Helper prose is re-pushed on the coalesced listing-update; customer damage/condition notes may land in Extra/notes. Name/price/SKU mirror still always OK; debounce prevents hammering |
| Intake photos add/reorder | Intake → Shopify | Photo append / reorder; listing copy kept in the same overall flow (no Traxia gallery) |

**Webhook endpoints (sync-server):** `POST /webhook/products`, `POST /webhook/products/update` (HMAC). Debounced (~3.5s) into one sync per product. Traxia extension does **not** write e-com description/tags into Traxia UI — Intake holds copy; Shopify gets it from Lost & Found.
`INTAKE_API_BASE` — default `https://lostfound-pricing-api.onrender.com`  
`INTAKE_EMAIL` + `INTAKE_PASSWORD` — or `INTAKE_SESSION_COOKIE`  
`INTAKE_SHOPIFY_IMAGES_ENABLED` — default on when creds are set; `0`/`false` to disable  
`INTAKE_SHOPIFY_IMAGES_MAX` — max photos per product (default `25`)  
`INTAKE_SYNC_HOOK_SECRET` — optional shared secret (`X-Intake-Sync-Secret`) for photo-added + stamp — **must match** the same value on `lostfound-pricing-api` when set  
`SHOPIFY_TITLE_POLL_INTERVAL_MS` / `SHOPIFY_TITLE_POLL_MS` — title poll cadence (default `5000`)  
`SHOPIFY_TITLE_POLL_MAX_DELAY_MS` — optional backoff cap (default same as interval → steady ~5s)

**Luxury (existing)**  
`WEBFLOW_TOKEN`, `WEBFLOW_COLLECTION_ID`

**Furniture & Home (RESALE)**  
`RESALE_TOKEN`, `RESALE_Products_Collection_ID`, `RESALE_SKUs_Collection_ID`, `RESALE_WEBFLOW_SITE_ID`

**Google Merchant (Furniture only, optional)**  
`GOOGLE_MERCHANT_ENABLED` — `true|false` toggle for Google sync side-effects (default off).  
`GOOGLE_MERCHANT_ID` — Merchant Center ID.  
`GOOGLE_MERCHANT_DATA_SOURCE` — **Required for Merchant API** (default). API primary data source ID, or full name `accounts/{merchantId}/dataSources/{id}`. Create under Merchant Center → Settings → Data sources → Add product source → **API**.  
`GOOGLE_MERCHANT_API` — `merchant` (default, products/v1 productInputs) or `content` (legacy Content API v2.1 rollback until Aug 18, 2026).  
`GOOGLE_MERCHANT_SERVICE_ACCOUNT_JSON` — Full service account JSON string (preferred), **or** provide split vars below.  
`GOOGLE_MERCHANT_SERVICE_ACCOUNT_EMAIL` — Service account client email.  
`GOOGLE_MERCHANT_SERVICE_ACCOUNT_PRIVATE_KEY` — Private key (supports `\n` escapes).  
`GOOGLE_MERCHANT_TARGET_COUNTRY` — Default `US` (used as Merchant API `feedLabel`).  
`GOOGLE_MERCHANT_CONTENT_LANGUAGE` — Default `en`.  
`GOOGLE_MERCHANT_CURRENCY` — Default `USD`.  
`GOOGLE_MERCHANT_FURNITURE_CATEGORY` — Default `Home & Garden > Furniture`.  
`GOOGLE_MERCHANT_BRAND_FALLBACK` — Default `Lost and Found Resale`.  
`GOOGLE_MERCHANT_DEFAULT_WEIGHT_LB` — Fallback weight when missing (default `10`).
`GOOGLE_MERCHANT_DEFAULT_WIDTH_IN` — Fallback width when shipping dimension is missing (default `24`).  
`GOOGLE_MERCHANT_DEFAULT_LENGTH_IN` — Fallback length when shipping dimension is missing (default `24`).  
`GOOGLE_MERCHANT_DEFAULT_HEIGHT_IN` — Fallback height when shipping dimension is missing (default `24`).  
`GOOGLE_MERCHANT_DIMENSIONS_MODEL` — Optional OpenAI model for missing-dim inference (default `gpt-4o-mini`).

**LLM vertical classifier (required for sync)**  
`OPENAI_API_KEY` — OpenAI API key for GPT-based LUXURY vs HOME_INTERIOR classification.  
`OPENAI_VERTICAL_MODEL` — (optional) Model name, default `gpt-4o-mini`.  
`LLM_VERTICAL_SECOND_PASS` — (optional) Set to `true` or `1` to run a second validation pass; if it disagrees with the first, result is forced to HOME_INTERIOR.  
`LLM_VERTICAL_VISION_FALLBACK` — (optional) Set to `0` or `false` to disable. **Default on:** when the text model returns HOME_INTERIOR but the title/tags/vendor/description suggest luxury footwear, bags, or a known luxury house brand **and** the product has images, the server calls **GPT‑4o vision** on up to 4 images and can override to **LUXURY**.  
`OPENAI_VERTICAL_VISION_MODEL` — (optional) Vision model, default `gpt-4o`.

**Sold retention (optional)** — **Furniture (ecommerce) only.** After listings have been sold for **`FURNITURE_SOLD_RETENTION_DAYS`** (or legacy `SOLD_RETENTION_DAYS`; default **3**), each `/sync-all` run **deletes** the ecommerce product from Webflow; if DELETE is not supported, it **archives** as fallback (same helper as duplicate cleanup). **Luxury** is never part of retention: sold items stay in the **Recently Sold** category (and hidden from the main grid) via normal sync — no CMS sweep.  
`FURNITURE_SOLD_RETENTION_DAYS` — Preferred env name; default `3` (furniture only). `SOLD_RETENTION_DAYS` still works.  
`SOLD_RETENTION_DISABLE` — Set to `1` or `true` to turn off furniture retention (no delete/archive sweep).  
`LUXURY_SOLD_SINCE_FIELD_SLUG` — (optional) DateTime field slug on **luxury CMS** products for “Date sold.” Default **`date-sold`** (same as Webflow’s auto-slug for a field named **Date Sold**). Written whenever an item is marked sold and the field is empty or not a valid date; use env if your slug differs.

`FURNITURE_SOLD_SINCE_FIELD_SLUG` — (optional) DateTime field slug on **furniture ecommerce** products. Default **`date-sold`**. The sync **always fills** this when marking sold (or when `sold` is true and the date is empty); cleared when back in stock. **Ongoing** retention uses **only** this Webflow datetime (not `soldMarkedAt` in cache). One-time backfill can still fall back to Webflow `lastUpdated` / etc. if the field is empty.

**One-time sold backfill (first `/sync-all` after deploy)** — **Furniture only.** While `DATA_DIR/sold_retention_backfill_2026-04-02.done` does **not** exist, the server **deletes** (archive fallback) **sold** furniture listings whose **anchor date** is **on or before** the cutoff (default **2026-04-02** end of day UTC). Anchor = `FURNITURE_SOLD_SINCE_FIELD_SLUG` (`date-sold`) when set and parseable, else Webflow ecommerce product `lastUpdated` / `lastPublished` / `createdOn` (not `soldMarkedAt` in cache). Items with **no** parseable anchor are skipped (`sold_retention.backfill_skip_no_anchor`). After the pass, it writes the marker file; **delete that file** to run another backfill.  
`SOLD_BACKFILL_BEFORE_DATE` — Optional `YYYY-MM-DD` (default `2026-04-02`).  
`SOLD_BACKFILL_DISABLE` — Set to `1` or `true` to skip the one-time backfill only.  
`SOLD_BACKFILL_DONE_FILE` — Optional override path for the marker file.  
After the marker exists, only the normal **`SOLD_RETENTION_DAYS`** (default 3) furniture rule runs.

**Webflow sold sweep (each `/sync-all`)** — For every Webflow item that has a **Shopify product id** and is not already sold/archived: if that product is in the Shopify crawl with **first variant inventory ≤ 0**, mark sold in Webflow. If the id is **missing** from the crawl, the server **GETs** `/products/{id}.json`: **404** → mark sold; **active** with **qty ≤ 0** → mark sold; **active** with stock → skip. This is in addition to the “disappeared from cache” path for ids that used to be synced.

**Furniture categories (required for “Pick Categories” to be set)**  
Webflow ecommerce expects `category` to be an ItemRef (the 24-character hex ID of the category item from your Webflow Categories collection). Set one env var per category; the key is derived from the display name (spaces → `_`, `/` → `_`, uppercase, non‑alphanumeric removed):

| Display name    | Env variable                     |
|-----------------|-----------------------------------|
| Living Room     | `FURNITURE_CATEGORY_LIVING_ROOM`  |
| Dining Room     | `FURNITURE_CATEGORY_DINING_ROOM`  |
| Office Den      | `FURNITURE_CATEGORY_OFFICE_DEN`   |
| Rugs            | `FURNITURE_CATEGORY_RUGS`         |
| Art / Mirrors   | `FURNITURE_CATEGORY_ART_MIRRORS`  |
| Bedroom         | `FURNITURE_CATEGORY_BEDROOM`      |
| Accessories     | `FURNITURE_CATEGORY_ACCESSORIES`  |
| Outdoor / Patio | `FURNITURE_CATEGORY_OUTDOOR_PATIO`|
| Lighting        | `FURNITURE_CATEGORY_LIGHTING`     |

Example: `FURNITURE_CATEGORY_LIVING_ROOM=507f1f77bcf86cd799439011` (use the real ID from Webflow). If a variable is missing, that category is not sent and the product will show no category in Webflow.

**Automatic category lookup:** The script now loads category IDs from Webflow at the start of each sync: it fetches your site's Collections, finds the **Categories** collection, and builds a map from category name to item ID. So if your Webflow Categories have items named exactly **Living Room**, **Dining Room**, **Office Den**, **Rugs**, **Art / Mirrors**, **Bedroom**, **Accessories**, **Outdoor / Patio**, and **Lighting**, you don't need to set any of the env vars above—categories will be assigned automatically. Env vars are only a fallback if the API fails or a name doesn't match.

## Behavior

- **Vertical detection:** LLM-based (GPT): product title, description, vendor, tags, product type → `LUXURY` or `HOME_INTERIOR` (mapped to `luxury` / `furniture`). Furniture-word matching uses **whole words** (avoids “table” inside “vegetable”, “mirror” inside “mirrored leather”). Strong luxury signals in title/type/tags (boots, mules, satchels, etc.) stay **LUXURY**. Optional **vision fallback** (GPT‑4o + product images) upgrades to LUXURY when text classification is wrong for obvious shoes/handbags. Confidence < 0.65 or parse failure → HOME_INTERIOR. Optional second-pass validation can override LUXURY to HOME_INTERIOR on disagreement.
- **Luxury:** Syncs to Luxury Webflow collection. SOLD → **Recently Sold** + **show-on-webflow: false**, plus **`date-sold`** (or `LUXURY_SOLD_SINCE_FIELD_SLUG`) set to now if the date field is empty or invalid. Category from luxury keywords.
- **Furniture:** Syncs to Furniture Webflow collection. SOLD → `sold: true`, item stays visible. Category from furniture keywords (fallback: Accessories). Dimensions (weight + optional metafields) and `dimensions_status` (present | missing) written when applicable.
- **Inventory → sold:** When the **first variant** goes from in stock to **0** (or negative), Webflow is marked sold on the next sync (`shouldMarkSoldTransition` + `shopifyHash` includes qty). String quantities from Shopify are normalized. If Webflow is wrong but cache says 0, `repair_sold` still PATCHes.
- **Shopify write-back:** `custom.department` (parent: "Furniture & Home" or "Luxury Goods"), `custom.category` (child: e.g. Living Room, Handbags), `custom.vertical`, `custom.dimensions_status` (furniture), vendor. Use these metafields in Shopify collection rules (e.g. Department is equal to Luxury Goods, Luxury Goods is equal to Handbags).
- **No duplicates:** Cache stores `webflowId` and `vertical` per Shopify product; lookup uses the correct collection. If the same item would appear in multiple places we archive the duplicate: (1) **Cache said Furniture, we now detect Luxury** → archive from Furniture, re-sync to Luxury, send email, **throw**. (2) **No cache but we're creating in Luxury** → we first check the Furniture collection for the same Shopify product ID; if found (e.g. item was added before or cache was lost), we archive it from Furniture, send email, then create in Luxury. So items like bags/clutches that were wrongly in Furniture get archived and removed when you run a full sync.
- **Disappeared products:** Marked SOLD in the same collection (using cached vertical).
- **Qty 0 vs Webflow:** If Shopify inventory is 0 but Webflow is not in sold state (e.g. cache had `lastQty: 0` so the server used to hit `skip_unchanged`), the sync now **repairs** sold state (`sync_product.repair_sold`) instead of skipping.
- **Long-sold furniture removal:** One-time **April 2 (configurable) backfill** deletes old **sold furniture** (archive fallback); **luxury** is unchanged (Recently Sold). After the marker file exists, **furniture** sold listings older than `SOLD_RETENTION_DAYS` (default **3**) are removed the same way on each `/sync-all`.
- **Webflow sold sweep:** Any listing with a Shopify id is aligned to Shopify: **0 qty** or **product gone/archived/draft** → mark sold (see env section above).

---

Legacy: POST `/webflow-sync` to create a Webflow CMS item (single-item). JSON example:
```json
{
  "name": "Test Bag",
  "price": 600,
  "brand": "Fendi",
  "description": "Gorgeous micro baguette",
  "shopifyProductId": "12345",
  "shopifyUrl": "https://shopify.com/products/xyz",
  "featuredImage": "https://...jpg",
  "images": [
    { "url": "https://...1.jpg", "alt": "" },
    { "url": "https://...2.jpg", "alt": "" }
  ]
}
```

