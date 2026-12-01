import assert from "node:assert/strict";
import test from "node:test";
import fs from "node:fs";
import {
  buildWrongSiteEmail,
  intakeTaxonomyFieldsMockHtml,
  intakeTaxonomyImagePath,
  loadIntakeTaxonomyImageAttachment,
  WRONG_SITE_EMAIL_SUBJECT,
} from "../lib/wrongSiteEmail.js";

test("wrong-site email is Intake-first with numbered steps and taxonomy field labels", () => {
  const email = buildWrongSiteEmail({
    productTitle: "Wine cabinet",
    shopifyProductId: "9846628385027",
    previousVertical: "luxury",
    detectedVertical: "furniture",
    removedId: "wf-123",
  });
  assert.equal(email.subject, WRONG_SITE_EMAIL_SUBJECT);
  assert.match(email.text, /What to do \(Intake only/i);
  assert.match(email.text, /1\. Open the Intake app/i);
  assert.match(email.text, /Business vertical/i);
  assert.match(email.text, /Website categories/i);
  assert.match(email.text, /Click Save/i);
  assert.match(email.text, /auto-syncs Shopify/i);
  assert.match(email.text, /Do not fix placement by editing a Traxia title/i);
  assert.equal(/update the product in Traxia/i.test(email.text), false);

  assert.match(email.html, /<h1[^>]*>Product was on the wrong site/i);
  assert.match(email.html, /<ol/i);
  assert.match(email.html, /Business vertical/i);
  assert.match(email.html, /Website categories/i);
  assert.match(email.html, /Do <strong>not<\/strong> fix placement in Traxia/i);
  assert.match(email.html, /Wine cabinet/);
});

test("wrong-site email includes HTML mock of the three Intake taxonomy dropdowns", () => {
  const mock = intakeTaxonomyFieldsMockHtml();
  assert.match(mock, /Business vertical/i);
  assert.match(mock, /Category/i);
  assert.match(mock, /Website categories/i);
  const email = buildWrongSiteEmail({ productTitle: "Wine cabinet", previousVertical: "furniture" });
  assert.match(email.html, /Business vertical/i);
  assert.match(email.html, /CABINET/);
});

test("wrong-site email embeds the annotated Intake screenshot as a CID attachment", () => {
  assert.equal(fs.existsSync(intakeTaxonomyImagePath()), true);
  const attachment = loadIntakeTaxonomyImageAttachment();
  assert.ok(attachment);
  assert.equal(attachment.contentId, "intake-taxonomy-dropdowns");
  assert.ok(Buffer.isBuffer(attachment.content) && attachment.content.length > 1000);

  const email = buildWrongSiteEmail({
    productTitle: "Stuffed Santa",
    previousVertical: "furniture",
    detectedVertical: "luxury",
  });
  assert.equal(email.attachments.length, 1);
  assert.match(email.html, /cid:intake-taxonomy-dropdowns/);
  assert.match(email.html, /Where to click in Intake/i);
});
