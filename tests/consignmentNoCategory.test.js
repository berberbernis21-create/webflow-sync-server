import test from "node:test";
import assert from "node:assert/strict";
import { validateConsignmentSubmission } from "../lib/consignmentValidation.js";

const baseBody = (items) => ({
  customerName: "Test Person",
  customerEmail: "test@example.com",
  customerPhone: "4805551212",
  termsAcknowledged: "true",
  items: JSON.stringify(items),
});

const photos = new Map([[1, [{ fieldname: "item_1_photos" }]]]);

test("submission without a category is accepted", () => {
  const result = validateConsignmentSubmission(
    baseBody([{ itemNumber: 1, itemName: "Dining table", brand: "Unknown", condition: "Good" }]),
    photos
  );
  assert.equal(result.ok, true);
});

test("brand is still required", () => {
  const result = validateConsignmentSubmission(
    baseBody([{ itemNumber: 1, itemName: "Dining table", condition: "Good" }]),
    photos
  );
  assert.equal(result.ok, false);
  assert.match(result.error, /brand or maker is required/);
});
