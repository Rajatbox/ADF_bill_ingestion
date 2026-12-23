# Shiptrac Carrier - Business Reference

## Overview

Shiptrac is a US-domestic parcel reseller that rides on top of USPS infrastructure.
Behind the scenes the service is fulfilled by multiple underlying USPS product lines
(Parcel Select, Priority Mail, etc.), but the bill does **not** expose a reliable
per-row identifier for which underlying carrier handled a given shipment, so we
model Shiptrac as a single **direct carrier** in `dbo.carrier` and record the
underlying USPS service in the `shipping_service` column only.

- **Format:** Narrow CSV, one row per shipment. 33 columns.
- **Grain:** One row per `Tracking Number` per `Invoice Number`.
- **Account-level charges:** None observed in the sample. All charges are
  per-shipment. The `Service_charges` sentinel-join pattern used by UPS / DHL /
  FedEx / UniUni / Bukuship / Veho is intentionally NOT applied - see
  `docs/service_charges_plan.md` for when that pattern is required.

---

## CSV Format Summary

| # | CSV Column | Mapped To | Notes |
|---|------------|-----------|-------|
| 1 | Invoice Number | `carrier_bill.bill_number` | Grouping key |
| 2 | Account | `carrier_bill.account_number` | e.g. "Product Society" |
| 3 | Invoice date | `carrier_bill.bill_date` | CAST to DATE |
| 4 | Due date | *(not stored)* | Not currently used downstream |
| 5 | Total Invoice (USD) | `carrier_bill.total_amount` | `MAX()` - value repeated per row |
| 6 | Tracking Number | `shiptrac_bill.tracking_number` | Business key |
| 7 | Pickup Location | *(dropped)* | Always empty in sample |
| 8 | Client | *(dropped)* | Always empty in sample |
| 9 | Reference | `shiptrac_bill.reference` | Downstream reconciliation hint (USPS PIC alt-form) |
| 10 | Date Label Created | `shiptrac_bill.date_label_created` | Also used as `shipment_attributes.shipment_date` |
| 11 | Shipping service | `shiptrac_bill.shipping_service` | e.g. "Parcel Select / NONCONSTANDARD" |
| 12 | Order Status | *(dropped)* | Always empty in sample |
| 13 | Zone | `shiptrac_bill.zone` | VARCHAR(50); copied to `destination_zone` |
| 14 | Base Rate (USD) | `shiptrac_bill.base_rate` | -> charge: Base Rate |
| 15 | Delivery Area Surcharge(DAS) (USD) | `shiptrac_bill.das_amount` | -> charge: Delivery Area Surcharge |
| 16 | Fuel Surcharge (USD) | `shiptrac_bill.fuel_surcharge` | -> charge: Fuel Surcharge |
| 17 | Additional Surcharges (USD) | `shiptrac_bill.additional_surcharges` | -> charge: Additional Surcharge |
| 18 | Additional Surcharge Details | `shiptrac_bill.additional_surcharge_details` | Free text; e.g. "Peak Season Surcharge: 0.4" |
| 19 | Total Charge (USD) | `shiptrac_bill.total_charge` | Should equal sum of the 4 charges; used for reconciliation |
| 20 | Length | `shiptrac_bill.length` | Assumed inches |
| 21 | Width | `shiptrac_bill.width` | Assumed inches |
| 22 | Height | `shiptrac_bill.height` | Assumed inches |
| 23 | Entered Weight | `shiptrac_bill.entered_weight` | Customer-declared |
| 24 | Billable Weight | `shiptrac_bill.billable_weight` | Used for OZ conversion |
| 25 | Weight Units | `shiptrac_bill.weight_units` | LBS / KG / OZ |
| 26 | Address line 1 | `shiptrac_bill.address_line_1` | |
| 27 | Address line 2 | `shiptrac_bill.address_line_2` | |
| 28 | City | `shiptrac_bill.city` | |
| 29 | State | `shiptrac_bill.state` | |
| 30 | Pincode | `shiptrac_bill.pincode` | US ZIP+4 |
| 31 | Date of Charge | `shiptrac_bill.date_of_charge` | |
| 32 | Warehouse | *(dropped)* | Always empty in sample |
| 33 | Charge Type | *(dropped)* | Always empty in sample |

Dropped columns (`Pickup Location`, `Client`, `Order Status`, `Warehouse`,
`Charge Type`) are always empty in the observed export, but their raw values are
preserved in `billing.delta_shiptrac_bill` if they ever start arriving populated.

---

## Charge Mapping

Shiptrac's narrow CSV has exactly 4 named charge columns. All are categorized as
**Other (`charge_category_id = 11`)** per Design Constraint #11 (only `Adjustment`
and `Other` have defined category IDs - no inventing new ones).

| CSV Column | charge_name | freight | charge_category_id |
|------------|-------------|---------|---------------------|
| Base Rate (USD) | `Base Rate` | 1 | 11 (Other) |
| Delivery Area Surcharge(DAS) (USD) | `Delivery Area Surcharge` | 0 | 11 (Other) |
| Fuel Surcharge (USD) | `Fuel Surcharge` | 0 | 11 (Other) |
| Additional Surcharges (USD) | `Additional Surcharge` | 0 | 11 (Other) |

The `Additional Surcharge Details` text column (e.g. `"Peak Season Surcharge: 0.4"`)
is **not** parsed into separate charge types - the lump sum stays under the single
`Additional Surcharge` bucket and the detail string is preserved on
`shiptrac_bill.additional_surcharge_details` for human lookup.

Charges with NULL or zero amount are skipped during the unpivot
(`WHERE charges.amount IS NOT NULL AND charges.amount <> 0`).

---

## Unit Conversions

### Weight -> Ounces (OZ)

| CSV `Weight Units` | Conversion |
|--------------------|------------|
| `LB` or `LBS` | `billable_weight * 16` |
| `KG` | `billable_weight * 35.274` |
| `OZ` or `OZS` | pass-through |
| NULL / unknown | NULL |

Applied to `billable_weight` only - `entered_weight` is stored raw for debugging
and is not surfaced to the unified layer.

### Dimensions -> Inches (IN)

The Shiptrac CSV has **no dimension unit column**. All sample rows carry small
US-parcel-sized values consistent with inches, so `length` / `width` / `height`
are passed straight through to `billed_length_in` / `billed_width_in` /
`billed_height_in` without conversion.

If a future feed starts emitting CM/MM, add a dimension-unit column to
`billing.shiptrac_bill` and swap the pass-through for the standard CASE from
`.cursor/rules/design-constraints.mdc` section 7.

---

## Tables

### Staging (Delta) Table
`billing.delta_shiptrac_bill` - 1:1 with the 33-column CSV, all VARCHAR(255) NULL.

### Normalized Table
`billing.shiptrac_bill` - typed, linked to `carrier_bill` via `carrier_bill_id`.
Includes `reference` (for potential USPS PIC reconciliation) and
`additional_surcharge_details` (free-text explanation of `Additional Surcharges`).
Excludes columns always empty in the sample export (`pickup_location`, `client`,
`order_status`, `warehouse`, `charge_type`).

### Reference Rows Seeded
`dbo.shipping_method` - one row per distinct `Shipping service` value (e.g.
`"Parcel Select / NONCONSTANDARD"`, `"Priority Mail / NONCONSTANDARD"`),
dynamically discovered from each file.

`dbo.charge_types` - 4 fixed rows seeded by `Sync_Reference_Data.sql`:
`Base Rate`, `Delivery Area Surcharge`, `Fuel Surcharge`, `Additional Surcharge`.

---

## Validation Test

```sql
DECLARE @File_id INT = /* test file_id */;

WITH file_total AS (
    SELECT SUM(cb.total_amount) AS expected
    FROM billing.carrier_bill cb
    WHERE cb.file_id = @File_id
),
charges_total AS (
    SELECT SUM(sc.amount) AS actual
    FROM billing.shipment_charges sc
    JOIN billing.carrier_bill cb ON cb.carrier_bill_id = sc.carrier_bill_id
    WHERE cb.file_id = @File_id
)
SELECT
    expected,
    actual,
    ABS(expected - actual) AS difference,
    CASE WHEN ABS(expected - actual) < 0.01 THEN 'PASS' ELSE 'FAIL' END AS result
FROM file_total, charges_total;
```

A `PASS` means every line-item charge in the file was captured and the four
`charge_name` buckets fully explain `Total Invoice`.

---

## Key Business Rules

1. **Direct Carrier Model.** Despite being a reseller that rides USPS, Shiptrac
   is a single `dbo.carrier` row. The underlying USPS product lives in
   `shipping_service` and `shipment_attributes.shipping_method` - not as a
   separate carrier record. `integrated_carrier_id` is left NULL.
2. **Invoice Grouping.** One `carrier_bill` row per `Invoice Number` per file.
   `Total Invoice` is repeated across every source row for the same invoice;
   `MAX()` extracts the single file-stated total without double counting.
3. **No Account-Level Charges.** No null-tracking rows observed; aggregator-style
   per-shipment join is used for `shipment_charges`. If this changes, add the
   `Service_charges` sentinel-join pattern to Part 2 of
   `Insert_Unified_tables.sql` and update
   `docs/carriers/aggregators.md`.
4. **No Multi-Piece / Void / Correction Handling.** No reference stored
   procedure was provided and the sample feed has no corrections or void rows,
   so this transform does not implement weighted-split, negation, or amend
   logic. If those cases appear, revisit Design Constraint #6 (view-based cost)
   and the `shipment_charges` idempotency key.
5. **Charge Category.** All 4 Shiptrac charges fall under `Other` (11). No
   `Adjustment (16)` branch because no adjustment column exists in the feed.
6. **Dimension Unit Assumption.** Inches assumed - not stated in CSV.
7. **Duplicate Prevention.** File-based idempotency via `file_id` in
   `carrier_bill`; line-item re-run blocked by `NOT EXISTS` on `carrier_bill_id`
   (Design Constraint #9).

---

## Open Assumptions

- **Dimension unit** is assumed inches; confirm with Shiptrac if any international
  volume starts flowing (that would be the most likely vector for CM).
- **Reference column** holds a longer USPS-PIC-adjacent string
  (e.g. `420967909261290367782800006893`) that may be useful for
  reconciliation against the USPS EPS feed (`billing.delta_usps_bill`). Not
  currently joined - stored raw on `shiptrac_bill.reference` for future use.
- **Additional Surcharge Details** is free-text and may contain multiple
  surcharge names colon-separated in the future. Currently stored verbatim; if
  per-surcharge granularity becomes needed, parse this column in a follow-up
  migration rather than forcing distinct `charge_name` rows here.
