# Ontrac Carrier - Business Reference

## Overview
Ontrac (now part of LaserShip/OnTrac) is a direct US regional parcel carrier serving the West, Midwest, Mid-Atlantic, and Southeast. Billing data arrives as a wide-format CSV: one row per tracking number, 71 columns including 31 pivoted surcharge columns and a `Total Charges` summary.

The sample bill (`26DCSX1030`, billed 2026-10-24) contains 118 shipment rows with no invoice-header row — invoice totals are derived at ELT time.

---

## CSV Format

- **Grain**: one row per tracking number
- **Rows**: 118 in sample
- **Columns**: 71 (28 shipment attributes + 31 surcharge columns + 3 derived charges + fuel)
- **No account-level rows** observed, but the direct-carrier `Service_charges` sentinel pattern is wired in so any future null-tracking rows (payment fees, billing adjustments) flow through automatically.

### Invoice-level fields (derived, no header row)

| Target column (`carrier_bill`) | Source | Aggregation |
|---|---|---|
| `bill_number` | Invoice Number | GROUP BY |
| `bill_date` | Billing Date | MAX |
| `total_amount` | Total Charges | SUM |
| `num_shipments` | — | COUNT(*) |
| `account_number` | Customer Account | MAX |

### Shipment identity

| Field | Notes |
|---|---|
| Tracking Number | 15-char alphanumeric (e.g. `1LSDCSX001FL3T7`) — carrier-wide unique |
| Customer Order Number, Reference1, Reference2 | All blank in sample — reserved for shipper use |
| 3RD Party Account Number | Blank in sample |

### Physical attributes

- **Weight**: `Weight(lbs)` (actual) and `Billed Weight (lbs)` (what Ontrac charges on). Always **lbs** — no unit column.
- **Dimensions**: `Length/Width/Height(in)` (actual) and `Billed Length/Width/Height(in)`. Always **inches** — no unit column.
- **DIM Factor**: `194` in sample (standard for Ontrac).
- **Weight Source**: e.g. `Customer Weight`.

### Service & routing

| Field | Notes |
|---|---|
| Service Code | `RD` (Residential Delivery), `GD` (Ground), etc. Mapped to `shipping_method`. |
| Zone | 2–8, destination zone number (as TINYINT). |
| Ontrac Destination Facility Code | 4-char hub code (e.g. MKEE, CLVD, QUEN) |
| Residential, Return to Sender, Irregular Category | Y/N flags |
| Injection Postalcode | Injection facility ZIP (usually blank) |
| Proof of Delivery Name / DateTime | Signature + delivery timestamp |
| First Scan Date Time | First carrier scan |

---

## Charge Types (31 total)

Freight flag: **Service Charge is the only freight line**. All others are surcharges / accessorials / adjustments.

| Charge column | Category | `charge_category_id` | Freight |
|---|---|---:|:---:|
| Service Charge | Transportation | 15 | ✅ |
| Fuel Surcharge | Fuel | 8 | |
| Address Correction Surcharge | Correction/Compliance | 3 | |
| Shipping Charge Correction Audit Fee | Correction/Compliance | 3 | |
| Relabel Surcharge | Correction/Compliance | 3 | |
| Delivery Area Surcharge | Delivery Area Surcharge | 4 | |
| Extended Area Surcharge | Delivery Area Surcharge | 4 | |
| Residential Surcharge | Residential Surcharge | 14 | |
| Extra Piece Surcharge | Additional Handling | 1 | |
| Additional Handling Surcharge | Additional Handling | 1 | |
| Large Package Surcharge | Oversize/Dimensional | 12 | |
| Over Maximum Limits Surcharge | Oversize/Dimensional | 12 | |
| Delivery Intervention Required | Delivery Fees | 5 | |
| Partner Delivery Surcharge | Delivery Fees | 5 | |
| Signature Required | Delivery Fees | 5 | |
| Adult Signature Required | Delivery Fees | 5 | |
| Weekend Surcharge | Delivery Fees | 5 | |
| Demand Surcharge | Peak/Demand Surcharge | 13 | |
| Demand Additional Handling Surcharge | Peak/Demand Surcharge | 13 | |
| Demand Large Package Surcharge | Peak/Demand Surcharge | 13 | |
| Demand Over Maximum Limits Surcharge | Peak/Demand Surcharge | 13 | |
| On Call Pickup | Operational Fees | 10 | |
| Scheduled Pickup | Operational Fees | 10 | |
| Declared Value | Insurance | 9 | |
| Volume Rebate | Discount | 6 | |
| Volume Rebate 2 | Discount | 6 | |
| Volume Rebate 3 | Discount | 6 | |
| Late Fee | Billing Fees | 2 | |
| Missing PLD | Billing Fees | 2 | |
| Other Adjustments | Adjustment | 16 | |
| Miscellaneous Charges | Other | 11 | |

**Judgment calls** (documented so future audits don't re-litigate):
- **Volume Rebate 1/2/3 → Discount (6)** — rebates are negotiated price reductions, not post-fact corrections. Flip to Adjustment (16) if your contract treats them as true-ups.
- **Declared Value → Insurance (9)** — it's coverage the shipper pays for, not a handling fee.
- **Signature Required / Adult Sig → Delivery Fees (5)** — treated as delivery-time requirements, not handling. Could be argued as Additional Handling (1).
- **Late Fee / Missing PLD → Billing Fees (2)** — both are invoice-side penalties, not shipment charges.

---

## Unit Conversions

| Source | Target | Rule |
|---|---|---|
| `billed_weight_lbs` | `shipment_attributes.billed_weight_oz` | `× 16` (always lbs) |
| `billed_length_in` | `shipment_attributes.billed_length_in` | pass-through (always IN) |
| `billed_width_in`  | `shipment_attributes.billed_width_in`  | pass-through |
| `billed_height_in` | `shipment_attributes.billed_height_in` | pass-through |

No `CASE` unit branching needed — Ontrac CSV format is fixed.

---

## Pipeline Scripts

| # | Script | Purpose |
|---|--------|---------|
| 1 | `Insert_ELT_&_CB.sql` | Transactional: aggregate invoice summary into `carrier_bill`, then insert per-shipment rows into `ontrac_bill` |
| 2 | `Sync_Reference_Data.sql` | Discover new `service_code` → `shipping_method`; seed 31 Ontrac `charge_types` with correct category IDs |
| 3 | `Insert_Unified_tables.sql` | Project `ontrac_bill` into `shipment_attributes` (lbs→oz) and unpivot 31 charge columns into `shipment_charges` (sentinel join for null tracking) |

All three use `@Carrier_id` + `@File_id` parameters and filter by `cb.file_id = @File_id`.

---

## Validation Query

```sql
-- File total vs charges total (expect PASS with < $0.01 diff)
DECLARE @File_id INT    = /* set */;
DECLARE @Carrier_id INT = /* set */;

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
      AND sc.carrier_id = @Carrier_id
)
SELECT
    expected,
    actual,
    ABS(expected - actual) AS difference,
    CASE WHEN ABS(expected - actual) < 0.01 THEN 'PASS' ELSE 'FAIL' END AS result
FROM file_total, charges_total;
```

---

## Setup Checklist (per environment)

1. Run the DDL block in `schema.sql` for `billing.delta_ontrac_bill` and `billing.ontrac_bill`.
2. Seed `dbo.carrier`:
   ```sql
   INSERT INTO dbo.carrier (carrier_name, is_active, is_aggregator)
   SELECT 'Ontrac', 1, 0
   WHERE NOT EXISTS (SELECT 1 FROM dbo.carrier WHERE LOWER(carrier_name) = 'ontrac');
   ```
3. First pipeline run auto-seeds the 31 `charge_types` and discovered `shipping_method` rows (idempotent).
4. Wire the ADF transform pipeline (`add-carrier` skill, separate repo).
