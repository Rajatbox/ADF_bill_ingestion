# Vesyl - Additional Reference

## Carrier classification

Aggregator (same bucket as EasyPost, Shippo, Eliteworks, FlavorCloud). Vesyl routes shipments through underlying carriers (OSMWorldwide, USPS, ParcelSelect, UPS, etc.). The underlying carrier is exposed in the CSV `carrier` column and is stored on `billing.vesyl_bill.integrated_carrier`, then auto-discovered into `dbo.carrier` by `Sync_Reference_Data.sql` Block 0 and FK'd on `dbo.shipping_method.integrated_carrier_id`.

## Schema anchor

`billing.vesyl_bill` is a **strict column subset of `billing.easypost_bill`**:

- Omitted: `carbon_offset_fee` (not in Vesyl source), `carrier_account_id` (no analog).
- NOT added (intentionally dropped from early proposals): `billing_weight_oz`, `insured_value`, `reference`, `in_transit_days`, `is_return`, `refund_status`.
- `billing.delta_vesyl_bill` is 1:1 with the CSV (all 53 columns, all VARCHAR) for traceability. This is deliberate - delta is staging and the convention is zero loss at the raw layer.

## Unit assumptions (hardcoded)

Vesyl's CSV has NO weight UOM column and NO dimension UOM column. The transform hardcodes:

- `weight` -> OZ
- `length` / `width` / `height` -> IN

These assumptions are documented inline in `Insert_ELT_&_CB.sql` and `Insert_Unified_tables.sql`. If Vesyl ever changes export units, the fix is a single CASE expression in `Insert_ELT_&_CB.sql` Step 2 - not a schema change.

## Dollar-formatted fee columns

Three fee columns in the Vesyl export arrive as currency strings, NOT plain decimals:

| Column          | Example value   | Handling                                     |
|-----------------|-----------------|----------------------------------------------|
| `label_fee`     | `"$0.00 "`      | `REPLACE($, '')` + `TRIM` before CAST        |
| `postage_fee`   | `"$6.87 "`      | `REPLACE($, '')` + `TRIM` before CAST        |
| `insurance_fee` | `""` (or `"$X"`)| `REPLACE($, '')` + `TRIM` before CAST        |
| `rate`          | `"6.87"`        | Plain decimal - direct CAST (no strip)       |

Fail-fast CAST is enforced; malformed values (not `$X.YY `) will THROW.

## Invoice synthesis

One synthetic `carrier_bill` per file (aggregator convention):

- `bill_number`   = `'Vesyl_' + FORMAT(MAX(created_at), 'yyyy-MM-dd')`
- `bill_date`     = `CAST(MAX(created_at) AS DATE)`
- `account_number` = `NULL` (no Vesyl account identifier in export — see "Account validation" below)
- `file_id`       = `@File_id`
- `total_amount`  = `SUM(CASE WHEN UPPER(TRIM(carrier)) = 'USPS' THEN postage_fee_stripped ELSE rate END)` — per-sub-carrier split (see "Charge mapping")
- `num_shipments` = `COUNT(tracking_code)`

Idempotency: `WHERE cb.file_id = @File_id`.

## Charge mapping

Simplified narrow format via CROSS APPLY, **3 charge types** (NO Unknown Charges):

| Charge Name   | Source column                                                                 | Freight flag | Category     |
|---------------|-------------------------------------------------------------------------------|--------------|--------------|
| Base Rate     | `CASE WHEN UPPER(TRIM(integrated_carrier)) = 'USPS' THEN postage_fee ELSE rate END` | 1 | Other (11)   |
| Label Fee     | `label_fee`                                                                   | 0            | Other (11)   |
| Insurance Fee | `insurance_fee`                                                               | 0            | Other (11)   |

**Base Rate source follows carrier split** (verified on Oct-26 file, 34,517 rows):

| Sub-carrier (`integrated_carrier`) | Rows   | `postage_fee` behavior   | `rate` behavior | Authoritative column |
|------------------------------------|--------|--------------------------|-----------------|----------------------|
| OSMWorldwide                        | 31,556 | `$0.00` on 100% of rows  | `> 0`           | `rate`               |
| USPS                                | 2,961  | equals `rate` on 100%    | `> 0`           | `postage_fee`        |

A new sub-carrier appearing later (ParcelSelect, etc.) will default to `rate` via the CASE ELSE branch — safest fallback given OSMWorldwide behavior.

- Zero-value charges filtered (`amount <> 0`).
- `refund_status` is kept in the delta table for audit but is NOT carried into `billing.vesyl_bill` and does NOT drive negative charges.
- `postage_fee - rate` is NOT emitted as "Unknown Charges".

## Account validation

Vesyl's CSV has **no reliable per-row account identifier**:

- `to_company` — 29,565 distinct values across 34,517 rows (end-customer households); unusable.
- `from_company` — 2 values: `"DIME 801 Facility"` on 99.4% of rows, blank on the rest; shipper-side only, won't survive a non-DIME tenant.
- `reference`, `reporting_field` — entirely blank in the sample.
- `from_address_id`, `to_address_id` — opaque GUID-like IDs, not tenant-identifying.

**Resolution**: hardcoded in `Parent_bill_Ingestor.ValidateCarrierInfo` the same way `vanlo` → `'FALCON'` and `usps_modern` → `'Shiphero'` do:

```sql
WHEN @InputCarrier = 'vesyl' THEN 'Vesyl'
```

The ADLS path's account segment must therefore be literal `Vesyl` (i.e. `/carrier-bills/blobs/{env}/vesyl/Vesyl/{file}.csv`). Revisit if Vesyl ever exposes a per-row account/merchant ID column, OR if we onboard a second Vesyl tenant that needs isolation.

## Aggregator pattern specifics

- Null-tracking filter in `Insert_ELT_&_CB.sql` Step 1 and Step 2 (rows without `created_at` or `tracking_code` skipped). Vesyl never produces account-level service charges.
- NO `'Service_charges'` sentinel join in `Insert_Unified_tables.sql` Part 2 (aggregator convention).

---

## Open questions for stakeholders

### 1. ~~`rate` vs `postage_fee` discrepancy~~ — RESOLVED

Confirmed per-sub-carrier split (verified across all 34,517 rows of Oct-26 file): OSMWorldwide uses `rate` (postage_fee is always $0), USPS uses `postage_fee` (which equals `rate`). Implemented via CASE on `integrated_carrier` in both `Insert_ELT_&_CB.sql` (bill total) and `Insert_Unified_tables.sql` (Base Rate charge). ParcelSelect / any new sub-carrier defaults to `rate`.

### 2. OSMWorldwide dim-weight (`billing_weight`)

Vesyl exposes a `billing_weight` string column (e.g. `"2 LB"`, `"4 OZ"`) that's populated almost exclusively for OSMWorldwide rows and represents the carrier's dim-charged weight. The current transform ignores it and uses the actual `weight` (OZ) column as `billed_weight_oz`. If stakeholders want OSMWorldwide shipments to show the dim-charged weight in `shipment_attributes`, we'll need to parse the string and prefer it over `weight` when present.
