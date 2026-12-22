# eHub - Additional Reference (Design Notes)

Context notes for the eHub transform scripts that aren't obvious from the SQL
itself. Primarily for future maintainers investigating ingestion issues.

---

## 1. Hardcoded unit assumptions (CRITICAL)

**eHub's CSV has NO unit-of-measure columns.** The sample bill does not expose
weight or dimension units anywhere. The transform scripts therefore hardcode
the following:

| Field                | Actual Unit | Conversion Applied                                 |
|----------------------|-------------|----------------------------------------------------|
| `Parcel Weight`      | **OZ**      | pass-through (staging column `shipment_weight_lbs` is misnamed) |
| `Parcel Length`      | **inches**  | pass-through                                       |
| `Parcel Width`       | **inches**  | pass-through                                       |
| `Parcel Height`      | **inches**  | pass-through                                       |

### Why OZ for weight

Validated against the dime production DB (Nov 2026) by joining
`billing.ehub_bill` to `dbo.shipment_package` on `tracking_number` and
comparing the raw `Parcel Weight` against the WMS (Deposco) authoritative
`actual_weight_oz`:

| Metric                                    | Result       |
|-------------------------------------------|--------------|
| Matched rows                              | **26,166**   |
| Raw eHub value == WMS oz (within 0.01)    | **26,166 (100%)** |
| Raw × 16 == WMS oz                        | **0**        |
| Avg raw eHub Parcel Weight                | 23.46        |
| Avg WMS actual_weight_oz                  | 23.46        |

Every row matches to 4 decimals. Example: tracking `UUS6C12480438250703`
shows Parcel Weight = 20.00 in eHub, which equals WMS 20.00 oz = 1.25 lb in
Deposco. Not a single row matches the previous "assumed LBS × 16" model.

### Prior wrong assumption (fixed)

An earlier version of this transform assumed `Parcel Weight` was in pounds
and multiplied by 16 to get ounces. That 16x-inflated every eHub
`billed_weight_oz` row and accounted for ~25,976 of the 26,935 weight
discrepancies flagged for dime in November 2026. The rationale at the time
(small-parcel values 2-20 "match pounds") was wrong - those values were
ounces all along.

### Why inches for dimensions

Values of 7-30 for Length/Width/Height match typical US parcel inch
dimensions. If the source were cm, we would see 15-75+ - inconsistent with
the observed distribution.

### Risk / future action

**If a new eHub tenant exports metric data (kg, cm), this transform will
silently over/under-count by a large factor.** Before onboarding any
non-US-origin account:

1. Validate the OZ/IN assumption against WMS actual_weight_oz for a
   representative sample, OR
2. Ask eHub to add UOM columns to the export (preferred), OR
3. Fork this transform with explicit unit handling.

### Column naming debt

`billing.ehub_bill.shipment_weight_lbs` still carries a `_lbs` suffix even
though it stores ounces. Renaming requires a schema migration; deferred to
avoid conflating this data fix with a rename refactor.

---

## 2. Meter Cost is intentionally DROPPED

`Meter Cost` (CSV column 33) is retained in `billing.delta_ehub_bill` for
audit staging but is NOT propagated to `billing.ehub_bill` or
`billing.shipment_charges`.

### Evidence

In the Oct-26 sample (11,491 rows), `Meter Cost` equals `Shipping Cost` in
**100% of rows**. It's a duplicate column from the eHub export schema -
likely a vestige of their internal cost-vs-price model where they happen to
sell at cost for this tenant.

### Consequence

Do NOT emit a second shipment_charges row for Meter Cost. Doing so would
double the billed total and break reconciliation. If a future tenant shows
non-zero divergence between Meter Cost and Shipping Cost, revisit this
decision - Meter Cost could then represent a real margin / cost leg worth
capturing.

---

## 3. Reconciliation gap (operational visibility, NOT billing recon)

eHub's single-charge-per-shipment export means we store one lump-sum
`Base Rate` row in `shipment_charges` per tracking number. The downstream
carrier (UniUni in the Oct-26 sample) issues its OWN invoice with:

- Base freight
- Fuel surcharge
- DAS / residential surcharges
- Zone-based adjustments
- Dim-weight corrections, etc.

**We cannot reconcile the eHub-ingested charge against the UniUni invoice
line-by-line.** The `shipment_charges` table will show a single amount per
shipment - not a per-surcharge breakdown.

### Why this is acceptable

This source feeds operational visibility (which shipments, which downstream
carrier, what was DIME charged by eHub). It is NOT the source of truth for
billing reconciliation. The true carrier invoice (from UniUni direct, when/if
that integration lands) is the reconciliation anchor.

### Documented in

`docs/carriers/aggregators.md` under the `## eHub` section.

---

## 4. Synthetic bill_number per file (Eliteworks pattern)

eHub exports contain no invoice number column. We synthesize one per file:

```
bill_number    = 'eHub_' + FORMAT(MAX([Ship date]), 'yyyy-MM-dd')
bill_date      = CAST(MAX([Ship date]) AS DATE)
total_amount   = SUM(CAST([Shipping Cost] AS DECIMAL(18,2)))
num_shipments  = COUNT([Tracking Number])
account_number = MAX([Account Reference])   -- e.g. "DIME"
file_id        = @File_id
```

Idempotency is enforced by `(carrier_id, file_id)` on `billing.carrier_bill` -
rerunning the same file will no-op.

---

## 5. Downstream carrier (`Carrier` column) handling

The CSV's `Carrier` column names the downstream last-mile carrier (UniUni in
the Oct-26 sample). This is stored in `billing.ehub_bill.integrated_carrier`
and then propagated via:

- `Sync_Reference_Data.sql` Block 0 -> auto-discovers into `dbo.carrier` with
  `is_aggregator = 0`.
- `Sync_Reference_Data.sql` Block 1 -> `dbo.shipping_method` scoped to
  `(eHub carrier_id, Service, integrated_carrier_id)`.
- `Insert_Unified_tables.sql` Part 1 -> resolves `integrated_carrier_id` on
  `shipment_attributes` via the shipping_method lookup.

Same hierarchy as Eliteworks. Customer-facing invoicing will display the
integrated carrier name (UniUni), not eHub - per the aggregator model in
`docs/carriers/aggregators.md`.

---

## 6. `Last Tracking Event Code` - stored on ehub_bill only

Six observed values in the Oct-26 sample:

| Code            | Meaning                           |
|-----------------|-----------------------------------|
| EH_DELIVERED    | Delivered                         |
| EH_TRANSIT      | In transit                        |
| EH_RETURNED     | Returned                          |
| EH_MANIFSTED    | Manifested (eHub typo in source)  |
| EH_OUT_DLVRY    | Out for delivery                  |
| EH_UNKNOWN      | Unknown                           |

Stored on `billing.ehub_bill.last_event_code`. NOT propagated to
`shipment_attributes` or `shipment_charges` (no equivalent column in the
unified layer - `shipment_status` on `ehub_bill` already carries the
high-level `Status` column).

---

## 7. CSV column inventory (37 columns)

Preserved 1:1 in `billing.delta_ehub_bill` as `VARCHAR` for raw audit.

| #  | Column                           | Delta? | ehub_bill                            |
|----|----------------------------------|--------|--------------------------------------|
| 1  | Account Reference                | yes    | account_number (via carrier_bill)    |
| 2  | Sender Company                   | yes    | no                                   |
| 3  | Sender Name                      | yes    | no                                   |
| 4  | Sender Address1                  | yes    | no                                   |
| 5  | Sender Address2                  | yes    | no                                   |
| 6  | Sender City                      | yes    | no                                   |
| 7  | Sender State                     | yes    | no                                   |
| 8  | Sender Postal Code               | yes    | from_postal                          |
| 9  | Sender Country                   | yes    | no                                   |
| 10 | Recipient Company                | yes    | no                                   |
| 11 | Recipient Name                   | yes    | no                                   |
| 12 | Recipient Address1               | yes    | no                                   |
| 13 | Recipient Address2               | yes    | no                                   |
| 14 | Recipient City                   | yes    | to_city                              |
| 15 | Recipient State                  | yes    | to_state                             |
| 16 | Recipient Postal Code            | yes    | to_postal                            |
| 17 | Recipient Country                | yes    | to_country                           |
| 18 | Status                           | yes    | shipment_status                      |
| 19 | Created at                       | yes    | no                                   |
| 20 | Ship date                        | yes    | shipment_date + bill_date            |
| 21 | Delivery date                    | yes    | no                                   |
| 22 | Carrier                          | yes    | integrated_carrier                   |
| 23 | Service                          | yes    | service_method                       |
| 24 | Tracking Number                  | yes    | tracking_number                      |
| 25 | Order Number                     | yes    | no                                   |
| 26 | Parcel Weight (LBS, assumed)     | yes    | shipment_weight_lbs                  |
| 27 | Parcel Length (IN, assumed)      | yes    | package_length_in                    |
| 28 | Parcel Width (IN, assumed)       | yes    | package_width_in                     |
| 29 | Parcel Height (IN, assumed)      | yes    | package_height_in                    |
| 30 | Label Text1                      | yes    | no                                   |
| 31 | Label Text2                      | yes    | no                                   |
| 32 | Shipping Cost                    | yes    | charged_amount + platform_charged    |
| 33 | Meter Cost                       | yes    | **DROPPED** (see section 2)          |
| 34 | Package Type                     | yes    | no                                   |
| 35 | Price Group                      | yes    | zone                                 |
| 36 | Last Tracking Event Code         | yes    | last_event_code                      |
| 37 | Last Tracking Event Description  | yes    | no                                   |
