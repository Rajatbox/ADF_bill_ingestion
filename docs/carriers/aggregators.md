# Aggregator Carriers

**Document Version:** 1.1
**Last Updated:** March 8, 2026
**Status:** Active

---

## Overview

### Business Context

3PL warehouses send shipments using multiple shipping aggregators such as:
- **Eliteworks**
- **EasyPost**
- **FlavorCloud**
- Other aggregator platforms

Each of these aggregators operates as a middleware layer that routes shipments through multiple underlying carriers (FedEx, UPS, USPS, DHL, etc.) based on rate optimization, service level requirements, or other business rules.

### Current Limitation

**The system currently treats Aggregator = Carrier + Shipping Method as a single entity.**

This approach creates the following challenges:

1. **Lack of Granular Visibility:**  
   3PL administrators cannot distinguish between:
   - Shipments sent via **Eliteworks → FedEx Ground**
   - Shipments sent via **EasyPost → FedEx Ground**

2. **Markup Configuration Constraints:**  
   3PLs need to configure different markup rules for the same carrier+method combination depending on the aggregator being used (e.g., different pricing agreements with each aggregator).

3. **Invoicing Requirement:**  
   While 3PL admins need full visibility into Aggregator + Carrier + Shipping Method for internal operations and markup configuration, **the final customer-facing invoice must NOT display the aggregator name** — only the actual carrier and shipping method should appear.

4. **Scalability Issue:**  
   As 3PLs integrate more aggregators, the current model cannot scale to support:
   - Multiple aggregators using the same carrier
   - Different markup strategies per aggregator
   - Accurate cost allocation and reporting

---

### Architecture

The solution introduces a **hierarchical carrier model** where aggregators are stored as carriers, and the actual fulfillment carrier is tracked separately in the shipping method.

#### Carrier Table

The Carrier table stores both aggregators and traditional carriers, with a flag to distinguish between them.

| Carrier ID | Carrier Name | Is Active | Is Aggregator |
|------------|--------------|-----------|---------------|
| 1          | FedEx        | Yes       | No            |
| 2          | UPS          | Yes       | No            |
| 3          | USPS         | Yes       | No            |
| 4          | DHL          | Yes       | No            |
| 5          | Eliteworks   | Yes       | **Yes**       |
| 6          | Passport     | Yes       | No            |
| 7          | EasyPost     | Yes       | **Yes**       |
| 8          | FlavorCloud  | Yes       | **Yes**       |
| 9          | Bukuship        | Yes       | **Yes**       |
| 10         | DHL eCommerce   | Yes       | No            |
| 11         | Landmark Global | Yes       | No            |

**Auto-Discovery:** Aggregator billing data may reference carrier names not yet in this table (e.g., a new last-mile carrier). Each aggregator's `Sync_Reference_Data.sql` runs a Block 0 INSERT-IF-NOT-EXISTS that discovers unknown `integrated_carrier` values from billing data and inserts them with `is_aggregator = 0`, `is_active = 1` before the shipping method sync executes. This ensures the downstream `integrated_carrier_id` FK resolves correctly without manual seeding.

#### Shipping Method Table

A field **Integrated Carrier** tracks the actual carrier when shipments are processed through an aggregator.

| Shipping Method ID | Carrier       | Shipping Method | Integrated Carrier | Displayed As (UI)            |
|--------------------|---------------|-----------------|--------------------|-----------------------------|
| 101                | FedEx         | Ground          | *(empty)*          | FedEx Ground                 |
| 102                | Eliteworks    | Ground          | FedEx              | Eliteworks (FedEx) Ground    |
| 103                | EasyPost      | Ground          | FedEx              | EasyPost (FedEx) Ground      |
| 105                | Eliteworks    | 2-Day           | UPS                | Eliteworks (UPS) 2-Day       |
| 106                | FedEx         | Express Saver   | *(empty)*          | FedEx Express Saver          |

**Key Fields:**
- **Carrier:** The aggregator (if used) or the direct carrier
- **Integrated Carrier:** The actual fulfillment carrier when using an aggregator (blank for direct shipments)
- **Shipping Method:** The service level (Ground, 2-Day, Express, etc.)

---

### Markup Configuration

**Display Logic:**
- If **Integrated Carrier** is present: Show as `"Aggregator (Carrier)"`
  - Example: `"Eliteworks (FedEx)"`
- If **Integrated Carrier** is blank: Show carrier name only
  - Example: `"FedEx"`

| Carrier                  | Shipping Method | Markup % |
|--------------------------|-----------------|----------|
| FedEx                    | Ground          | 15%      |
| Eliteworks (FedEx)       | Ground          | 18%      |
| EasyPost (FedEx)         | Ground          | 17%      |
| Eliteworks (UPS)         | 2-Day           | 22%      |

---

### Invoice Display Logic

Customer-facing invoices must **NOT** display the aggregator name — only the actual fulfillment carrier.

- If **Integrated Carrier** is populated: Show the Integrated Carrier
- If **Integrated Carrier** is blank: Show the Carrier

---

### Data Flow

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         3PL Admin Interface                             │
├─────────────────────────────────────────────────────────────────────────┤
│  Carrier Selection: [Eliteworks (FedEx) ▼]                            │
│  Shipping Method:   [Ground ▼]                                         │
│  Markup:            [18%]                                               │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    │ System Stores:
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                     Shipping Method Configuration                       │
├─────────────────────────────────────────────────────────────────────────┤
│  Carrier:               Eliteworks                                      │
│  Shipping Method:       Ground                                          │
│  Integrated Carrier:    FedEx                                           │
│  Markup:                18%                                             │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    │ Customer Invoice Displays:
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                        Customer Invoice                                 │
├─────────────────────────────────────────────────────────────────────────┤
│  Carrier:         FedEx  ← (Shows Integrated Carrier, not Aggregator)  │
│  Method:          Ground                                                │
│  Amount:          $12.50 (includes 18% Eliteworks markup)              │
└─────────────────────────────────────────────────────────────────────────┘
```

---

### Implementation Phases

#### Phase 1: Schema Update
- Add `integrated_carrier_id` column to `dbo.shipping_method`
- Add `is_aggregator` flag to `dbo.carrier` (optional, for filtering)
- Create foreign key constraints
- Backfill existing data (set `integrated_carrier_id = NULL` for direct carrier shipments)

#### Phase 2: Data Migration
- Identify existing aggregator records (Eliteworks, EasyPost, FlavorCloud)
- Split aggregator shipping methods into proper hierarchy

#### Phase 3: UI Updates
- Update markup configuration UI to display concatenated carrier names
- Update shipping method selection dropdowns
- Add filtering options for "Aggregator Shipments" vs "Direct Carrier Shipments"

#### Phase 4: Invoice Generation
- Update invoice generation logic to use `COALESCE(integrated_carrier_id, carrier_id)`
- Verify customer-facing invoices hide aggregator names

#### Phase 5: Testing & Validation
- Test markup calculations for aggregator vs direct carrier
- Validate invoice display logic
- Test edge cases (aggregator shipping via another aggregator)

---

### Edge Cases

1. **Nested Aggregators:** Only track one level deep (`integrated_carrier_id` always points to the final carrier).
2. **Aggregator-Direct Hybrid:** Fully supported — separate `shipping_method` records for direct vs aggregator-routed.
3. **Reporting:** Filter by Carrier field where Integrated Carrier is populated for aggregator reports; group by Integrated Carrier for actual carrier reports.

---

### Benefits Summary

| Stakeholder | Benefit |
|-------------|---------|
| **3PL Admins** | Full visibility into Aggregator + Carrier + Method combinations |
| **Finance Team** | Different markup rates per aggregator |
| **End Customers** | Clean invoices showing only the actual carrier |
| **System Scalability** | Unlimited aggregator integrations without schema changes |
| **Reporting & Analytics** | Accurate cost allocation and aggregator comparison |

---

---

## EasyPost (USPS)

### Overview
USPS EasyPost provides domestic shipping through the EasyPost platform. Data is exported as a 33-column CSV with one row per shipment.

### Invoice Information
- **Invoice Number**: Generated as `{carrier_account_id}-{yyyy-MM-dd}` (deterministic, computed in SQL)
- **Invoice Date**: Derived from `created_at` column
- **Account Number**: `carrier_account_id` column (column 33)

### Charge Structure
**Format:** Narrow (5 distinct charge types, static — seeded once during setup)

| Charge Name | Description | Freight Flag |
|-------------|-------------|--------------|
| **Base Rate** | Primary shipping charge | freight=1 |
| **Label Fee** | Label generation fee | freight=0 |
| **Unknown Charges** | Calculated as `postage_fee - rate` | freight=0 |
| **Carbon Offset Fee** | Optional environmental fee | freight=0 |
| **Insurance Fee** | Optional insurance coverage | freight=0 |

**Unpivoting:** CROSS APPLY in Insert_Unified_tables.sql  
**Category:** All charges → `'Other'` (charge_category_id = 11)

### Unit Conversions
- **Weight:** Already in OZ (no conversion needed)
- **Dimensions:** Already in IN (no conversion needed)

### Schema
- **Delta table:** `billing.delta_easypost_bill` (33 columns, all VARCHAR)
- **Normalized table:** `billing.easypost_bill` (18 columns, typed)

### Key Differences from Direct Carriers

| Aspect | Direct Carriers (FedEx) | EasyPost |
|--------|------------------------|----------|
| Format | Wide (50+ charge columns) | Narrow (5 charge columns) |
| Unpivoting | View (vw_FedExCharges) | CROSS APPLY in script |
| Weight Unit | LB → OZ conversion | Already OZ |
| Invoice Number | From CSV | Computed from carrier_account_id + date |
| Charge Types | 50+ dynamic charges | 5 fixed charges |

---

## Eliteworks

### Overview
Eliteworks provides shipment tracking and billing data through their platform. Data is exported as a CSV with one row per shipment, containing costs, dimensions, and tracking information.

### Invoice Information
- **Invoice Number**: Generated as `Eliteworks_YYYY-MM-DD` based on the latest shipment timestamp
- **Invoice Date**: `CAST(MAX(time_utc) AS DATE)`
- **Account Number**: Taken from the `USER` column (e.g., "Falcon IT")
- **Invoice Grouping**: All shipments in a file grouped under a single invoice

### Charge Structure
**Single charge per shipment:**

| Charge Name | Description |
|-------------|-------------|
| **Platform Charged (With Corrections)** | Authoritative billed amount (Base Rate + Store Markup with corrections) |

Supporting fields (`Charged`, `Store Markup`) are preserved in `eliteworks_bill` for audit only — NOT stored in `shipment_charges` to avoid double-counting.

### Unit Conversions
- **Weight:** Already in OZ (no conversion needed)
- **Dimensions:** Already in IN (no conversion needed)

### CSV Column Mapping

| CSV Column Name | Delta Table Column | Notes |
|----------------|-------------------|-------|
| Time (UTC) | time_utc | Timestamp of shipment creation |
| ID | shipment_id | Unique shipment identifier |
| USER | user_account | Account/user name |
| Tracking | tracking_number | Carrier tracking number |
| Status | status | Shipment status |
| Carrier | carrier | Carrier name (typically USPS) |
| Service | service | Service method |
| Reference | reference | Reference number |
| Shipment Weight (Oz) | shipment_weight_oz | Weight in ounces |
| Package Length (In) | package_length_in | Length in inches |
| Package Width (In) | package_width_in | Width in inches |
| Package Height (In) | package_height_in | Height in inches |
| Zone | zone | Shipping zone |
| Charged | charged | Base carrier charge (audit) |
| Store Markup | store_markup | Platform markup (audit) |
| Platform Charged (With Corrections) | platform_charged_with_corrections | Final billed amount |

*(Address fields and additional columns omitted for brevity — see full mapping in eliteworks_example_bill.csv)*

### Key Business Rules
1. All shipments in a file grouped under one invoice based on latest shipment date
2. Only Platform Charged (with corrections) stored as the authoritative charge
3. Base Rate and Store Markup are audit fields only
4. New shipping methods auto-discovered from data

---

## FlavorCloud

### Overview
FlavorCloud provides international shipping and logistics services with detailed billing including duties, taxes, landed costs, and carrier charges. Data is a CSV with one row per shipment.

### Invoice Information
- **Invoice Number**: Unique identifier (e.g., "FLCL-1jfpthha9r78")
- **Date**: "Mon dd, yyyy" format (e.g., "Jan 25, 2026") — parsed with SQL CONVERT style 107
- **Account**: Origin Location field (e.g., "Falcon Fulfillment UT")
- **Shipment Date**: "mm-dd-yyyy" format — parsed with SQL CONVERT style 110

### Special CSV Features
- **Total Row**: CSV contains a "Total" row at the end (filtered out during processing)
- **Summary Rows**: May contain summary distribution rows without shipment numbers (filtered out)

### Charge Structure (4 Charge Types)

| Charge Name | Description | Freight Flag |
|-------------|-------------|--------------|
| **Shipping Charges (USD)** | Carrier transportation cost | freight=1 |
| **Commissions (USD)** | FlavorCloud commission | freight=0 |
| **LandedCost (Duty + Taxes + Fees) (USD)** | Combined import duties, taxes, and fees | freight=0 |
| **Insurance (USD)** | Shipment insurance | freight=0 |

**Category:** All charges → `'Other'` (charge_category_id = 11)

**Validation:**
```
SUM(Shipping Charges + Commissions + LandedCost + Insurance) = Shipment Total Charges
```

### Unit Conversions
- **Weight:** LB → OZ (LB × 16)
- **Dimensions:** Typically already in IN (no conversion needed)
- **Fallback:** KG × 35.274 for weight; CM ÷ 2.54, MM ÷ 25.4 for dimensions

### International Shipping Context
- **Terms of Trade:** Most shipments use DDP (Delivered Duty Paid)
- **Landed Cost Components:** Duties + Taxes (VAT/GST) + Fees (customs/brokerage)
- **Common Destinations:** EU (IT, DE, FR), Switzerland, Norway, Australia
- **Multi-Carrier:** FlavorCloud routes through UPS, APC LAX, and others

### Key Business Rules
1. International shipments with landed cost calculations
2. DDP standard — seller pays all duties, taxes, and fees
3. Zero-amount charges excluded from shipment_charges
4. LandedCost stored as a single charge (not split into Duties/Taxes/Fees)
5. New service levels auto-discovered from data

---

## Bukuship

### Overview
Bukuship is an aggregator that routes shipments through two integrated carriers: **DHL eCommerce** and **Landmark Global**. Data is exported as a CSV with one row per charge (narrow format — no unpivoting needed).

### Invoice Information
- **Invoice Number**: `AccountNumber` column (e.g., `5125786`, `L2289A`)
- **Invoice Date**: `InvoiceDate` column (`yyyy-MM-dd`)
- **Invoice Grouping**: One `carrier_bill` row per `(AccountNumber, InvoiceDate)` — a single file may contain multiple accounts

### Integrated Carriers & Tracking Number Logic

| Integrated Carrier | Identified By              | tracking_number Formula                       |
|--------------------|----------------------------|-----------------------------------------------|
| DHL eCommerce      | `CarrierName LIKE '%dhl%'` | `'420' + ReceiverZipCode + WaybillNumber`     |
| Landmark Global    | All other rows             | `TrackingNumber` column as-is                 |

DHL rows missing `WaybillNumber` or `ReceiverZipCode` are excluded from `bukuship_bill`.

### Charge Structure
**Format:** Narrow (one row per charge; new charge names auto-discovered per file)

| Charge Name    | Freight Flag |
|----------------|-------------|
| Freight Charge | freight=1   |
| Broker Fee     | freight=0   |
| Disbursement   | freight=0   |
| Fuel           | freight=0   |
| Fuel Surcharge | freight=0   |
| GST Tax        | freight=0   |
| HST Tax        | freight=0   |
| Minimum Pickup | freight=0   |

**Category:** All charges → `'Other'` (charge_category_id = 11)

### Unit Conversions
- **Weight:** OZ → OZ (DHL eCommerce), LB → OZ ×16 (Landmark Global), KG → OZ ×35.274 (fallback)
- **Dimensions:** Already in IN (`DimDivisor = 139` confirms inches); stored as NULL when 0

### Schema
- **Delta table:** `billing.delta_bukuship_bill` (all columns VARCHAR)
- **Normalized table:** `billing.bukuship_bill` (typed, one row per charge)

### Key Business Rules
1. A single file may span multiple accounts — each `(AccountNumber, InvoiceDate)` becomes its own `carrier_bill` row
2. DHL tracking key requires both `WaybillNumber` and `ReceiverZipCode` — rows missing either are excluded
3. Canonical row for `shipment_attributes` is the `Freight Charge` row; accessorial-only tracking numbers fall back to any row
4. Zero-amount charges excluded from `shipment_charges`
5. Integrated carriers, shipping methods, and charge types are auto-discovered per file via `Sync_Reference_Data.sql`

---

## Shippo

### Overview
Shippo is a multi-carrier shipping aggregator. Billing data is exported from the Shippo dashboard as a label/transaction CSV with one row per label purchased. Each file covers a date range and contains both `SUCCESS` (label issued) and `ERROR` (failed label attempt) rows — only SUCCESS rows are processed.

### Invoice Information
- **Invoice Number**: Generated as `Shippo_yyyy-MM-dd` (from MAX object_created date — no invoice number in file)
- **Invoice Date**: `MAX(object_created AS DATE)` — latest label date in the file
- **Account Number**: `rate_carrier_account` column (UUID-style Shippo carrier account, column 18 → `Prop_17` in ADF)
- **Invoice Grouping**: All SUCCESS rows in a file group into one `carrier_bill` record

### Charge Structure
**Single charge per label:**

| Charge Name | Description | Freight Flag | Category |
|-------------|-------------|--------------|----------|
| **Base Rate** | Label rate charged by Shippo | freight=1 | Transportation (15) |

**Seeded once in Sync_Reference_Data.sql Block 2. Static — no dynamic charge discovery.**

### Integrated Carrier
- **Source column**: `rate_provider` (e.g. `USPS`, `FedEx`)
- Auto-discovered into `dbo.carrier` via Block 0 in Sync_Reference_Data.sql
- Stored as `integrated_carrier_id` in `dbo.shipping_method` and `billing.shipment_attributes`

### Shipping Method
- **Source column**: `rate_servicelevel_name` (e.g. `Ground Advantage`, `First Class Package International Service`)
- Auto-discovered per file via Block 1 in Sync_Reference_Data.sql
- Stored with `integrated_carrier_id` FK from `rate_provider` lookup

### Unit Conversions
- **Weight**: `parcel_weight` + `parcel_mass_unit` — dynamic CASE (LB×16, KG×35.274, else as-is)
- **Dimensions**: `parcel_length/width/height` + `parcel_distance_unit` — dynamic CASE (CM÷2.54, MM÷25.4, else as-is)
- **Current export**: both unit columns are empty → weight/dims stored as NULL in unified layer

### Schema
- **Delta table**: `billing.delta_shippo_bill` (40 columns, all VARCHAR, 1:1 with CSV)
- **Normalized table**: `billing.shippo_bill` (18 typed columns — no address fields, no label URLs)

### Key Business Rules
1. Only `status = 'SUCCESS'` rows processed — ERROR rows excluded (no tracking number)
2. One invoice per file (synthetic bill_number, no invoice column in CSV)
3. `rate_carrier_account` used as account number for ValidateCarrierInfo validation
4. Single charge per shipment (`rate_amount` → Base Rate)
5. Integrated carrier auto-discovered per file (no manual seeding needed)

---

## Vesyl

### Overview
Vesyl is a multi-carrier shipping aggregator. Billing data is exported as a CSV with one row per shipment (53 columns). Each file is treated as a single invoice. Underlying fulfillment carriers include OSMWorldwide (~91% of the Oct-26 sample), USPS, ParcelSelect, UPS, and others — all auto-discovered into `dbo.carrier`.

### Invoice Information
- **Invoice Number**: Generated as `Vesyl_yyyy-MM-dd` from `MAX(created_at)` (no invoice number in file)
- **Invoice Date**: `CAST(MAX(created_at) AS DATE)`
- **Account Number**: `NULL` (Vesyl export has no account identifier column)
- **Invoice Grouping**: All rows in a file group into one `carrier_bill` record (aggregator synthetic pattern)
- **Total Amount**: `SUM(CAST(rate AS DECIMAL(18,2)))` — see "Stakeholder-pending items" below

### Charge Structure
**Format:** Narrow — 3 fixed charge types seeded once in `Sync_Reference_Data.sql` Block 2, unpivoted via CROSS APPLY in `Insert_Unified_tables.sql`.

| Charge Name     | Source column   | Freight Flag | Category    |
|-----------------|-----------------|--------------|-------------|
| **Base Rate**   | `rate`          | freight=1    | Other (11)  |
| **Label Fee**   | `label_fee`     | freight=0    | Other (11)  |
| **Insurance Fee** | `insurance_fee` | freight=0  | Other (11)  |

Zero-value charges filtered (`amount <> 0`). No "Unknown Charges" (`postage_fee − rate`) is emitted — the discrepancy is escalated to stakeholders instead (see pending items below). `refund_status` is kept in the delta table for audit but does NOT produce negative charges.

### Integrated Carrier
- **Source column**: `carrier` (e.g. `OSMWorldwide`, `USPS`, `ParcelSelect`)
- Auto-discovered into `dbo.carrier` via Block 0 in `Sync_Reference_Data.sql` (`is_aggregator = 0`, case-insensitive dedup)
- Stored as `integrated_carrier_id` on `dbo.shipping_method` and `billing.shipment_attributes`

### Shipping Method
- **Source column**: `service` (e.g. `GroundAdvantage`, `First`)
- Auto-discovered per file via Block 1 in `Sync_Reference_Data.sql`
- Stored with `integrated_carrier_id` FK resolved from the `carrier` column

### Unit Conversions
Vesyl's CSV has **no UOM columns**. Units are hardcoded:
- **Weight:** OZ (direct, no conversion)
- **Dimensions:** IN (direct, no conversion)

The OSMWorldwide `billing_weight` string column (e.g. `"2 LB"`) is currently ignored; `weight` is used as `billed_weight_oz`. See pending items.

### CSV Dollar-Formatted Fees
Three columns arrive as currency strings (leading `$`, trailing whitespace):

| Column          | Example      | Handling                             |
|-----------------|--------------|--------------------------------------|
| `label_fee`     | `"$0.00 "`   | `REPLACE('$','')` + `TRIM` before CAST |
| `postage_fee`   | `"$6.87 "`   | `REPLACE('$','')` + `TRIM` before CAST |
| `insurance_fee` | `""` or `"$X.YY "` | `REPLACE('$','')` + `TRIM` before CAST |
| `rate`          | `"6.87"`     | Plain decimal — direct CAST          |

### Schema
- **Delta table:** `billing.delta_vesyl_bill` (53 columns, all VARCHAR, 1:1 with CSV for traceability)
- **Normalized table:** `billing.vesyl_bill` (strict column subset of `billing.easypost_bill`; omits `carbon_offset_fee` and `carrier_account_id`)

### Key Business Rules
1. One synthetic invoice per file (`Vesyl_yyyy-MM-dd`); `account_number = NULL`.
2. Null-tracking rows are filtered out in `Insert_ELT_&_CB.sql` — Vesyl never produces account-level service charges, so NO `'Service_charges'` sentinel join in `Insert_Unified_tables.sql`.
3. `SUM(rate)` is the authoritative bill total (not `postage_fee` — see pending item 1).
4. Fail-fast CAST throughout; malformed `$`-fees or non-decimal `rate` values will throw.
5. Integrated carriers, shipping methods auto-discovered per file.

### Stakeholder-Pending Items
Documented in `vesyl_transform/additional_reference.md`:
1. **`rate` vs `postage_fee` discrepancy** — 91% of Oct-26 rows (OSMWorldwide) have `rate > 0` but `postage_fee = $0.00`. Need confirmation that `rate` is the invoiced field.
2. **OSMWorldwide dim-weight (`billing_weight`)** — currently ignored in favor of actual `weight`; may need to prefer the dim-charged value when present.

---

## eHub

### Overview
eHub is a US shipment-aggregator source that routes parcels through downstream last-mile carriers. In the Oct-26 sample (DIME account, 11,491 rows) the sole downstream carrier is **UniUni**, but the export schema supports other integrated carriers as additional data lands. eHub is a direct shipping source — invoices are per-shipment only, with no account-level charges.

### Invoice Information
- **Invoice Number**: Synthesized as `eHub_YYYY-MM-DD` from `MAX([Ship date])` (no invoice column in the file)
- **Invoice Date**: `CAST(MAX([Ship date]) AS DATE)`
- **Account Number**: `MAX([Account Reference])` column (e.g. `"DIME"`)
- **Invoice Grouping**: All valid rows in a file collapse into a single `carrier_bill` record

### Charge Structure
**Single charge per shipment** — the simplest possible case:

| Charge Name   | Source Column    | Freight Flag | Category               |
|---------------|------------------|--------------|------------------------|
| **Base Rate** | `Shipping Cost`  | freight=1    | Other (category_id=11) |

Seeded once by `Sync_Reference_Data.sql` Block 2. No dynamic charge discovery — the eHub export schema exposes only one charge column.

**Dropped**: `Meter Cost` (column 33) is NOT ingested into the unified layer. It's retained in `billing.delta_ehub_bill` for audit only. In the Oct-26 sample, Meter Cost == Shipping Cost in 100% of 11,491 rows — it's a duplicate column from the eHub export schema. See `ehub_transform/additional_reference.md` section 2.

### Integrated Carrier Handling
- **Source column**: `Carrier` (e.g. `"UniUni"`)
- Auto-discovered into `dbo.carrier` with `is_aggregator = 0` via `Sync_Reference_Data.sql` Block 0
- Stored as `integrated_carrier_id` on `dbo.shipping_method` and `billing.shipment_attributes`
- Same hierarchy as Eliteworks — customer-facing invoices display the integrated carrier (UniUni), not eHub

### Shipping Method
- **Source column**: `Service` (e.g. `"UniUni Standard"`)
- Scoped to `(eHub carrier_id, method_name, integrated_carrier_id)` so the same service string under different downstream carriers stays distinct
- Auto-discovered per file via Block 1

### Unit Conversions
The eHub CSV has **no UOM columns**. Transforms hardcode the following assumptions, validated by distribution of Oct-26 sample values:

- **Weight**: `Parcel Weight` assumed **LBS** → `* 16` → OZ for `billed_weight_oz`
- **Dimensions**: `Parcel Length/Width/Height` assumed **inches** → pass-through

If a future tenant exports kg/cm data, the transform will silently mis-scale. See `ehub_transform/additional_reference.md` section 1.

### Zone
- `Price Group` column → `destination_zone` (values 1–8 in the Oct-26 sample)

### Reconciliation Gap (Documented Limitation)
Because eHub emits a single lump-sum charge per shipment (no fuel / DAS / surcharges breakdown), `shipment_charges` cannot be reconciled line-by-line against the downstream UniUni invoice. The `shipment_charges` row stores the total amount per shipment only.

This source is intended for **operational visibility** — which shipments routed where, and what eHub charged the tenant — NOT for charge-level billing reconciliation. The downstream carrier's direct invoice (e.g. UniUni's own invoice feed, once integrated) remains the reconciliation anchor.

### Schema
- **Delta table**: `billing.delta_ehub_bill` (37 columns, all VARCHAR, 1:1 with CSV)
- **Normalized table**: `billing.ehub_bill` (typed; mirrors Eliteworks' column set; `shipment_weight_lbs` stored raw with LBS→OZ conversion applied downstream)

### Key Business Rules
1. One synthetic invoice per file (`eHub_` + max ship-date)
2. Single charge per shipment (`Shipping Cost` → `Base Rate`, freight=1, Other)
3. Meter Cost dropped — duplicate of Shipping Cost in the Oct-26 sample
4. Null-tracking rows filtered out in Step 1 (aggregator pattern — no `Service_charges` sentinel)
5. Downstream carrier (`Carrier` column) auto-discovered into `dbo.carrier` with `is_aggregator = 0`
6. Weight and dimensions use hardcoded LBS/IN assumptions (CSV has no UOM columns)
7. Last Tracking Event Code stored on `ehub_bill` only; NOT propagated to `shipment_attributes`

---

## Notes for Business Users

- **Aggregators are not carriers**: They are middleware platforms that route shipments through actual carriers
- **Markup transparency**: Each aggregator can have different markup rates for the same carrier+method
- **Invoice privacy**: Customer invoices show only the actual carrier, never the aggregator name
- **Corrections**: Platform Charged and Shipment Total Charges already include corrections/adjustments
- **Unit consistency**: All weights standardized to OZ, all dimensions to IN across all aggregators
