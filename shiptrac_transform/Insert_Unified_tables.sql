/*
================================================================================
Insert Script: Unified Tables (Shipment Attributes & Charges) (Shiptrac)
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - Shiptrac carrier_id from parent pipeline
    - @File_id:    INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status:             'SUCCESS' or 'ERROR'
    - AttributesInserted: INT - Number of shipment_attributes records inserted
    - ChargesInserted:    INT - Number of shipment_charges records inserted
    - ErrorNumber:        INT (if error)
    - ErrorMessage:       NVARCHAR (if error)
    - ErrorLine:          INT (if error)

Purpose: Transform Shiptrac data into unified analytical schema:
         1. Insert physical shipment attributes with unit conversions:
            - Weight: billable_weight (LB/LBS * 16 -> OZ, KG * 35.274 -> OZ)
            - Dimensions: assumed inches (no unit column in CSV) - pass-through
         2. Unpivot the 4 named charge columns into shipment_charges, skipping
            NULL/zero amounts.

Source:   billing.shiptrac_bill + billing.carrier_bill JOIN (file_id filtered)
Targets:  billing.shipment_attributes
          billing.shipment_charges
Joins:    dbo.charge_types (charge_type_id lookup)

File-Based Filtering: Uses @File_id via carrier_bill JOIN (Design Constraint #12)

Transaction: NO TRANSACTION - each INSERT is independently idempotent.
Idempotency:
  - shipment_attributes: NOT EXISTS on (carrier_id, tracking_number)
  - shipment_charges:    NOT EXISTS on (shipment_attribute_id, carrier_bill_id,
                                        charge_type_id)
Business Key: (carrier_id, tracking_number) - enforced by UNIQUE INDEX.

Service Charges: No account-level/invoice-level charges observed in the sample
                 Shiptrac feed, so the Service_charges sentinel-join pattern
                 (used by UPS/DHL/FedEx/UniUni/Bukuship/Veho) is intentionally
                 NOT applied. All charges are per-shipment. If Shiptrac starts
                 emitting null-tracking rows later, add the ISNULL(..., 'Service_charges')
                 pattern to Part 2's shipment_attributes join and update
                 docs/carriers/aggregators.md accordingly.

Execution Order: FOURTH in pipeline (after Sync_Reference_Data.sql)
================================================================================
*/

SET NOCOUNT ON;

DECLARE @AttributesInserted INT, @ChargesInserted INT;

BEGIN TRY
    /*
    ================================================================================
    Part 1: Insert Shipment Attributes with Unit Conversions
    ================================================================================
    Weight conversion to OZ (per Design Constraint #7):
      - LB / LBS -> * 16
      - KG       -> * 35.274
      - OZ / OZS -> no conversion
      - unknown  -> NULL

    Dimensions: Shiptrac CSV has no unit column. All sample rows are small US
    parcel dimensions, so inches are assumed and length/width/height are passed
    through untouched. Revisit if a future feed emits CM/MM.

    integrated_carrier_id is left NULL - Shiptrac is modeled as a direct carrier.

    Multi-row handling: Shiptrac emits per-charge-component rows for adjustments
    (e.g. UPS Adjustment with one row for base_rate correction and another for
    fuel correction on the same tracking_number). Physical attributes repeat
    across these rows while charge columns are each populated in exactly one row.
    The CTE aggregates to one row per (carrier_bill_id, tracking_number):
      - physical attributes: MAX (identical across dupes anyway)
      - shipment_date:       MIN (earliest observed)
      - charge columns:      SUM (collapses per-component rows to a total)
    ================================================================================
    */

    ;WITH shiptrac_agg AS (
        SELECT
            sb.carrier_bill_id,
            sb.tracking_number,
            MIN(sb.date_label_created)               AS date_label_created,
            MAX(sb.shipping_service)                 AS shipping_service,
            MAX(sb.[zone])                           AS [zone],
            MAX(sb.weight_units)                     AS weight_units,
            MAX(sb.billable_weight)                  AS billable_weight,
            MAX(sb.length)                           AS length,
            MAX(sb.width)                            AS width,
            MAX(sb.height)                           AS height,
            SUM(ISNULL(sb.base_rate, 0))             AS base_rate,
            SUM(ISNULL(sb.das_amount, 0))            AS das_amount,
            SUM(ISNULL(sb.fuel_surcharge, 0))        AS fuel_surcharge,
            SUM(ISNULL(sb.additional_surcharges, 0)) AS additional_surcharges
        FROM billing.shiptrac_bill AS sb
        JOIN billing.carrier_bill  AS cb ON cb.carrier_bill_id = sb.carrier_bill_id
        WHERE cb.file_id = @File_id
        GROUP BY sb.carrier_bill_id, sb.tracking_number
    )
    INSERT INTO billing.shipment_attributes (
        carrier_id,
        tracking_number,
        shipment_date,
        shipping_method,
        destination_zone,
        billed_weight_oz,
        billed_length_in,
        billed_width_in,
        billed_height_in
    )
    SELECT
        @Carrier_id             AS carrier_id,
        sb.tracking_number,
        sb.date_label_created   AS shipment_date,
        sb.shipping_service     AS shipping_method,
        sb.[zone]               AS destination_zone,

        -- Weight conversion to OZ
        CASE
            WHEN UPPER(TRIM(sb.weight_units)) IN ('LB', 'LBS') THEN sb.billable_weight * 16.0
            WHEN UPPER(TRIM(sb.weight_units)) = 'KG'           THEN sb.billable_weight * 35.274
            WHEN UPPER(TRIM(sb.weight_units)) IN ('OZ', 'OZS') THEN sb.billable_weight
            WHEN sb.weight_units IS NULL                        THEN NULL
            ELSE NULL                                           -- unknown unit
        END AS billed_weight_oz,

        -- Dimensions: pass-through (assumed inches; no unit column in CSV)
        sb.length  AS billed_length_in,
        sb.width   AS billed_width_in,
        sb.height  AS billed_height_in

    FROM shiptrac_agg AS sb
    WHERE NOT EXISTS (
        SELECT 1
        FROM billing.shipment_attributes AS sa
        WHERE sa.carrier_id = @Carrier_id
            AND sa.tracking_number = sb.tracking_number
    );

    SET @AttributesInserted = @@ROWCOUNT;

    /*
    ================================================================================
    Part 2: Insert Shipment Charges (Unpivot Narrow Format)
    ================================================================================
    Unpivots the 4 named charge columns from shiptrac_bill into normalized
    shipment_charges using CROSS APPLY (VALUES ...). Skips NULL and zero amounts.
    charge_type_id is resolved via dbo.charge_types seeded by Sync_Reference_Data.sql.

    Join pattern is the aggregator-style per-shipment join (no ISNULL fallback to
    'Service_charges'), because no null-tracking rows appear in the Shiptrac feed.

    Uses the same aggregation CTE as Part 1 so per-component adjustment rows
    (e.g. UPS Adjustment emitting base_rate on one row and fuel_surcharge on
    another for the same tracking) collapse into one row with each charge
    column summed before the unpivot.
    ================================================================================
    */

    ;WITH shiptrac_agg AS (
        SELECT
            sb.carrier_bill_id,
            sb.tracking_number,
            SUM(ISNULL(sb.base_rate, 0))             AS base_rate,
            SUM(ISNULL(sb.das_amount, 0))            AS das_amount,
            SUM(ISNULL(sb.fuel_surcharge, 0))        AS fuel_surcharge,
            SUM(ISNULL(sb.additional_surcharges, 0)) AS additional_surcharges
        FROM billing.shiptrac_bill AS sb
        JOIN billing.carrier_bill  AS cb ON cb.carrier_bill_id = sb.carrier_bill_id
        WHERE cb.file_id = @File_id
        GROUP BY sb.carrier_bill_id, sb.tracking_number
    )
    INSERT INTO billing.shipment_charges (
        carrier_id,
        carrier_bill_id,
        tracking_number,
        charge_type_id,
        amount,
        shipment_attribute_id
    )
    SELECT
        @Carrier_id             AS carrier_id,
        sb.carrier_bill_id,
        sb.tracking_number,
        ct.charge_type_id,
        charges.amount,
        sa.id                   AS shipment_attribute_id
    FROM
        shiptrac_agg AS sb

        -- Unpivot the 4 charge columns (now summed per tracking)
        CROSS APPLY (
            VALUES
                ('Base Rate',               sb.base_rate),
                ('Delivery Area Surcharge', sb.das_amount),
                ('Fuel Surcharge',          sb.fuel_surcharge),
                ('Additional Surcharge',    sb.additional_surcharges)
        ) AS charges(charge_name, amount)

        -- Resolve charge_type_id (seeded by Sync_Reference_Data.sql)
        INNER JOIN dbo.charge_types AS ct
            ON ct.charge_name = charges.charge_name
            AND ct.carrier_id = @Carrier_id

        -- Resolve shipment_attribute_id
        INNER JOIN billing.shipment_attributes AS sa
            ON sa.carrier_id = @Carrier_id
            AND sa.tracking_number = sb.tracking_number
    WHERE
        charges.amount IS NOT NULL
        AND charges.amount <> 0                     -- Skip zero / unlisted charges
        AND NOT EXISTS (
            SELECT 1
            FROM billing.shipment_charges AS sc
            WHERE sc.shipment_attribute_id = sa.id
                AND sc.carrier_bill_id     = sb.carrier_bill_id
                AND sc.charge_type_id      = ct.charge_type_id
        );

    SET @ChargesInserted = @@ROWCOUNT;

    -- Return success metrics
    SELECT
        'SUCCESS'              AS Status,
        @AttributesInserted    AS AttributesInserted,
        @ChargesInserted       AS ChargesInserted;

END TRY
BEGIN CATCH
    -- Build descriptive error details (no rollback needed - no transaction)
    DECLARE @ErrorMessage NVARCHAR(4000) = ERROR_MESSAGE();
    DECLARE @ErrorLine    INT            = ERROR_LINE();
    DECLARE @ErrorNumber  INT            = ERROR_NUMBER();

    DECLARE @DetailedError NVARCHAR(4000) =
        'Shiptrac Insert_Unified_tables.sql failed at line ' + CAST(@ErrorLine AS NVARCHAR(10)) +
        ' (Error ' + CAST(@ErrorNumber AS NVARCHAR(10)) + '): ' + @ErrorMessage;

    SELECT
        'ERROR'         AS Status,
        @ErrorNumber    AS ErrorNumber,
        @DetailedError  AS ErrorMessage,
        @ErrorLine      AS ErrorLine;

    THROW 50000, @DetailedError, 1;
END CATCH;

/*
================================================================================
Validation Test Query (commented out - run manually post-ingestion)
================================================================================
Compares SUM(carrier_bill.total_amount) for the file vs SUM(shipment_charges.amount)
joined through carrier_bill for the same @File_id. Difference should be < 0.01.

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
================================================================================
*/
