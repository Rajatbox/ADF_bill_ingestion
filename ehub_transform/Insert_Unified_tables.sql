/*
================================================================================
Insert Script: Unified Tables - Shipment Attributes & Charges (eHub)
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - eHub (aggregator) carrier_id from parent pipeline
    - @File_id: INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status: 'SUCCESS' or 'ERROR'
    - AttributesInserted: INT - Number of shipment_attributes records inserted
    - ChargesInserted: INT - Number of shipment_charges records inserted
    - ErrorNumber: INT (if error)
    - ErrorMessage: NVARCHAR (if error)
    - ErrorLine: INT (if error)

Purpose: Two-part idempotent population script:
         PART 1: INSERT shipment_attributes (one row per tracking number)
         PART 2: INSERT shipment_charges (one row per tracking number - Base Rate)

         Cost Calculation: billed_shipping_cost is NOT stored in shipment_attributes.
         It's calculated on-the-fly via vw_shipment_summary from shipment_charges.

Sources:  billing.ehub_bill + carrier_bill JOIN (file_id filtered)
Targets:  billing.shipment_attributes (business key: carrier_id + tracking_number)
          billing.shipment_charges (with shipment_attribute_id FK)
Joins:    dbo.charge_types (charge_type_id lookup for 'Base Rate')
          dbo.carrier + dbo.shipping_method (integrated_carrier_id resolution)

Aggregator Pattern (eHub):
  - NO 'Service_charges' sentinel join (eHub never emits account-level charges;
    null-tracking rows were already filtered out in Insert_ELT_&_CB.sql).
  - Single charge row per shipment (Shipping Cost -> Base Rate).

Unit Conversions (HARDCODED - eHub CSV has NO UOM columns):
  - Weight: Parcel Weight is OZ -> pass-through (staging column is
    misnamed shipment_weight_lbs; raw value is ounces, verified against
    dime WMS actual_weight_oz on 26,166 rows).
  - Dimensions: Parcel Length/Width/Height assumed IN -> pass-through.
  See additional_reference.md for the full rationale.

Idempotency: Each INSERT uses NOT EXISTS + UNIQUE constraints.
No Transaction: Each INSERT is independently idempotent.

Execution Order: FOURTH in pipeline (after Sync_Reference_Data.sql completes).
                 Part 2 depends on Part 1 for shipment_attribute_id lookup.
================================================================================
*/

SET NOCOUNT ON;

DECLARE @AttributesInserted INT, @ChargesInserted INT;

BEGIN TRY

    /*
    ================================================================================
    PART 1: INSERT Shipment Attributes
    ================================================================================
    Inserts one row per unique tracking_number for this file.

    Unit Conversions (Design Constraint #7):
    - Weight: Parcel Weight is already OZ -> pass-through.
      Staging column billing.ehub_bill.shipment_weight_lbs is misnamed;
      the raw CSV value is ounces. Confirmed against dime WMS
      actual_weight_oz: 26,166/26,166 rows match exactly. The earlier
      "assumed LBS * 16" logic 16x-inflated every eHub weight.
    - Dimensions: Parcel Length/Width/Height already IN -> pass-through.

    integrated_carrier_id resolved by looking up the downstream carrier
    (e.g. "UniUni") in dbo.carrier, then matching the shipping_method row
    scoped to (eHub carrier_id, Service, integrated_carrier_id).
    ================================================================================
    */

    INSERT INTO billing.shipment_attributes (
        carrier_id,
        shipment_date,
        shipping_method,
        destination_zone,
        tracking_number,
        billed_weight_oz,
        billed_length_in,
        billed_width_in,
        billed_height_in,
        integrated_carrier_id
    )
    SELECT
        @Carrier_id AS carrier_id,
        e.shipment_date AS shipment_date,
        e.service_method AS shipping_method,
        e.[zone] AS destination_zone,
        e.tracking_number AS tracking_number,

        -- Weight: eHub Parcel Weight is already in ounces; staging column
        -- is misnamed shipment_weight_lbs. Pass-through, no conversion.
        -- See additional_reference.md section 1 for the dime-db validation
        -- (26,166/26,166 rows match WMS actual_weight_oz exactly).
        e.shipment_weight_lbs AS billed_weight_oz,

        -- Dimensions: already in inches (hardcoded assumption)
        e.package_length_in AS billed_length_in,
        e.package_width_in  AS billed_width_in,
        e.package_height_in AS billed_height_in,

        -- Resolve integrated_carrier_id via dbo.carrier + dbo.shipping_method
        sm.integrated_carrier_id
    FROM
        billing.ehub_bill e
        JOIN billing.carrier_bill cb ON cb.carrier_bill_id = e.carrier_bill_id
        LEFT JOIN dbo.carrier c
            ON LOWER(c.carrier_name) = LOWER(e.integrated_carrier)
        LEFT JOIN dbo.shipping_method sm
            ON sm.carrier_id = @Carrier_id
            AND sm.method_name = e.service_method
            AND ISNULL(sm.integrated_carrier_id, -1) = ISNULL(c.carrier_id, -1)
    WHERE
        cb.file_id = @File_id          -- FILE-BASED FILTERING
        AND e.tracking_number IS NOT NULL
        AND NULLIF(TRIM(e.tracking_number), '') IS NOT NULL
        -- Idempotency: business key (carrier_id, tracking_number)
        AND NOT EXISTS (
            SELECT 1
            FROM billing.shipment_attributes sa
            WHERE sa.carrier_id = @Carrier_id
                AND sa.tracking_number = e.tracking_number
        );

    SET @AttributesInserted = @@ROWCOUNT;

    /*
    ================================================================================
    PART 2: INSERT Shipment Charges (single Base Rate per shipment)
    ================================================================================
    eHub emits exactly ONE charge per shipment: Shipping Cost -> 'Base Rate'.
    No fuel, surcharges, duties - reconciliation against the downstream UniUni
    invoice at the line-item level is NOT supported. See aggregators.md.

    Aggregator pattern: NO 'Service_charges' sentinel join - null-tracking rows
    were filtered out in Insert_ELT_&_CB.sql.

    Filter: amount <> 0 (skip $0 shipments / refunds / voids).
    ================================================================================
    */

    INSERT INTO billing.shipment_charges (
        carrier_id,
        carrier_bill_id,
        tracking_number,
        charge_type_id,
        amount,
        shipment_attribute_id
    )
    SELECT
        @Carrier_id AS carrier_id,
        e.carrier_bill_id,
        e.tracking_number AS tracking_number,
        ct.charge_type_id,
        e.platform_charged AS amount,     -- = Shipping Cost (from ELT step 2)
        sa.id AS shipment_attribute_id
    FROM
        billing.ehub_bill e
    INNER JOIN dbo.charge_types ct
        ON ct.charge_name = 'Base Rate'
        AND ct.carrier_id = @Carrier_id
    INNER JOIN billing.shipment_attributes sa
        ON sa.tracking_number = e.tracking_number
        AND sa.carrier_id = @Carrier_id
    JOIN billing.carrier_bill cb ON cb.carrier_bill_id = e.carrier_bill_id
    WHERE
        cb.file_id = @File_id          -- FILE-BASED FILTERING
        AND e.carrier_bill_id IS NOT NULL
        AND e.platform_charged <> 0
        AND NOT EXISTS (
            SELECT 1
            FROM billing.shipment_charges sc
            WHERE sc.carrier_bill_id = e.carrier_bill_id
                AND sc.tracking_number = e.tracking_number
                AND sc.charge_type_id = ct.charge_type_id
        );

    SET @ChargesInserted = @@ROWCOUNT;

    /*
    ================================================================================
    Success: Return Results
    ================================================================================
    */
    SELECT
        'SUCCESS' AS Status,
        @AttributesInserted AS AttributesInserted,
        @ChargesInserted AS ChargesInserted;

END TRY
BEGIN CATCH
    DECLARE @ErrorMessage NVARCHAR(4000) = ERROR_MESSAGE();
    DECLARE @ErrorLine INT = ERROR_LINE();
    DECLARE @ErrorNumber INT = ERROR_NUMBER();

    DECLARE @DetailedError NVARCHAR(4000) =
        '[eHub] Insert_Unified_tables.sql failed at line ' + CAST(@ErrorLine AS NVARCHAR(10)) +
        ' (Error ' + CAST(@ErrorNumber AS NVARCHAR(10)) + '): ' + @ErrorMessage;

    SELECT
        'ERROR' AS Status,
        @ErrorNumber AS ErrorNumber,
        @DetailedError AS ErrorMessage,
        @ErrorLine AS ErrorLine;

    THROW 50000, @DetailedError, 1;
END CATCH;

/*
================================================================================
Design Constraints Applied
================================================================================
No transaction (each INSERT independently idempotent)       (#2)
Direct CAST / arithmetic (fail fast)                        (#3)
Idempotency via NOT EXISTS with carrier_id                  (#4)
Business key: (carrier_id, tracking_number)                 (#5)
Cost NOT stored in shipment_attributes                      (#6)
Weight pass-through (raw value is already OZ)               (#7)
Dimensions already in IN (hardcoded assumption)             (#7)
Charge category: Other (11) for Base Rate                   (#11)
Aggregator: no Service_charges sentinel join                (aggregator pattern)
File-based filtering via carrier_bill JOIN                  (#12)
================================================================================
Notes:
- eHub has NO UOM columns. OZ/IN are hardcoded assumptions documented in
  additional_reference.md. Validate against a new tenant before onboarding.
- Meter Cost is intentionally dropped from the unified layer (duplicate of
  Shipping Cost - verified 100% match across 11,491 rows in Oct-26 sample).
- Reconciliation gap: shipment_charges is a single lump-sum Base Rate per
  shipment. Line-item reconciliation against the downstream UniUni invoice
  is NOT supported. This source is for operational visibility, not
  charge-level billing reconciliation.
================================================================================
*/
