/*
================================================================================
Insert Script: Unified Tables - Shipment Attributes & Charges  [Vesyl]
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - Vesyl carrier_id from parent pipeline
    - @File_id:    INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status: 'SUCCESS' or 'ERROR'
    - AttributesInserted: INT - Number of shipment_attributes records inserted
    - ChargesInserted:    INT - Number of shipment_charges records inserted
    - ErrorNumber: INT (if error)
    - ErrorMessage: NVARCHAR (if error)
    - ErrorLine: INT (if error)

Purpose: Two-part idempotent population script:
         PART 1: INSERT shipment_attributes (one row per tracking number)
         PART 2: INSERT shipment_charges (3 charges per tracking via CROSS APPLY)

         Cost Calculation: billed_shipping_cost is NOT stored here. It is
         calculated via vw_shipment_summary from shipment_charges (single
         source of truth).

Sources:  billing.vesyl_bill + carrier_bill JOIN (file_id filtered)
Targets:  billing.shipment_attributes (business key: carrier_id + tracking_number)
          billing.shipment_charges (with shipment_attribute_id FK)
Joins:    dbo.charge_types (charge_type_id lookup)
View:     billing.vw_shipment_summary (calculated billed_shipping_cost)

Aggregator Pattern:
  - NO join against the 'Service_charges' sentinel row. Vesyl never produces
    account-level charges (no payment fees, no adjustments without tracking).
    Rows without tracking_code were already filtered out in
    Insert_ELT_&_CB.sql's null-tracking WHERE, so every vesyl_bill row has
    a real tracking_code.

Unit Assumptions (hardcoded in Insert_ELT_&_CB.sql CAST; no conversion here):
  - weight stored in OZ (Vesyl source has no weight UOM column)
  - length / width / height stored in IN (Vesyl source has no dim UOM column)
  See additional_reference.md item 2 re: OSMWorldwide dim weight follow-up.

Charge Structure (simplified per approved plan - 3 types, no Unknown Charges):
  1. Base Rate     (per-sub-carrier: USPS -> postage_fee, else -> rate)  freight=1, Other/11
  2. Label Fee     (u.label_fee)                                         freight=0, Other/11
  3. Insurance Fee (u.insurance_fee)                                     freight=0, Other/11
  - DO NOT emit Unknown Charges (postage_fee - rate).
  - Filter amount <> 0 (zero-value charges excluded).
  - refund_status NOT carried in; no negative charges synthesized.
  - Base Rate source follows carrier split (verified on Oct-26 sample):
      OSMWorldwide (91% of rows): postage_fee = $0, rate > 0  -> use rate
      USPS         ( 9% of rows): postage_fee = rate 1:1       -> use postage_fee

Idempotency:
  - Part 1: NOT EXISTS on (carrier_id, tracking_number)
  - Part 2: NOT EXISTS on (carrier_bill_id, shipment_attribute_id, charge_type_id)

Execution Order: FOURTH in pipeline (after Sync_Reference_Data.sql)
No Transaction: Each INSERT is independently idempotent.
================================================================================
*/

SET NOCOUNT ON;

DECLARE @AttributesInserted INT, @ChargesInserted INT;

BEGIN TRY

    /*
    ============================================================================
    PART 1: INSERT Shipment Attributes
    ============================================================================
    One row per unique tracking_code from vesyl_bill.

    Units: weight = OZ, dimensions = IN (hardcoded upstream in Insert_ELT_&_CB.sql).
    No conversion here.

    billed_weight_oz uses u.weight directly (NOT parsed from `billing_weight`
    string). OSMWorldwide dim-weight question is a stakeholder follow-up (see
    additional_reference.md). Keep the pipeline simple for now.
    ============================================================================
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
        u.postage_label_created_at AS shipment_date,
        u.service AS shipping_method,
        CAST(u.usps_zone AS varchar(255)) AS destination_zone,
        u.tracking_code AS tracking_number,

        -- Unit assumption: weight in OZ (hardcoded upstream; Vesyl source has no UOM)
        u.weight AS billed_weight_oz,

        -- Unit assumption: dimensions in IN (hardcoded upstream; Vesyl source has no UOM)
        u.[length] AS billed_length_in,
        u.width    AS billed_width_in,
        u.height   AS billed_height_in,

        -- integrated_carrier_id comes via shipping_method (populated in Sync_Reference_Data.sql)
        sm.integrated_carrier_id
    FROM
        billing.vesyl_bill u
        JOIN billing.carrier_bill cb ON cb.carrier_bill_id = u.carrier_bill_id
        LEFT JOIN dbo.carrier c
            ON LOWER(c.carrier_name) = LOWER(u.integrated_carrier)
        LEFT JOIN dbo.shipping_method sm
            ON sm.carrier_id = @Carrier_id
            AND sm.method_name = u.service
            AND sm.integrated_carrier_id = c.carrier_id
    WHERE
        cb.file_id = @File_id
        AND u.tracking_code IS NOT NULL
        AND NULLIF(TRIM(u.tracking_code), '') IS NOT NULL
        AND NOT EXISTS (
            SELECT 1
            FROM billing.shipment_attributes sa
            WHERE sa.carrier_id = @Carrier_id
                AND sa.tracking_number = u.tracking_code
        );

    SET @AttributesInserted = @@ROWCOUNT;

    /*
    ============================================================================
    PART 2: INSERT Shipment Charges
    ============================================================================
    Unpivot 3 charge types via CROSS APPLY:
      1. Base Rate      (u.rate)          freight=1  category Other (11)
      2. Label Fee      (u.label_fee)     freight=0  category Other (11)
      3. Insurance Fee  (u.insurance_fee) freight=0  category Other (11)

    Aggregator join (NO 'Service_charges' sentinel):
      sa.tracking_number = u.tracking_code
    Every vesyl_bill row has a real tracking (filtered upstream in
    Insert_ELT_&_CB.sql).

    amount <> 0 filter: excludes zero-value fees (common in Vesyl - most
    rows carry rate + label_fee but no insurance).
    ============================================================================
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
        u.carrier_bill_id,
        u.tracking_code AS tracking_number,
        ct.charge_type_id,
        charges.amount,
        sa.id AS shipment_attribute_id
    FROM
        billing.vesyl_bill u
    CROSS APPLY (
        VALUES
            -- Base Rate: USPS -> postage_fee, everything else (OSMWorldwide, ParcelSelect, ...) -> rate
            ('Base Rate',     CASE WHEN UPPER(TRIM(u.integrated_carrier)) = 'USPS' THEN u.postage_fee ELSE u.rate END),
            ('Label Fee',     u.label_fee),
            ('Insurance Fee', u.insurance_fee)
    ) AS charges(charge_name, amount)
    INNER JOIN dbo.charge_types ct
        ON ct.charge_name = charges.charge_name
        AND ct.carrier_id = @Carrier_id
    INNER JOIN billing.shipment_attributes sa
        ON sa.tracking_number = u.tracking_code
        AND sa.carrier_id = @Carrier_id
    JOIN billing.carrier_bill cb
        ON cb.carrier_bill_id = u.carrier_bill_id
    WHERE
        cb.file_id = @File_id
        AND u.carrier_bill_id IS NOT NULL
        AND u.tracking_code IS NOT NULL
        AND NULLIF(TRIM(u.tracking_code), '') IS NOT NULL
        AND charges.amount <> 0
        AND NOT EXISTS (
            SELECT 1
            FROM billing.shipment_charges sc
            WHERE sc.carrier_bill_id = u.carrier_bill_id
                AND sc.shipment_attribute_id = sa.id
                AND sc.charge_type_id = ct.charge_type_id
        );

    SET @ChargesInserted = @@ROWCOUNT;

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
        '[Vesyl] Insert_Unified_tables.sql failed at line ' + CAST(@ErrorLine AS NVARCHAR(10)) +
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
#2  - No transaction (each INSERT independently idempotent)
#3  - Direct CAST upstream (fail fast)
#4  - Idempotency via NOT EXISTS with carrier_id
#5  - Business key (carrier_id, tracking_number) enforced by UNIQUE INDEX
#6  - Cost NOT stored in shipment_attributes (calculated via view)
#7  - Units assumed OZ/IN (no UOM column in source); documented in comments
#8  - Returns Status, AttributesInserted, ChargesInserted
#9  - 3-row CROSS APPLY unpivot (narrow format)
#11 - All charges category 'Other' (11); only Base Rate is freight=1

Notes (Vesyl-specific):
- Aggregator pattern: NO 'Service_charges' sentinel join; Vesyl never produces
  account-level charges.
- NO Unknown Charges row (dropped from EasyPost pattern per approved plan).
- NO refund-status-driven negative charges (refund_status kept in delta only).
- billed_weight_oz uses u.weight directly (not parsed from `billing_weight`
  string). OSMWorldwide dim-weight is a stakeholder follow-up.
================================================================================
*/
