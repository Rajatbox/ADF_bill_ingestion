/*
================================================================================
Insert Script: Unified Tables (Shipment Attributes & Charges)
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - Carrier identifier from parent pipeline
    - @File_id:    INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status:              'SUCCESS' or 'ERROR'
    - AttributesInserted:  INT - Number of shipment_attributes records inserted
    - ChargesInserted:     INT - Number of shipment_charges records inserted
    - ErrorNumber:         INT (if error)
    - ErrorMessage:        NVARCHAR (if error)
    - ErrorLine:           INT (if error)

Purpose: Transform Ontrac bill data into unified analytical schema:
         Part 1 — Insert physical shipment attributes with unit conversions:
                  - Weight: billed_weight_lbs × 16 → OZ
                  - Dimensions: already IN, pass-through
         Part 2 — Unpivot 31 charge columns into shipment_charges.
                  NULL-tracking rows join to the 'Service_charges' sentinel row.

Source:   billing.ontrac_bill + carrier_bill JOIN (file_id filtered)
Targets:  billing.shipment_attributes (physical data - NO cost stored)
          billing.shipment_charges    (itemized charges)
Joins:    dbo.charge_types (charge_type_id lookup)

File-Based Filtering: cb.file_id = @File_id via carrier_bill JOIN
Idempotency: Part 1: NOT EXISTS on (carrier_id, tracking_number)
             Part 2: NOT EXISTS on (shipment_attribute_id, carrier_bill_id, charge_type_id)
Transaction: NONE (each insert is independently idempotent)
Business Key: (carrier_id, tracking_number) — enforced by UNIQUE INDEX

Execution Order: FOURTH in pipeline (after Sync_Reference_Data.sql)
================================================================================
*/

SET NOCOUNT ON;

DECLARE @AttributesInserted INT, @ChargesInserted INT;

BEGIN TRY
    /*
    ================================================================================
    Part 1: Insert Shipment Attributes (unit conversions)
    ================================================================================
    Weight: billed_weight_lbs × 16 → OZ (Ontrac CSV is always lbs).
    Dimensions: pass-through (already IN per column headers).
    NULL-tracking rows are skipped here — they'll land on the shared sentinel
    row in Part 2.
    ================================================================================
    */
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
        @Carrier_id AS carrier_id,
        ob.tracking_number,
        ob.billing_date AS shipment_date,
        ob.service_code AS shipping_method,
        CAST(ob.[zone] AS VARCHAR(255)) AS destination_zone,
        ob.billed_weight_lbs * 16.0 AS billed_weight_oz,
        ob.billed_length_in,
        ob.billed_width_in,
        ob.billed_height_in
    FROM billing.ontrac_bill AS ob
    JOIN billing.carrier_bill cb ON cb.carrier_bill_id = ob.carrier_bill_id
    WHERE cb.file_id = @File_id
      AND ob.tracking_number IS NOT NULL
      AND NOT EXISTS (
          SELECT 1
          FROM billing.shipment_attributes AS sa
          WHERE sa.carrier_id = @Carrier_id
            AND sa.tracking_number = ob.tracking_number
      );

    SET @AttributesInserted = @@ROWCOUNT;

    /*
    ================================================================================
    Part 2: Insert Shipment Charges (unpivot 31 columns via CROSS APPLY)
    ================================================================================
    Charge names here MUST match those seeded in Sync_Reference_Data.sql.
    Zero-amount rows filtered out. Service-charges sentinel join handles
    NULL-tracking rows: sa.tracking_number = ISNULL(ob.tracking_number, 'Service_charges').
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
        cb.carrier_bill_id,
        ob.tracking_number,
        ct.charge_type_id,
        charges.amount,
        sa.id AS shipment_attribute_id
    FROM billing.ontrac_bill AS ob
    INNER JOIN billing.carrier_bill AS cb
        ON cb.carrier_bill_id = ob.carrier_bill_id
    CROSS APPLY (
        VALUES
            ('Service Charge',                        ob.service_charge),
            ('Fuel Surcharge',                        ob.fuel_surcharge),
            ('Address Correction Surcharge',          ob.address_correction_surcharge),
            ('Shipping Charge Correction Audit Fee',  ob.shipping_charge_correction_audit_fee),
            ('Relabel Surcharge',                     ob.relabel_surcharge),
            ('Delivery Area Surcharge',               ob.delivery_area_surcharge),
            ('Extended Area Surcharge',               ob.extended_area_surcharge),
            ('Residential Surcharge',                 ob.residential_surcharge),
            ('Extra Piece Surcharge',                 ob.extra_piece_surcharge),
            ('Additional Handling Surcharge',         ob.additional_handling_surcharge),
            ('Large Package Surcharge',               ob.large_package_surcharge),
            ('Over Maximum Limits Surcharge',         ob.over_maximum_limits_surcharge),
            ('Delivery Intervention Required',        ob.delivery_intervention_required),
            ('Partner Delivery Surcharge',            ob.partner_delivery_surcharge),
            ('Signature Required',                    ob.signature_required),
            ('Adult Signature Required',              ob.adult_signature_required),
            ('Weekend Surcharge',                     ob.weekend_surcharge),
            ('Demand Surcharge',                      ob.demand_surcharge),
            ('Demand Additional Handling Surcharge',  ob.demand_additional_handling_surcharge),
            ('Demand Large Package Surcharge',        ob.demand_large_package_surcharge),
            ('Demand Over Maximum Limits Surcharge',  ob.demand_over_maximum_limits_surcharge),
            ('On Call Pickup',                        ob.on_call_pickup),
            ('Scheduled Pickup',                      ob.scheduled_pickup),
            ('Declared Value',                        ob.declared_value),
            ('Volume Rebate',                         ob.volume_rebate),
            ('Volume Rebate 2',                       ob.volume_rebate_2),
            ('Volume Rebate 3',                       ob.volume_rebate_3),
            ('Late Fee',                              ob.late_fee),
            ('Missing PLD',                           ob.missing_pld),
            ('Other Adjustments',                     ob.other_adjustments),
            ('Miscellaneous Charges',                 ob.miscellaneous_charges)
    ) AS charges(charge_name, amount)
    INNER JOIN dbo.charge_types AS ct
        ON ct.charge_name = charges.charge_name
        AND ct.carrier_id = @Carrier_id
    INNER JOIN billing.shipment_attributes AS sa
        ON sa.tracking_number = ISNULL(ob.tracking_number, 'Service_charges')
        AND ISNULL(sa.carrier_id, @Carrier_id) = @Carrier_id
    WHERE cb.file_id = @File_id
      AND charges.amount <> 0
      AND NOT EXISTS (
          SELECT 1
          FROM billing.shipment_charges AS sc
          WHERE sc.shipment_attribute_id = sa.id
            AND sc.carrier_bill_id = cb.carrier_bill_id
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
        'Ontrac Insert_Unified_tables.sql failed at line ' + CAST(@ErrorLine AS NVARCHAR(10)) +
        ' (Error ' + CAST(@ErrorNumber AS NVARCHAR(10)) + '): ' + @ErrorMessage;

    SELECT
        'ERROR' AS Status,
        @ErrorNumber AS ErrorNumber,
        @DetailedError AS ErrorMessage,
        @ErrorLine AS ErrorLine;

    THROW 50000, @DetailedError, 1;
END CATCH;
