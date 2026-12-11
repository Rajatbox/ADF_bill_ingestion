/*
================================================================================
Insert Script: ELT & Carrier Bill (CB) - Transactional
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - Carrier identifier from parent pipeline
    - @File_id:    INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status:            'SUCCESS' or 'ERROR'
    - InvoicesInserted:  INT - Number of carrier_bill records inserted
    - LineItemsInserted: INT - Number of ontrac_bill line items inserted
    - ErrorNumber:       INT (if error)
    - ErrorMessage:      NVARCHAR (if error)

Purpose: Two-step transactional data insertion process with file tracking:
         1. Aggregate and insert invoice-level summary data from delta_ontrac_bill
            into carrier_bill with file_id - generates carrier_bill_id.
            Ontrac bills have no invoice-header row — total_amount is the sum of
            per-shipment Total Charges, num_shipments is the row count,
            bill_date is MAX(Billing Date), account_number is MAX(Customer Account).
         2. Insert line-level billing data from delta_ontrac_bill (ELT staging)
            into ontrac_bill (Carrier Bill line items) with carrier_bill_id FK.

Source:   billing.delta_ontrac_bill
Targets:  billing.carrier_bill   (invoice summaries with file_id)
          billing.ontrac_bill    (line items)

File Tracking: file_id stored in carrier_bill enables:
               - File-based idempotency (same file won't create duplicates)
               - Cross-carrier parallel processing
               - Selective file retry on failure

Service charges: Direct-carrier pattern — NULL tracking rows pass through
                 unfiltered and will be joined to the shared 'Service_charges'
                 sentinel row in Insert_Unified_tables.sql.

Match:     Step 1: file_id (INSERT WHERE NOT EXISTS on file_id)
           Step 2: carrier_bill_id (INSERT WHERE NOT EXISTS) per Design Constraint #9
Transaction: Both inserts wrapped in a single transaction for atomicity.

Execution Order: SECOND in pipeline (after ValidateCarrierInfo.sql)
================================================================================
*/

SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @InvoicesInserted INT, @LineItemsInserted INT;

BEGIN TRANSACTION;

BEGIN TRY
    /*
    ================================================================================
    Step 1: Insert Invoice-Level Summary Data
    ================================================================================
    One row per invoice_number. bill_date is the latest Billing Date observed
    on that invoice; account_number is picked via MAX(Customer Account).
    ================================================================================
    */
    INSERT INTO billing.carrier_bill (
        carrier_id,
        bill_number,
        bill_date,
        total_amount,
        num_shipments,
        account_number,
        file_id
    )
    SELECT
        @Carrier_id AS carrier_id,
        CAST(TRIM(d.[Invoice Number]) AS VARCHAR(100)) AS bill_number,
        MAX(CAST(TRIM(d.[Billing Date]) AS DATE)) AS bill_date,
        SUM(CAST(ISNULL(NULLIF(TRIM(d.[Total Charges]), ''), '0') AS DECIMAL(18,4))) AS total_amount,
        COUNT(*) AS num_shipments,
        MAX(CAST(TRIM(d.[Customer Account]) AS VARCHAR(100))) AS account_number,
        @File_id AS file_id
    FROM billing.delta_ontrac_bill AS d
    GROUP BY
        CAST(TRIM(d.[Invoice Number]) AS VARCHAR(100))
    HAVING NOT EXISTS (
        SELECT 1
        FROM billing.carrier_bill AS cb
        WHERE cb.file_id = @File_id  -- File-based idempotency
    );

    SET @InvoicesInserted = @@ROWCOUNT;

    /*
    ================================================================================
    Step 2: Insert Line-Level Billing Data
    ================================================================================
    Fail-fast CAST on all numeric/date columns. NULL/empty tracking numbers
    are permitted (service-charges pattern).
    ================================================================================
    */
    INSERT INTO billing.ontrac_bill (
        invoice_number,
        billing_date,
        destination_facility_code,
        reference1,
        reference2,
        customer_order_number,
        third_party_account_number,
        tracking_number,
        shipper_company_name,
        shipper_street,
        shipper_city,
        shipper_state,
        shipper_country,
        shipper_postalcode,
        destination_contact,
        destination_street,
        destination_city,
        destination_state,
        destination_country,
        destination_postalcode,
        service_code,
        [zone],
        return_to_sender,
        residential,
        irregular_category,
        proof_of_delivery_name,
        proof_of_delivery_datetime,
        first_scan_datetime,
        customer_account,
        injection_postalcode,
        weight_lbs,
        length_in,
        width_in,
        height_in,
        billed_weight_lbs,
        billed_length_in,
        billed_width_in,
        billed_height_in,
        dim_factor,
        weight_source,
        total_charges,
        service_charge,
        address_correction_surcharge,
        delivery_intervention_required,
        extra_piece_surcharge,
        residential_surcharge,
        delivery_area_surcharge,
        extended_area_surcharge,
        partner_delivery_surcharge,
        additional_handling_surcharge,
        large_package_surcharge,
        over_maximum_limits_surcharge,
        signature_required,
        adult_signature_required,
        relabel_surcharge,
        weekend_surcharge,
        demand_surcharge,
        demand_additional_handling_surcharge,
        demand_large_package_surcharge,
        demand_over_maximum_limits_surcharge,
        on_call_pickup,
        scheduled_pickup,
        declared_value,
        shipping_charge_correction_audit_fee,
        volume_rebate,
        volume_rebate_2,
        volume_rebate_3,
        late_fee,
        missing_pld,
        other_adjustments,
        miscellaneous_charges,
        fuel_surcharge,
        carrier_bill_id
    )
    SELECT
        CAST(TRIM(d.[Invoice Number]) AS VARCHAR(50)) AS invoice_number,
        CAST(NULLIF(TRIM(d.[Billing Date]), '') AS DATE) AS billing_date,
        NULLIF(TRIM(d.[Ontrac Destination Facility Code]), '') AS destination_facility_code,
        NULLIF(TRIM(d.[Reference1]), '') AS reference1,
        NULLIF(TRIM(d.[Reference2]), '') AS reference2,
        NULLIF(TRIM(d.[Customer Order Number]), '') AS customer_order_number,
        NULLIF(TRIM(d.[3RD Party Account Number]), '') AS third_party_account_number,
        NULLIF(TRIM(d.[Tracking Number]), '') AS tracking_number,
        NULLIF(TRIM(d.[Shipper Company Name]), '') AS shipper_company_name,
        NULLIF(TRIM(d.[Shipper Street]), '') AS shipper_street,
        NULLIF(TRIM(d.[Shipper City]), '') AS shipper_city,
        NULLIF(TRIM(d.[Shipper State]), '') AS shipper_state,
        NULLIF(TRIM(d.[Shipper Country]), '') AS shipper_country,
        NULLIF(TRIM(d.[Shipper Postalcode]), '') AS shipper_postalcode,
        NULLIF(TRIM(d.[Destination Contact]), '') AS destination_contact,
        NULLIF(TRIM(d.[Destination Street]), '') AS destination_street,
        NULLIF(TRIM(d.[Destination City]), '') AS destination_city,
        NULLIF(TRIM(d.[Destination State]), '') AS destination_state,
        NULLIF(TRIM(d.[Destination Country]), '') AS destination_country,
        NULLIF(TRIM(d.[Destination Postalcode]), '') AS destination_postalcode,
        NULLIF(TRIM(d.[Service Code]), '') AS service_code,
        CAST(NULLIF(TRIM(d.[Zone]), '') AS TINYINT) AS [zone],
        NULLIF(TRIM(d.[Return to Sender]), '') AS return_to_sender,
        NULLIF(TRIM(d.[Residential]), '') AS residential,
        NULLIF(TRIM(d.[Irregular Category]), '') AS irregular_category,
        NULLIF(TRIM(d.[Proof of Delivery Name]), '') AS proof_of_delivery_name,
        CAST(NULLIF(TRIM(d.[Proof of Delivery DateTime]), '') AS DATETIME2) AS proof_of_delivery_datetime,
        CAST(NULLIF(TRIM(d.[First Scan Date Time]), '') AS DATETIME2) AS first_scan_datetime,
        NULLIF(TRIM(d.[Customer Account]), '') AS customer_account,
        NULLIF(TRIM(d.[Injection Postalcode]), '') AS injection_postalcode,
        CAST(NULLIF(TRIM(d.[Weight(lbs)]), '') AS DECIMAL(10,2)) AS weight_lbs,
        CAST(NULLIF(TRIM(d.[Length(in)]), '') AS DECIMAL(10,2)) AS length_in,
        CAST(NULLIF(TRIM(d.[Width(in)]), '') AS DECIMAL(10,2)) AS width_in,
        CAST(NULLIF(TRIM(d.[Height(in)]), '') AS DECIMAL(10,2)) AS height_in,
        CAST(NULLIF(TRIM(d.[Billed Weight (lbs)]), '') AS DECIMAL(10,2)) AS billed_weight_lbs,
        CAST(NULLIF(TRIM(d.[Billed Length(in)]), '') AS DECIMAL(10,2)) AS billed_length_in,
        CAST(NULLIF(TRIM(d.[Billed Width(in)]), '') AS DECIMAL(10,2)) AS billed_width_in,
        CAST(NULLIF(TRIM(d.[Billed Height(in)]), '') AS DECIMAL(10,2)) AS billed_height_in,
        CAST(NULLIF(TRIM(d.[DIM Factor]), '') AS INT) AS dim_factor,
        NULLIF(TRIM(d.[Weight Source]), '') AS weight_source,
        CAST(ISNULL(NULLIF(TRIM(d.[Total Charges]), ''), '0') AS DECIMAL(10,4)) AS total_charges,
        CAST(ISNULL(NULLIF(TRIM(d.[Service Charge]), ''), '0') AS DECIMAL(10,4)) AS service_charge,
        CAST(ISNULL(NULLIF(TRIM(d.[Address Correction Surcharge]), ''), '0') AS DECIMAL(10,4)) AS address_correction_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Delivery Intervention Required]), ''), '0') AS DECIMAL(10,4)) AS delivery_intervention_required,
        CAST(ISNULL(NULLIF(TRIM(d.[Extra Piece Surcharge]), ''), '0') AS DECIMAL(10,4)) AS extra_piece_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Residential Surcharge]), ''), '0') AS DECIMAL(10,4)) AS residential_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Delivery Area Surcharge]), ''), '0') AS DECIMAL(10,4)) AS delivery_area_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Extended Area Surcharge]), ''), '0') AS DECIMAL(10,4)) AS extended_area_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Partner Delivery Surcharge]), ''), '0') AS DECIMAL(10,4)) AS partner_delivery_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Additional Handling Surcharge]), ''), '0') AS DECIMAL(10,4)) AS additional_handling_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Large Package Surcharge]), ''), '0') AS DECIMAL(10,4)) AS large_package_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Over Maximum Limits Surcharge]), ''), '0') AS DECIMAL(10,4)) AS over_maximum_limits_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Signature Required]), ''), '0') AS DECIMAL(10,4)) AS signature_required,
        CAST(ISNULL(NULLIF(TRIM(d.[Adult Signature Required]), ''), '0') AS DECIMAL(10,4)) AS adult_signature_required,
        CAST(ISNULL(NULLIF(TRIM(d.[Relabel Surcharge]), ''), '0') AS DECIMAL(10,4)) AS relabel_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Weekend Surcharge]), ''), '0') AS DECIMAL(10,4)) AS weekend_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Demand Surcharge]), ''), '0') AS DECIMAL(10,4)) AS demand_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Demand Additional Handling Surcharge]), ''), '0') AS DECIMAL(10,4)) AS demand_additional_handling_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Demand Large Package Surcharge]), ''), '0') AS DECIMAL(10,4)) AS demand_large_package_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[Demand Over Maximum Limits Surcharge]), ''), '0') AS DECIMAL(10,4)) AS demand_over_maximum_limits_surcharge,
        CAST(ISNULL(NULLIF(TRIM(d.[On Call Pickup]), ''), '0') AS DECIMAL(10,4)) AS on_call_pickup,
        CAST(ISNULL(NULLIF(TRIM(d.[Scheduled Pickup]), ''), '0') AS DECIMAL(10,4)) AS scheduled_pickup,
        CAST(ISNULL(NULLIF(TRIM(d.[Declared Value]), ''), '0') AS DECIMAL(10,4)) AS declared_value,
        CAST(ISNULL(NULLIF(TRIM(d.[Shipping Charge Correction Audit Fee]), ''), '0') AS DECIMAL(10,4)) AS shipping_charge_correction_audit_fee,
        CAST(ISNULL(NULLIF(TRIM(d.[Volume Rebate]), ''), '0') AS DECIMAL(10,4)) AS volume_rebate,
        CAST(ISNULL(NULLIF(TRIM(d.[Volume Rebate 2]), ''), '0') AS DECIMAL(10,4)) AS volume_rebate_2,
        CAST(ISNULL(NULLIF(TRIM(d.[Volume Rebate 3]), ''), '0') AS DECIMAL(10,4)) AS volume_rebate_3,
        CAST(ISNULL(NULLIF(TRIM(d.[Late Fee]), ''), '0') AS DECIMAL(10,4)) AS late_fee,
        CAST(ISNULL(NULLIF(TRIM(d.[Missing PLD]), ''), '0') AS DECIMAL(10,4)) AS missing_pld,
        CAST(ISNULL(NULLIF(TRIM(d.[Other Adjustments]), ''), '0') AS DECIMAL(10,4)) AS other_adjustments,
        CAST(ISNULL(NULLIF(TRIM(d.[Miscellaneous Charges]), ''), '0') AS DECIMAL(10,4)) AS miscellaneous_charges,
        CAST(ISNULL(NULLIF(TRIM(d.[Fuel Surcharge]), ''), '0') AS DECIMAL(10,4)) AS fuel_surcharge,
        cb.carrier_bill_id
    FROM billing.delta_ontrac_bill AS d
    INNER JOIN billing.carrier_bill AS cb
        ON cb.bill_number = CAST(TRIM(d.[Invoice Number]) AS VARCHAR(100))
        AND cb.carrier_id = @Carrier_id
        AND cb.file_id = @File_id
    WHERE NOT EXISTS (
        SELECT 1
        FROM billing.ontrac_bill AS ob
        WHERE ob.carrier_bill_id = cb.carrier_bill_id  -- Single field check per Design Constraint #9
    );

    SET @LineItemsInserted = @@ROWCOUNT;

    COMMIT TRANSACTION;

    SELECT
        'SUCCESS' AS Status,
        @InvoicesInserted AS InvoicesInserted,
        @LineItemsInserted AS LineItemsInserted;

END TRY
BEGIN CATCH
    IF @@TRANCOUNT > 0
        ROLLBACK TRANSACTION;

    DECLARE @ErrorMessage NVARCHAR(4000) = ERROR_MESSAGE();
    DECLARE @ErrorLine INT = ERROR_LINE();
    DECLARE @ErrorNumber INT = ERROR_NUMBER();

    DECLARE @DetailedError NVARCHAR(4000) =
        'Ontrac Insert_ELT_&_CB.sql failed at line ' + CAST(@ErrorLine AS NVARCHAR(10)) +
        ' (Error ' + CAST(@ErrorNumber AS NVARCHAR(10)) + '): ' + @ErrorMessage;

    SELECT
        'ERROR' AS Status,
        @ErrorNumber AS ErrorNumber,
        @DetailedError AS ErrorMessage,
        @ErrorLine AS ErrorLine;

    THROW 50000, @DetailedError, 1;
END CATCH;
