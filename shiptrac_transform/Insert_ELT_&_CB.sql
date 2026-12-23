/*
================================================================================
Insert Script: ELT & Carrier Bill (CB) - Transactional (Shiptrac)
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - Shiptrac carrier_id from parent pipeline
    - @File_id:    INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status:            'SUCCESS' or 'ERROR'
    - InvoicesInserted:  INT - Number of carrier_bill records inserted
    - LineItemsInserted: INT - Number of shiptrac_bill line items inserted
    - ErrorNumber:       INT (if error)
    - ErrorMessage:      NVARCHAR (if error)
    - ErrorLine:         INT (if error)

Purpose: Two-step transactional data insertion process with file tracking:
         1. Aggregate and insert invoice-level summary data from
            delta_shiptrac_bill into carrier_bill with file_id -
            generates carrier_bill_id.
         2. Insert line-level billing data from delta_shiptrac_bill into
            shiptrac_bill (Carrier Bill line items) with carrier_bill_id FK.

Source:   billing.delta_shiptrac_bill
Targets:  billing.carrier_bill   (invoice summaries with file_id)
          billing.shiptrac_bill  (line items)

Invoice Grain: One carrier_bill row per Invoice Number per file.
  bill_number    = Invoice Number
  bill_date      = CAST(Invoice date AS DATE)
  total_amount   = MAX(CAST(Total Invoice AS DECIMAL(18,2)))  -- repeated per row in source
  num_shipments  = COUNT(DISTINCT Tracking Number)
  account_number = MAX(Account)                               -- e.g. "Product Society"

File Tracking: file_id stored in carrier_bill enables:
               - File-based idempotency checks (same file won't create duplicates)
               - Cross-carrier parallel processing
               - Selective file retry on failure

Validation:  Fails fast (CAST, not TRY_CAST) if Invoice Number, Invoice date,
             or Tracking Number cannot be parsed.
Match:       Step 1: file_id (INSERT WHERE NOT EXISTS) - per Design Constraint #12
             Step 2: carrier_bill_id only (INSERT WHERE NOT EXISTS) - per Design Constraint #9
Transaction: Both inserts wrapped in transaction for atomicity.

Dropped (always empty in observed export): pickup_location, client, order_status,
         warehouse, charge_type. Raw values remain available via delta_shiptrac_bill.

Execution Order: SECOND in pipeline (after ValidateCarrierInfo.sql)
================================================================================
*/

SET NOCOUNT ON;
SET XACT_ABORT ON;  -- Automatically rollback on error

DECLARE @InvoicesInserted INT, @LineItemsInserted INT;

BEGIN TRANSACTION;

BEGIN TRY
    /*
    ================================================================================
    Step 1: Insert Invoice-Level Summary Data
    ================================================================================
    Aggregates delta_shiptrac_bill into one carrier_bill row per Invoice Number.
    Total Invoice is repeated across every source row for the same invoice, so MAX()
    yields the file-stated invoice total (sum of Total Charge per shipment reconciles
    to this value).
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
        @Carrier_id                                                                     AS carrier_id,
        CAST(TRIM(d.[Invoice Number]) AS VARCHAR(100))                                  AS bill_number,
        CAST(TRIM(d.[Invoice date]) AS DATE)                                            AS bill_date,
        MAX(CAST(NULLIF(TRIM(d.[Total Invoice (USD)]), '') AS DECIMAL(18,2)))            AS total_amount,
        COUNT(DISTINCT d.[Tracking Number])                                             AS num_shipments,
        MAX(TRIM(d.[Account]))                                                          AS account_number,
        @File_id                                                                        AS file_id
    FROM
        billing.delta_shiptrac_bill AS d
    WHERE
        NULLIF(TRIM(d.[Invoice Number]), '') IS NOT NULL
        AND NULLIF(TRIM(d.[Invoice date]), '') IS NOT NULL
    GROUP BY
        CAST(TRIM(d.[Invoice Number]) AS VARCHAR(100)),
        CAST(TRIM(d.[Invoice date]) AS DATE)
    HAVING
        NOT EXISTS (
            SELECT 1
            FROM billing.carrier_bill AS cb
            WHERE cb.file_id = @File_id  -- File-based idempotency: same file = same data
        );

    SET @InvoicesInserted = @@ROWCOUNT;

    /*
    ================================================================================
    Step 2: Insert Line-Level Billing Data
    ================================================================================
    Inserts one row per delta_shiptrac_bill row (one shipment per row) into
    shiptrac_bill. Joins with carrier_bill via (bill_number, bill_date, carrier_id,
    file_id) to route each row to its invoice. Dropped columns (pickup_location,
    client, order_status, warehouse, charge_type) are not re-read here - they
    remain in delta_shiptrac_bill only.

    Idempotency: NOT EXISTS on carrier_bill_id only - if invoice is processed, skip
    all its lines (Design Constraint #9).
    ================================================================================
    */

    INSERT INTO billing.shiptrac_bill (
        carrier_bill_id,
        tracking_number,
        reference,
        shipping_service,
        [zone],
        date_label_created,
        date_of_charge,
        base_rate,
        das_amount,
        fuel_surcharge,
        additional_surcharges,
        additional_surcharge_details,
        total_charge,
        length,
        width,
        height,
        entered_weight,
        billable_weight,
        weight_units,
        address_line_1,
        address_line_2,
        city,
        [state],
        pincode
    )
    SELECT
        cb.carrier_bill_id,
        CAST(TRIM(d.[Tracking Number]) AS NVARCHAR(255))                                    AS tracking_number,
        CAST(NULLIF(TRIM(d.[Reference]), '') AS NVARCHAR(255))                              AS reference,
        CAST(NULLIF(TRIM(d.[Shipping service]), '') AS NVARCHAR(255))                       AS shipping_service,
        CAST(NULLIF(TRIM(d.[Zone]), '') AS VARCHAR(50))                                     AS [zone],
        CAST(NULLIF(TRIM(d.[Date Label Created]), '') AS DATE)                              AS date_label_created,
        CAST(NULLIF(TRIM(d.[Date of Charge]), '') AS DATE)                                  AS date_of_charge,
        CAST(NULLIF(TRIM(d.[Base Rate (USD)]), '') AS DECIMAL(18,4))                        AS base_rate,
        CAST(NULLIF(TRIM(d.[Delivery Area Surcharge(DAS) (USD)]), '') AS DECIMAL(18,4))     AS das_amount,
        CAST(NULLIF(TRIM(d.[Fuel Surcharge (USD)]), '') AS DECIMAL(18,4))                   AS fuel_surcharge,
        CAST(NULLIF(TRIM(d.[Additional Surcharges (USD)]), '') AS DECIMAL(18,4))            AS additional_surcharges,
        CAST(NULLIF(TRIM(d.[Additional Surcharge Details]), '') AS NVARCHAR(500))           AS additional_surcharge_details,
        CAST(NULLIF(TRIM(d.[Total Charge (USD)]), '') AS DECIMAL(18,4))                     AS total_charge,
        CAST(NULLIF(TRIM(d.[Length]), '') AS DECIMAL(18,2))                                 AS length,
        CAST(NULLIF(TRIM(d.[Width]), '') AS DECIMAL(18,2))                                  AS width,
        CAST(NULLIF(TRIM(d.[Height]), '') AS DECIMAL(18,2))                                 AS height,
        CAST(NULLIF(TRIM(d.[Entered Weight]), '') AS DECIMAL(18,4))                         AS entered_weight,
        CAST(NULLIF(TRIM(d.[Billable Weight]), '') AS DECIMAL(18,4))                        AS billable_weight,
        CAST(NULLIF(TRIM(d.[Weight Units]), '') AS VARCHAR(10))                             AS weight_units,
        CAST(NULLIF(TRIM(d.[Address line 1]), '') AS NVARCHAR(255))                         AS address_line_1,
        CAST(NULLIF(TRIM(d.[Address line 2]), '') AS NVARCHAR(255))                         AS address_line_2,
        CAST(NULLIF(TRIM(d.[City]), '') AS NVARCHAR(100))                                   AS city,
        CAST(NULLIF(TRIM(d.[State]), '') AS VARCHAR(10))                                    AS [state],
        CAST(NULLIF(TRIM(d.[Pincode]), '') AS VARCHAR(20))                                  AS pincode
    FROM
        billing.delta_shiptrac_bill AS d
    INNER JOIN billing.carrier_bill AS cb
        ON cb.bill_number = CAST(TRIM(d.[Invoice Number]) AS VARCHAR(100))
        AND cb.bill_date  = CAST(TRIM(d.[Invoice date]) AS DATE)
        AND cb.carrier_id = @Carrier_id
        AND cb.file_id    = @File_id
    WHERE
        NULLIF(TRIM(d.[Tracking Number]), '') IS NOT NULL
        AND NOT EXISTS (
            SELECT 1
            FROM billing.shiptrac_bill AS sb
            WHERE sb.carrier_bill_id = cb.carrier_bill_id  -- Single field check per Design Constraint #9
        );

    SET @LineItemsInserted = @@ROWCOUNT;

    COMMIT TRANSACTION;

    -- Return success metrics
    SELECT
        'SUCCESS'            AS Status,
        @InvoicesInserted    AS InvoicesInserted,
        @LineItemsInserted   AS LineItemsInserted;

END TRY
BEGIN CATCH
    -- Rollback on error
    IF @@TRANCOUNT > 0
        ROLLBACK TRANSACTION;

    -- Build descriptive error details
    DECLARE @ErrorMessage NVARCHAR(4000) = ERROR_MESSAGE();
    DECLARE @ErrorLine    INT            = ERROR_LINE();
    DECLARE @ErrorNumber  INT            = ERROR_NUMBER();

    DECLARE @DetailedError NVARCHAR(4000) =
        'Shiptrac Insert_ELT_&_CB.sql failed at line ' + CAST(@ErrorLine AS NVARCHAR(10)) +
        ' (Error ' + CAST(@ErrorNumber AS NVARCHAR(10)) + '): ' + @ErrorMessage;

    SELECT
        'ERROR'         AS Status,
        @ErrorNumber    AS ErrorNumber,
        @DetailedError  AS ErrorMessage,
        @ErrorLine      AS ErrorLine;

    THROW 50000, @DetailedError, 1;
END CATCH;
