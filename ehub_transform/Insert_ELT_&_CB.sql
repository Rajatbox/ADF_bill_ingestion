/*
================================================================================
Insert Script: ELT & Carrier Bill (CB) - Transactional
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - Carrier identifier from parent pipeline (eHub aggregator)
    - @File_id: INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status: 'SUCCESS' or 'ERROR'
    - InvoicesInserted: INT - Number of carrier_bill records inserted
    - LineItemsInserted: INT - Number of ehub_bill line items inserted
    - ErrorNumber: INT (if error)
    - ErrorMessage: NVARCHAR (if error)

Purpose: Two-step transactional data insertion process with file tracking:
         1. Aggregate and insert invoice-level summary data from delta_ehub_bill
            into carrier_bill with file_id - generates carrier_bill_id
         2. Insert line-level billing data from delta_ehub_bill (ELT staging)
            into billing.ehub_bill (Carrier Bill line items) with carrier_bill_id FK

Aggregator Pattern (eHub):
         eHub is an aggregator source - invoices are per-shipment only with NO
         account-level charges. One synthetic bill_number is derived per file:
             bill_number    = 'eHub_' + FORMAT(MAX([Ship date]), 'yyyy-MM-dd')
             bill_date      = CAST(MAX([Ship date]) AS DATE)
             total_amount   = SUM(CAST([Shipping Cost] AS DECIMAL(18,2)))
             num_shipments  = COUNT([Tracking Number])
             account_number = MAX([Account Reference])  -- e.g. "DIME"
             file_id        = @File_id
         Null-tracking rows are filtered out (aggregator pattern - no
         Service_charges sentinel row ever generated for eHub).

Source:   billing.delta_ehub_bill
Targets:  billing.carrier_bill (invoice summaries)
          billing.ehub_bill (line items)

Validation: Fails if [Ship date] or [Tracking Number] is NULL or empty
Match:      Step 1: (carrier_id, file_id) idempotency
            Step 2: carrier_bill_id only (NOT EXISTS) per Design Constraint #9
Transaction: Both inserts wrapped in a transaction for atomicity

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
    Aggregates all valid shipment rows into a single synthetic invoice for the file.

    Calculates:
    - bill_number:   'eHub_' + FORMAT(MAX([Ship date]) AS DATE, 'yyyy-MM-dd')
    - bill_date:     CAST(MAX([Ship date]) AS DATE)
    - total_amount:  SUM of Shipping Cost
    - num_shipments: COUNT of tracking numbers in the file
    - account_number: MAX([Account Reference]) (e.g. "DIME")

    Aggregator Null-Tracking Filter (Aggregator Pattern):
      eHub never produces account-level charges, so rows with NULL/empty tracking
      number are invalid data - filter them out here. Do NOT route them to the
      Service_charges sentinel.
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
        'eHub_' + FORMAT(CAST(MAX(d.[Ship date]) AS DATE), 'yyyy-MM-dd') AS bill_number,
        CAST(MAX(d.[Ship date]) AS DATE) AS bill_date,
        SUM(CAST(d.[Shipping Cost] AS DECIMAL(18,2))) AS total_amount,
        COUNT(*) AS num_shipments,
        MAX(d.[Account Reference]) AS account_number,
        @File_id AS file_id
    FROM
        billing.delta_ehub_bill AS d
    WHERE
        -- Aggregator null-tracking filter + fail-fast validation
        d.[Ship date] IS NOT NULL
        AND NULLIF(TRIM(d.[Ship date]), '') IS NOT NULL
        AND d.[Tracking Number] IS NOT NULL
        AND NULLIF(TRIM(d.[Tracking Number]), '') IS NOT NULL
    HAVING NOT EXISTS (
        SELECT 1
        FROM billing.carrier_bill cb
        WHERE cb.file_id = @File_id          -- FILE-BASED IDEMPOTENCY
          AND cb.carrier_id = @Carrier_id    -- scoped to eHub
    );

    SET @InvoicesInserted = @@ROWCOUNT;

    /*
    ================================================================================
    Step 2: Insert Line-Level Billing Data
    ================================================================================
    Inserts individual shipment records from delta_ehub_bill into billing.ehub_bill.

    Join Strategy (matches Eliteworks synthetic-invoice model):
    - Step 1 creates exactly ONE invoice per file for @Carrier_id + @File_id.
    - Step 2 joins on (carrier_id, file_id) -> matches exactly ONE carrier_bill row.
    - NOT EXISTS checks carrier_bill_id only per Design Constraint #9.

    Column mapping (CSV -> ehub_bill):
    - [Ship date]                -> shipment_date (DATETIME)
    - [Service]                  -> service_method (e.g. "UniUni Standard")
    - [Price Group]              -> zone (destination zone 1-8)
    - [Shipping Cost]            -> charged_amount + platform_charged
                                    (Meter Cost dropped - 100% duplicate of
                                     Shipping Cost in Oct-26 sample)
    - [Parcel Weight] (OZ)       -> shipment_weight_lbs (column name is
                                    misleading - raw value is already ounces;
                                    pass-through in Insert_Unified_tables.sql)
    - [Parcel Length/Width/Height] (IN) -> package_*_in (pass-through)
    - [Carrier]                  -> integrated_carrier (e.g. "UniUni")
    - [Status]                   -> shipment_status
    - [Last Tracking Event Code] -> last_event_code

    Unit assumptions (hardcoded - eHub CSV has NO UOM columns):
    - Weight: OZ (pass-through; staging column shipment_weight_lbs is misnamed)
    - Dimensions: inches (no conversion)
    See additional_reference.md for the full rationale.
    ================================================================================
    */

    INSERT INTO billing.ehub_bill (
        carrier_bill_id,
        invoice_number,
        invoice_date,
        tracking_number,
        shipment_date,
        service_method,
        [zone],
        charged_amount,
        platform_charged,
        shipment_weight_lbs,
        package_length_in,
        package_width_in,
        package_height_in,
        from_postal,
        to_postal,
        to_city,
        to_state,
        to_country,
        shipment_status,
        last_event_code,
        integrated_carrier
    )
    SELECT
        -- FK to invoice summary
        cb.carrier_bill_id,

        -- Invoice identifiers from carrier_bill (Step 1)
        cb.bill_number AS invoice_number,
        cb.bill_date   AS invoice_date,

        -- Shipment identifier
        TRIM(d.[Tracking Number]) AS tracking_number,

        -- Dates
        CAST(d.[Ship date] AS DATETIME) AS shipment_date,

        -- Service and routing
        d.[Service] AS service_method,
        d.[Price Group] AS [zone],

        -- Charge: Shipping Cost is authoritative. Meter Cost is NOT stored
        -- (confirmed 100% duplicate of Shipping Cost in the Oct-26 sample).
        CAST(d.[Shipping Cost] AS DECIMAL(18,2)) AS charged_amount,
        CAST(d.[Shipping Cost] AS DECIMAL(18,2)) AS platform_charged,

        -- Package dimensions (raw units - pass-through in Insert_Unified_tables.sql).
        -- Parcel Weight is OZ despite the destination column being named
        -- shipment_weight_lbs (misnomer; rename deferred to a schema migration).
        CAST(d.[Parcel Weight] AS DECIMAL(18,2)) AS shipment_weight_lbs,
        CAST(d.[Parcel Length] AS DECIMAL(18,2)) AS package_length_in,
        CAST(d.[Parcel Width]  AS DECIMAL(18,2)) AS package_width_in,
        CAST(d.[Parcel Height] AS DECIMAL(18,2)) AS package_height_in,

        -- Origin / destination
        d.[Sender Postal Code]    AS from_postal,
        d.[Recipient Postal Code] AS to_postal,
        d.[Recipient City]        AS to_city,
        d.[Recipient State]       AS to_state,
        d.[Recipient Country]     AS to_country,

        -- Status + event code
        d.[Status] AS shipment_status,
        d.[Last Tracking Event Code] AS last_event_code,

        -- Integrated (downstream) carrier - e.g. "UniUni" in Oct-26 sample
        NULLIF(TRIM(d.[Carrier]), '') AS integrated_carrier
    FROM billing.delta_ehub_bill d
    INNER JOIN billing.carrier_bill cb
        ON cb.carrier_id = @Carrier_id
        AND cb.file_id = @File_id          -- joins to the row just inserted in Step 1
    WHERE
        -- Aggregator null-tracking filter + fail-fast validation
        d.[Ship date] IS NOT NULL
        AND NULLIF(TRIM(d.[Ship date]), '') IS NOT NULL
        AND d.[Tracking Number] IS NOT NULL
        AND NULLIF(TRIM(d.[Tracking Number]), '') IS NOT NULL
        -- Idempotency (Design Constraint #9): carrier_bill_id only
        AND NOT EXISTS (
            SELECT 1
            FROM billing.ehub_bill t
            WHERE t.carrier_bill_id = cb.carrier_bill_id
        );

    SET @LineItemsInserted = @@ROWCOUNT;

    /*
    ================================================================================
    Success: Commit and Return Results
    ================================================================================
    */
    COMMIT TRANSACTION;

    SELECT
        'SUCCESS' AS Status,
        @InvoicesInserted AS InvoicesInserted,
        @LineItemsInserted AS LineItemsInserted;

END TRY
BEGIN CATCH
    /*
    ================================================================================
    Error Handling: Rollback and Return Detailed Error Information
    ================================================================================
    */
    IF @@TRANCOUNT > 0
        ROLLBACK TRANSACTION;

    DECLARE @ErrorMessage NVARCHAR(4000) = ERROR_MESSAGE();
    DECLARE @ErrorLine INT = ERROR_LINE();
    DECLARE @ErrorNumber INT = ERROR_NUMBER();

    DECLARE @DetailedError NVARCHAR(4000) =
        '[eHub] Insert_ELT_&_CB.sql failed at line ' + CAST(@ErrorLine AS NVARCHAR(10)) +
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
Transaction wraps both INSERTs for atomicity                 (#2)
Direct CAST (fail fast), no TRY_CAST                         (#3)
Idempotency via NOT EXISTS with carrier_id + file_id         (#4, #12)
Aggregator null-tracking filter in Step 1                    (aggregator pattern)
No Service_charges sentinel routing                          (aggregator pattern)
Line items NOT EXISTS check uses carrier_bill_id only        (#9)
Weight pass-through (raw value is already OZ)                (#7)
================================================================================
*/
