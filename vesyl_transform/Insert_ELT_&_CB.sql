/*
================================================================================
Insert Script: ELT & Carrier Bill (CB) - Transactional  [Vesyl]
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - Carrier ID from parent pipeline (Vesyl, is_aggregator = 1)
    - @File_id:    INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status: 'SUCCESS' or 'ERROR'
    - InvoicesInserted: INT - Number of carrier_bill records inserted
    - LineItemsInserted: INT - Number of vesyl_bill line items inserted
    - ErrorNumber: INT (if error)
    - ErrorMessage: NVARCHAR (if error)

Purpose: Two-step transactional data insertion process with file tracking:
         1. Aggregate and insert invoice-level summary data from
            billing.delta_vesyl_bill into billing.carrier_bill with file_id.
            One synthetic invoice per file.
         2. Insert line-level billing data from billing.delta_vesyl_bill into
            billing.vesyl_bill (Carrier Bill line items).

Invoice Number Generation (aggregator pattern, same shape as EasyPost):
         bill_number     = 'Vesyl_' + FORMAT(MAX(created_at) AS DATE, 'yyyy-MM-dd')
         bill_date       = CAST(MAX(created_at) AS DATE)
         account_number  = NULL  (Vesyl export carries no carrier_account_id analog)
         total_amount    = SUM(CAST(rate AS DECIMAL(18,2)))   -- see note below
         num_shipments   = COUNT(tracking_code)
         file_id         = @File_id

Authoritative amount per sub-carrier (CASE on d.carrier):
         Oct-26 sample profile (verified against all 34,517 rows):
           - OSMWorldwide (91%): postage_fee = $0.00 ALWAYS, rate > 0
           - USPS         ( 9%): postage_fee = rate exactly (1:1 match)
         Logic: USPS rows use postage_fee, everything else uses rate.
         A new sub-carrier appearing here (ParcelSelect, etc.) will default
         to rate — safest fallback given OSMWorldwide behavior.

Dollar-formatted fees in the CSV:
         label_fee / postage_fee / insurance_fee arrive as strings like
         '$6.87 ' (leading $, trailing space). REPLACE '$' then TRIM then CAST.
         `rate` is a plain decimal string ('6.87') - direct CAST, no $ strip.

Source:   billing.delta_vesyl_bill
Targets:  billing.carrier_bill (invoice summaries with file_id)
          billing.vesyl_bill   (line items)

Validation: Fails fast if created_at or tracking_code is NULL or empty.
Match:      Step 1: file_id (INSERT WHERE NOT EXISTS) - one invoice per file
            Step 2: carrier_bill_id only (per Design Constraint #9)
Transaction: Both inserts wrapped in transaction for atomicity.

Execution Order: SECOND in pipeline (after ValidateCarrierInfo.sql)
================================================================================
*/

SET NOCOUNT ON;
SET XACT_ABORT ON;  -- Automatically rollback on error

DECLARE @InvoicesInserted INT, @LineItemsInserted INT;

BEGIN TRANSACTION;

BEGIN TRY
    /*
    ============================================================================
    Step 1: Insert Invoice-Level Summary Data
    ============================================================================
    Aggregator pattern: one synthetic invoice per file.
    account_number intentionally NULL (no Vesyl account identifier in export).
    Null-tracking filter in WHERE: Vesyl never produces account-level service
    charges, so rows without tracking_code are noise, NOT service charges.
    ============================================================================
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
        'Vesyl_' + FORMAT(CAST(MAX(d.created_at) AS DATE), 'yyyy-MM-dd') AS bill_number,
        CAST(MAX(d.created_at) AS DATE) AS bill_date,
        -- Per-sub-carrier authoritative amount: USPS uses postage_fee (= rate), all others (OSMWorldwide etc.) use rate.
        SUM(
            CASE
                WHEN UPPER(TRIM(d.carrier)) = 'USPS'
                    THEN CAST(COALESCE(NULLIF(TRIM(REPLACE(d.postage_fee, '$', '')), ''), '0') AS decimal(18,2))
                ELSE CAST(COALESCE(NULLIF(TRIM(d.rate), ''), '0') AS decimal(18,2))
            END
        ) AS total_amount,
        COUNT(d.tracking_code) AS num_shipments,
        NULL AS account_number,  -- Vesyl export has no account_id column
        @File_id AS file_id
    FROM
        billing.delta_vesyl_bill AS d
    WHERE
        d.created_at IS NOT NULL
        AND NULLIF(TRIM(d.created_at), '') IS NOT NULL
        AND d.tracking_code IS NOT NULL
        AND NULLIF(TRIM(d.tracking_code), '') IS NOT NULL
    HAVING NOT EXISTS (
        SELECT 1
        FROM billing.carrier_bill cb
        WHERE cb.file_id = @File_id  -- File-based idempotency
    );

    SET @InvoicesInserted = @@ROWCOUNT;

    /*
    ============================================================================
    Step 2: Insert Line-Level Billing Data
    ============================================================================
    billing.vesyl_bill mirrors billing.easypost_bill's columns (subset):
      - Omits carbon_offset_fee (absent in Vesyl source)
      - Omits carrier_account_id (no Vesyl analog)
    Everything else matches EasyPost 1:1.

    Units (hardcoded - Vesyl source has no UOM column):
      - weight              -> OZ
      - length/width/height -> IN

    $-formatted fees: label_fee / postage_fee / insurance_fee need
    REPLACE('$','') + TRIM before CAST. `rate` is plain - direct CAST.
    ============================================================================
    */
    INSERT INTO billing.vesyl_bill (
        tracking_code,
        invoice_number,
        carrier_bill_id,
        weight,
        rate,
        label_fee,
        postage_fee,
        usps_zone,
        from_zip,
        [length],
        width,
        height,
        postage_label_created_at,
        insurance_fee,
        bill_date,
        service,
        integrated_carrier
    )
    SELECT
        TRIM(d.tracking_code) AS tracking_code,
        cb.bill_number AS invoice_number,
        cb.carrier_bill_id,

        -- Weight (already in OZ by Vesyl convention - no UOM column in source)
        CAST(COALESCE(NULLIF(TRIM(d.weight), ''), '0') AS decimal(18,2)) AS weight,

        -- Rate is a plain decimal string - direct CAST (fail fast)
        CAST(COALESCE(NULLIF(TRIM(d.rate), ''), '0') AS decimal(18,2)) AS rate,

        -- Dollar-formatted fees: strip '$' + whitespace, then CAST
        CAST(COALESCE(NULLIF(TRIM(REPLACE(d.label_fee,   '$', '')), ''), '0') AS decimal(18,2)) AS label_fee,
        CAST(COALESCE(NULLIF(TRIM(REPLACE(d.postage_fee, '$', '')), ''), '0') AS decimal(18,2)) AS postage_fee,

        -- Routing
        CAST(NULLIF(TRIM(d.usps_zone), '') AS tinyint) AS usps_zone,
        d.from_zip,

        -- Dimensions (already in IN by Vesyl convention - no UOM column in source)
        CAST(COALESCE(NULLIF(TRIM(d.length), ''), '0') AS decimal(18,2)) AS [length],
        CAST(COALESCE(NULLIF(TRIM(d.width),  ''), '0') AS decimal(18,2)) AS width,
        CAST(COALESCE(NULLIF(TRIM(d.height), ''), '0') AS decimal(18,2)) AS height,

        -- Label created at (RFC3339 -> datetime2)
        CAST(NULLIF(TRIM(d.postage_label_created_at), '') AS datetime2) AS postage_label_created_at,

        -- Insurance fee ($-formatted)
        CAST(COALESCE(NULLIF(TRIM(REPLACE(d.insurance_fee, '$', '')), ''), '0') AS decimal(18,2)) AS insurance_fee,

        cb.bill_date AS bill_date,
        d.service,

        -- Integrated carrier (OSMWorldwide / USPS / ParcelSelect / etc.)
        NULLIF(TRIM(d.carrier), '') AS integrated_carrier
    FROM
        billing.delta_vesyl_bill AS d
    INNER JOIN billing.carrier_bill cb
        ON cb.carrier_id = @Carrier_id
        AND cb.file_id = @File_id  -- Join to the row just inserted in Step 1
    WHERE
        d.created_at IS NOT NULL
        AND NULLIF(TRIM(d.created_at), '') IS NOT NULL
        AND d.tracking_code IS NOT NULL
        AND NULLIF(TRIM(d.tracking_code), '') IS NOT NULL
        AND NOT EXISTS (
            SELECT 1
            FROM billing.vesyl_bill t
            WHERE t.carrier_bill_id = cb.carrier_bill_id  -- Design Constraint #9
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
        '[Vesyl] Insert_ELT_&_CB.sql failed at line ' + CAST(@ErrorLine AS NVARCHAR(10)) +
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
#2  - Transaction wraps both INSERTs for atomicity
#3  - Direct CAST (fail fast), no TRY_CAST
#4  - Idempotency via NOT EXISTS; Step 1 keyed on file_id, Step 2 on carrier_bill_id
#7  - Unit hardcode: weight = OZ, dimensions = IN (no UOM column in source)
#8  - Returns Status, InvoicesInserted, LineItemsInserted
#9  - Line items NOT EXISTS uses carrier_bill_id only
#11 - Aggregator: all charges will be category 'Other' (11); seeded in Sync script
================================================================================
*/
