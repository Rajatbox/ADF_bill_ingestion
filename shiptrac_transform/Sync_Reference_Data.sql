/*
================================================================================
Reference Data Synchronization Script (Shiptrac)
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - Shiptrac carrier_id from parent pipeline
    - @File_id:    INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status:               'SUCCESS' or 'ERROR'
    - ShippingMethodsAdded: INT - Number of new shipping methods discovered
    - ChargeTypesAdded:     INT - Number of new charge types seeded
    - ErrorNumber:          INT (if error)
    - ErrorMessage:         NVARCHAR (if error)
    - ErrorLine:            INT (if error)

Purpose: Idempotent synchronization of reference data:
         1. Sync dbo.shipping_method with new Shipping service values seen in bill
         2. Seed Shiptrac's 4 fixed charge types in dbo.charge_types
            (Base Rate, Delivery Area Surcharge, Fuel Surcharge, Additional Surcharge)

Source:   billing.shiptrac_bill + billing.carrier_bill JOIN (file_id filtered)

Targets:  dbo.shipping_method
          dbo.charge_types

File-Based Filtering: Uses @File_id to process only the current file's data
                      (via required JOIN to carrier_bill per Design Constraint #12).

Idempotent: Safe to run multiple times - uses NOT EXISTS to prevent duplicates.

Execution Order: THIRD in pipeline (after Insert_ELT_&_CB.sql completes).
================================================================================
*/

SET NOCOUNT ON;

DECLARE @ShippingMethodsAdded INT, @ChargeTypesAdded INT;

BEGIN TRY
    /*
    ================================================================================
    Block 1: Synchronize Shipping Methods
    ================================================================================
    Discovers distinct Shipping service values from shiptrac_bill for the current
    file and inserts any new methods with sensible defaults:
      - method_name: raw shipping_service (e.g. "Parcel Select / NONCONSTANDARD")
      - service_level: 'Standard'
      - guaranteed_delivery: 0
      - is_active: 1
    ================================================================================
    */

    INSERT INTO dbo.shipping_method (
        carrier_id,
        method_name,
        service_level,
        guaranteed_delivery,
        is_active
    )
    SELECT DISTINCT
        @Carrier_id             AS carrier_id,
        sb.shipping_service     AS method_name,
        'Standard'              AS service_level,
        0                       AS guaranteed_delivery,
        1                       AS is_active
    FROM
        billing.shiptrac_bill AS sb
        JOIN billing.carrier_bill AS cb ON cb.carrier_bill_id = sb.carrier_bill_id
    WHERE
        cb.file_id = @File_id                       -- File-based filtering
        AND sb.shipping_service IS NOT NULL
        AND NOT EXISTS (
            SELECT 1
            FROM dbo.shipping_method AS sm
            WHERE sm.method_name = sb.shipping_service
                AND sm.carrier_id = @Carrier_id
        );

    SET @ShippingMethodsAdded = @@ROWCOUNT;

    /*
    ================================================================================
    Block 2: Seed Shiptrac Charge Types
    ================================================================================
    Shiptrac's narrow CSV has exactly 4 named charge columns. Seed one charge_type
    row per column, all categorized as Other (charge_category_id = 11) since no
    other category applies. Base Rate is flagged freight=1; surcharges freight=0.
    Insert only if (carrier_id, charge_name) doesn't already exist.
    ================================================================================
    */

    INSERT INTO dbo.charge_types (carrier_id, charge_name, freight, dt, charge_category_id, markup)
    SELECT @Carrier_id, v.charge_name, v.freight, 0, 11, 1
    FROM (
        VALUES
            ('Base Rate',                1),
            ('Delivery Area Surcharge',  0),
            ('Fuel Surcharge',           0),
            ('Additional Surcharge',     0)
    ) AS v(charge_name, freight)
    WHERE NOT EXISTS (
        SELECT 1
        FROM dbo.charge_types AS ct
        WHERE ct.carrier_id = @Carrier_id
            AND ct.charge_name = v.charge_name
    );

    SET @ChargeTypesAdded = @@ROWCOUNT;

    -- Return success metrics
    SELECT
        'SUCCESS'                AS Status,
        @ShippingMethodsAdded    AS ShippingMethodsAdded,
        @ChargeTypesAdded        AS ChargeTypesAdded;

END TRY
BEGIN CATCH
    -- Build descriptive error details (no rollback needed - no transaction)
    DECLARE @ErrorMessage NVARCHAR(4000) = ERROR_MESSAGE();
    DECLARE @ErrorLine    INT            = ERROR_LINE();
    DECLARE @ErrorNumber  INT            = ERROR_NUMBER();

    DECLARE @DetailedError NVARCHAR(4000) =
        'Shiptrac Sync_Reference_Data.sql failed at line ' + CAST(@ErrorLine AS NVARCHAR(10)) +
        ' (Error ' + CAST(@ErrorNumber AS NVARCHAR(10)) + '): ' + @ErrorMessage;

    SELECT
        'ERROR'         AS Status,
        @ErrorNumber    AS ErrorNumber,
        @DetailedError  AS ErrorMessage,
        @ErrorLine      AS ErrorLine;

    THROW 50000, @DetailedError, 1;
END CATCH;
