/*
================================================================================
Reference Data Synchronization Script - eHub
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - eHub (aggregator) carrier_id from parent pipeline
    - @File_id: INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status: 'SUCCESS' or 'ERROR'
    - CarriersAdded: INT - Number of new integrated (downstream) carriers discovered
    - ShippingMethodsAdded: INT - Number of new shipping methods discovered
    - ChargeTypesAdded: INT - Number of new charge types seeded
    - ErrorNumber: INT (if error)
    - ErrorMessage: NVARCHAR (if error)

Purpose: Populate reference tables from this file's processed billing data.

         Block 0: Auto-discover downstream carriers from ehub_bill.integrated_carrier
                  (e.g. "UniUni") into dbo.carrier with is_aggregator = 0.
         Block 1: Sync shipping methods from the [Service] column scoped to
                  (eHub carrier_id, integrated_carrier_id).
         Block 2: Seed the single eHub charge type ("Base Rate") into
                  dbo.charge_types.

Source:  billing.ehub_bill + carrier_bill JOIN (file_id filtered)
Targets: dbo.carrier
         dbo.shipping_method
         dbo.charge_types

File-Based Filtering: Joins carrier_bill and filters by file_id.
Idempotent: Safe to run multiple times - uses NOT EXISTS to prevent duplicates.
No Transaction: Each INSERT is independently idempotent via unique constraints.

Execution Order: THIRD in pipeline (after Insert_ELT_&_CB.sql completes).
================================================================================
*/

SET NOCOUNT ON;

DECLARE @CarriersAdded INT, @ShippingMethodsAdded INT, @ChargeTypesAdded INT;

BEGIN TRY

    /*
    ================================================================================
    Block 0: Auto-Discover Integrated (Downstream) Carriers
    ================================================================================
    eHub routes shipments through downstream last-mile carriers (UniUni, and
    potentially others in future files). Insert any unknown carrier name into
    dbo.carrier with is_aggregator = 0 so Block 1's FK resolution succeeds.

    Case-insensitive NOT EXISTS prevents duplicates (e.g. "uniuni" vs "UniUni").
    ================================================================================
    */

    INSERT INTO dbo.carrier (carrier_name, is_active, is_aggregator)
    SELECT DISTINCT
        e.integrated_carrier AS carrier_name,
        1 AS is_active,
        0 AS is_aggregator
    FROM
        billing.ehub_bill e
    JOIN billing.carrier_bill cb ON cb.carrier_bill_id = e.carrier_bill_id
    WHERE
        cb.file_id = @File_id
        AND e.integrated_carrier IS NOT NULL
        AND NULLIF(TRIM(e.integrated_carrier), '') IS NOT NULL
        AND NOT EXISTS (
            SELECT 1 FROM dbo.carrier c
            WHERE LOWER(c.carrier_name) = LOWER(e.integrated_carrier)
        );

    SET @CarriersAdded = @@ROWCOUNT;

    /*
    ================================================================================
    Block 1: Synchronize Shipping Methods
    ================================================================================
    Discovers distinct Service values (e.g. "UniUni Standard") and inserts them
    into dbo.shipping_method scoped to:
      - carrier_id            = @Carrier_id (eHub aggregator)
      - integrated_carrier_id = FK to the downstream carrier (e.g. UniUni)
      - method_name           = raw Service string

    Defaults: service_level='Standard', guaranteed_delivery=0, is_active=1
    ================================================================================
    */

    INSERT INTO dbo.shipping_method (
        carrier_id,
        method_name,
        service_level,
        guaranteed_delivery,
        is_active,
        integrated_carrier_id
    )
    SELECT DISTINCT
        @Carrier_id AS carrier_id,
        e.service_method AS method_name,
        'Standard' AS service_level,
        0 AS guaranteed_delivery,
        1 AS is_active,
        c.carrier_id AS integrated_carrier_id
    FROM
        billing.ehub_bill e
    JOIN billing.carrier_bill cb ON cb.carrier_bill_id = e.carrier_bill_id
    LEFT JOIN dbo.carrier c
        ON LOWER(c.carrier_name) = LOWER(e.integrated_carrier)
    WHERE
        cb.file_id = @File_id  -- FILE-BASED FILTERING
        AND e.service_method IS NOT NULL
        AND NULLIF(TRIM(e.service_method), '') IS NOT NULL
        AND NOT EXISTS (
            SELECT 1
            FROM dbo.shipping_method sm
            WHERE sm.method_name = e.service_method
                AND sm.carrier_id = @Carrier_id
                AND ISNULL(sm.integrated_carrier_id, -1) = ISNULL(c.carrier_id, -1)
        );

    SET @ShippingMethodsAdded = @@ROWCOUNT;

    /*
    ================================================================================
    Block 2: Seed Charge Type (Base Rate)
    ================================================================================
    eHub has a single charge per shipment (Shipping Cost -> Base Rate).
      freight = 1 (this IS the transportation charge)
      charge_category_id = 11 (Other) per Design Constraint #11

    Idempotent - after first run this is a no-op via NOT EXISTS.
    ================================================================================
    */

    INSERT INTO dbo.charge_types (
        carrier_id,
        charge_name,
        freight,
        charge_category_id
    )
    SELECT charge_data.carrier_id, charge_data.charge_name, charge_data.freight, charge_data.charge_category_id
    FROM (
        VALUES
            (@Carrier_id, 'Base Rate', 1, 11)   -- Shipping Cost -> freight=1, Other
    ) AS charge_data(carrier_id, charge_name, freight, charge_category_id)
    WHERE NOT EXISTS (
        SELECT 1
        FROM dbo.charge_types ct
        WHERE ct.charge_name = charge_data.charge_name
            AND ct.carrier_id = @Carrier_id
    );

    SET @ChargeTypesAdded = @@ROWCOUNT;

    /*
    ================================================================================
    Success: Return Results
    ================================================================================
    */
    SELECT
        'SUCCESS' AS Status,
        @CarriersAdded AS CarriersAdded,
        @ShippingMethodsAdded AS ShippingMethodsAdded,
        @ChargeTypesAdded AS ChargeTypesAdded;

END TRY
BEGIN CATCH
    DECLARE @ErrorMessage NVARCHAR(4000) = ERROR_MESSAGE();
    DECLARE @ErrorLine INT = ERROR_LINE();
    DECLARE @ErrorNumber INT = ERROR_NUMBER();

    DECLARE @DetailedError NVARCHAR(4000) =
        '[eHub] Sync_Reference_Data.sql failed at line ' + CAST(@ErrorLine AS NVARCHAR(10)) +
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
Idempotency via NOT EXISTS with carrier_id                  (#4)
File-based filtering via carrier_bill JOIN                  (#12)
Charge category: Other (11) for Base Rate                   (#11)
Aggregator pattern: downstream carriers auto-discovered     (aggregator pattern)
================================================================================
*/
