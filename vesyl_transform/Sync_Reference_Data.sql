/*
================================================================================
Reference Data Synchronization Script  [Vesyl]
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - Vesyl carrier_id from parent pipeline
    - @File_id:    INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status: 'SUCCESS' or 'ERROR'
    - CarriersAdded: INT         - integrated carriers auto-discovered
    - ShippingMethodsAdded: INT  - shipping methods auto-discovered
    - ErrorNumber: INT (if error)
    - ErrorMessage: NVARCHAR (if error)

Purpose: Populate/maintain reference tables from processed Vesyl billing data.

         Block 0: Auto-discover integrated carriers from billing data
                  into dbo.carrier (OSMWorldwide, USPS, ParcelSelect, ...).
                  Case-insensitive duplicate guard. is_aggregator = 0.
         Block 1: Sync dbo.shipping_method (discovered from data), FK'd to
                  integrated_carrier_id.
         Block 2: ONE-TIME SEED of 3 fixed Vesyl charge types (static):
                  Base Rate, Label Fee, Insurance Fee.
                  All category 'Other' (11). Base Rate is freight=1.

Source:  billing.vesyl_bill + carrier_bill JOIN (file_id filtered)
Targets: dbo.carrier, dbo.shipping_method, dbo.charge_types

File-Based Filtering: Join to billing.carrier_bill, WHERE cb.file_id = @File_id.

Execution Order: THIRD in pipeline (after Insert_ELT_&_CB.sql)

Idempotent: Safe to re-run; each INSERT uses NOT EXISTS.
No Transaction: Each INSERT is independently idempotent.
================================================================================
*/

SET NOCOUNT ON;

DECLARE @CarriersAdded INT, @ShippingMethodsAdded INT;

BEGIN TRY

    /*
    ============================================================================
    Block 0: Auto-Discover Integrated Carriers
    ============================================================================
    Vesyl references sub-carriers (OSMWorldwide, USPS, ParcelSelect, ...) by
    name in the `carrier` column (stored as vesyl_bill.integrated_carrier).
    Insert any unseen carriers before the shipping_method sync so the
    LEFT JOIN resolves integrated_carrier_id correctly.
    ============================================================================
    */
    INSERT INTO dbo.carrier (carrier_name, is_active, is_aggregator)
    SELECT DISTINCT
        v.integrated_carrier AS carrier_name,
        1 AS is_active,
        0 AS is_aggregator
    FROM
        billing.vesyl_bill v
        JOIN billing.carrier_bill cb ON cb.carrier_bill_id = v.carrier_bill_id
    WHERE
        cb.file_id = @File_id
        AND v.integrated_carrier IS NOT NULL
        AND NULLIF(TRIM(v.integrated_carrier), '') IS NOT NULL
        AND NOT EXISTS (
            SELECT 1 FROM dbo.carrier c
            WHERE LOWER(c.carrier_name) = LOWER(v.integrated_carrier)
        );

    SET @CarriersAdded = @@ROWCOUNT;

    /*
    ============================================================================
    Block 1: Synchronize Shipping Methods
    ============================================================================
    Pair each (service, integrated_carrier) seen in this file with @Carrier_id.
    integrated_carrier_id resolved via LEFT JOIN to dbo.carrier (populated in
    Block 0).
    ============================================================================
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
        v.service AS method_name,
        'Standard' AS service_level,
        0 AS guaranteed_delivery,
        1 AS is_active,
        c.carrier_id AS integrated_carrier_id
    FROM
        billing.vesyl_bill v
        JOIN billing.carrier_bill cb ON cb.carrier_bill_id = v.carrier_bill_id
        LEFT JOIN dbo.carrier c
            ON LOWER(c.carrier_name) = LOWER(v.integrated_carrier)
    WHERE
        cb.file_id = @File_id
        AND v.service IS NOT NULL
        AND NULLIF(TRIM(v.service), '') IS NOT NULL
        AND NOT EXISTS (
            SELECT 1
            FROM dbo.shipping_method sm
            WHERE sm.method_name = v.service
                AND sm.carrier_id = @Carrier_id
                AND sm.integrated_carrier_id = c.carrier_id
        );

    SET @ShippingMethodsAdded = @@ROWCOUNT;

    /*
    ============================================================================
    Block 2: ONE-TIME SEED - Charge Types (Vesyl static charges)
    ============================================================================
    Vesyl exposes 3 shipment-level charges (no account-level service charges,
    no Unknown Charges by design decision):
      - Base Rate       (freight = 1)  <- SUM(rate)      authoritative total
      - Label Fee       (freight = 0)
      - Insurance Fee   (freight = 0)
    All category 'Other' (charge_category_id = 11).

    Seeded via VALUES clause with NOT EXISTS guard (idempotent after first run).
    ============================================================================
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
            (@Carrier_id, 'Base Rate',     1, 11),  -- Freight charge
            (@Carrier_id, 'Label Fee',     0, 11),
            (@Carrier_id, 'Insurance Fee', 0, 11)
    ) AS charge_data(carrier_id, charge_name, freight, charge_category_id)
    WHERE NOT EXISTS (
        SELECT 1
        FROM dbo.charge_types ct
        WHERE ct.charge_name = charge_data.charge_name
            AND ct.carrier_id = @Carrier_id
    );

    SELECT
        'SUCCESS' AS Status,
        @CarriersAdded AS CarriersAdded,
        @ShippingMethodsAdded AS ShippingMethodsAdded;

END TRY
BEGIN CATCH
    DECLARE @ErrorMessage NVARCHAR(4000) = ERROR_MESSAGE();
    DECLARE @ErrorLine INT = ERROR_LINE();
    DECLARE @ErrorNumber INT = ERROR_NUMBER();

    DECLARE @DetailedError NVARCHAR(4000) =
        '[Vesyl] Sync_Reference_Data.sql failed at line ' + CAST(@ErrorLine AS NVARCHAR(10)) +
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
#4  - Idempotency via NOT EXISTS with carrier_id
#8  - Returns Status, CarriersAdded, ShippingMethodsAdded
#11 - Charge types static: 3 seeded (Base Rate / Label Fee / Insurance Fee),
      all category 'Other' (11). Freight = 1 only on Base Rate.
================================================================================
*/
