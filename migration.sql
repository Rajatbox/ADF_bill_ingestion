/*
================================================================================
Migration: Resilient duplicate handling for billing.shipment_charges
================================================================================
Purpose: Replace the fail-fast UQ behavior with a resilient one. True
         duplicates — same (carrier_bill_id, tracking_number, charge_type_id)
         — are routed to a quarantine table instead of blowing up the carrier
         transform batch.

         No changes to any carrier Insert_Unified_tables.sql script. An
         INSTEAD OF INSERT trigger on billing.shipment_charges intercepts
         every INSERT, splits rows into safe vs. duplicate, inserts safe
         rows into the base table, and inserts duplicate rows into the
         new quarantine table along with the colliding row's id (if any).

         Dedupe key mirrors the existing UQ exactly:
           UQ_shipment_charges_bill_tracking_charge
           = (carrier_bill_id, tracking_number, charge_type_id)

         The UQ is retained as a backstop; in practice the trigger prevents
         it from ever firing.

Objects created:
  - billing.shipment_charges_quarantine  (table)
  - billing.tr_shipment_charges_dedup    (INSTEAD OF INSERT trigger)

Idempotent: Safe to run multiple times.
================================================================================
*/

SET NOCOUNT ON;

-- ---------------------------------------------------------------------------
-- 1. Quarantine table
-- ---------------------------------------------------------------------------
IF NOT EXISTS (
    SELECT 1
    FROM sys.tables t
    JOIN sys.schemas s ON s.schema_id = t.schema_id
    WHERE s.name = 'billing' AND t.name = 'shipment_charges_quarantine'
)
BEGIN
    CREATE TABLE billing.shipment_charges_quarantine (
        id                            bigint IDENTITY(1,1) NOT NULL,
        carrier_id                    int           NOT NULL,
        carrier_bill_id               int           NOT NULL,
        tracking_number               nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
        charge_type_id                int           NOT NULL,
        amount                        decimal(18,2) NULL,
        shipment_attribute_id         bigint        NOT NULL,
        colliding_shipment_charge_id  bigint        NULL,   -- NULL when losing to another row in the same batch
        collision_type                varchar(16)   NOT NULL, -- 'existing' | 'in_batch'
        quarantined_at                datetime2 DEFAULT sysdatetime() NOT NULL,
        CONSTRAINT PK__shipment_charges_quarantine PRIMARY KEY (id)
    );

    CREATE NONCLUSTERED INDEX IX_shipment_charges_quarantine_carrier_bill
        ON billing.shipment_charges_quarantine (carrier_bill_id);

    CREATE NONCLUSTERED INDEX IX_shipment_charges_quarantine_quarantined_at
        ON billing.shipment_charges_quarantine (quarantined_at);

    PRINT 'Created table billing.shipment_charges_quarantine';
END
ELSE
BEGIN
    PRINT 'Table billing.shipment_charges_quarantine already exists — skipped';
END
GO

-- ---------------------------------------------------------------------------
-- 2. INSTEAD OF INSERT trigger
-- ---------------------------------------------------------------------------
IF OBJECT_ID('billing.tr_shipment_charges_dedup', 'TR') IS NOT NULL
    DROP TRIGGER billing.tr_shipment_charges_dedup;
GO

CREATE TRIGGER billing.tr_shipment_charges_dedup
ON billing.shipment_charges
INSTEAD OF INSERT
AS
BEGIN
    SET NOCOUNT ON;

    /*
        Split `inserted` into:
          - winners     → base table
          - in_batch    → quarantine (another row in the same INSERT already
                          claims the key; keeps the first by amount DESC)
          - existing    → quarantine (collides with a row already in the base
                          table on the UQ key)

        NULL-safety: tracking_number is nullable. SQL Server treats NULL = NULL
        for uniqueness, so we match that semantic by using INTERSECT in the
        existing-row collision check.

        We materialize the classification into a table variable BEFORE either
        INSERT runs. Re-classifying after the winners insert would re-read
        shipment_charges and misclassify the just-inserted winners as 'existing'.
    */

    DECLARE @classified TABLE (
        carrier_id            int           NOT NULL,
        carrier_bill_id       int           NOT NULL,
        tracking_number       nvarchar(255) NULL,
        charge_type_id        int           NOT NULL,
        amount                decimal(18,2) NULL,
        shipment_attribute_id bigint        NOT NULL,
        verdict               varchar(16)   NOT NULL
    );

    ;WITH ranked AS (
        SELECT
            i.carrier_id,
            i.carrier_bill_id,
            i.tracking_number,
            i.charge_type_id,
            i.amount,
            i.shipment_attribute_id,
            ROW_NUMBER() OVER (
                PARTITION BY i.carrier_bill_id, i.tracking_number, i.charge_type_id
                ORDER BY i.amount DESC
            ) AS rn
        FROM inserted i
    )
    INSERT INTO @classified (
        carrier_id, carrier_bill_id, tracking_number, charge_type_id,
        amount, shipment_attribute_id, verdict
    )
    SELECT
        r.carrier_id,
        r.carrier_bill_id,
        r.tracking_number,
        r.charge_type_id,
        r.amount,
        r.shipment_attribute_id,
        CASE
            WHEN r.rn > 1 THEN 'in_batch'
            WHEN EXISTS (
                SELECT r.carrier_bill_id, r.tracking_number, r.charge_type_id
                INTERSECT
                SELECT sc.carrier_bill_id, sc.tracking_number, sc.charge_type_id
                FROM billing.shipment_charges sc
                WHERE sc.carrier_bill_id = r.carrier_bill_id
                  AND sc.charge_type_id  = r.charge_type_id
            ) THEN 'existing'
            ELSE 'winner'
        END AS verdict
    FROM ranked r;

    -- Safe rows → base table
    INSERT INTO billing.shipment_charges (
        carrier_id,
        carrier_bill_id,
        tracking_number,
        charge_type_id,
        amount,
        shipment_attribute_id
    )
    SELECT
        carrier_id,
        carrier_bill_id,
        tracking_number,
        charge_type_id,
        amount,
        shipment_attribute_id
    FROM @classified
    WHERE verdict = 'winner';

    -- Duplicates → quarantine (resolve colliding_shipment_charge_id for 'existing')
    INSERT INTO billing.shipment_charges_quarantine (
        carrier_id,
        carrier_bill_id,
        tracking_number,
        charge_type_id,
        amount,
        shipment_attribute_id,
        colliding_shipment_charge_id,
        collision_type
    )
    SELECT
        c.carrier_id,
        c.carrier_bill_id,
        c.tracking_number,
        c.charge_type_id,
        c.amount,
        c.shipment_attribute_id,
        sc.id,             -- NULL for 'in_batch' (the LEFT JOIN won't match)
        c.verdict
    FROM @classified c
    LEFT JOIN billing.shipment_charges sc
        ON c.verdict = 'existing'
       AND sc.carrier_bill_id = c.carrier_bill_id
       AND sc.charge_type_id  = c.charge_type_id
       AND EXISTS (
            SELECT sc.tracking_number
            INTERSECT
            SELECT c.tracking_number
       )
    WHERE c.verdict IN ('in_batch', 'existing');
END
GO

PRINT 'Created trigger billing.tr_shipment_charges_dedup';
GO
