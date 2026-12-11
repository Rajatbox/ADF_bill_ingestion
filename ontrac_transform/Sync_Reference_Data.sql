/*
================================================================================
Reference Data Synchronization Script
================================================================================
Note: Database name is parameterized via ADF Linked Service per environment.

ADF Pipeline Variables Required:
  INPUT:
    - @Carrier_id: INT - Carrier identifier from parent pipeline
    - @File_id:    INT - File tracking ID from parent pipeline

  OUTPUT (Query Results):
    - Status:                'SUCCESS' or 'ERROR'
    - ShippingMethodsAdded:  INT - Number of new shipping methods discovered
    - ChargeTypesAdded:      INT - Number of new charge types seeded
    - ErrorNumber:           INT (if error)
    - ErrorMessage:          NVARCHAR (if error)

Purpose: Idempotent synchronization of reference data tables:
         Block 1: Sync shipping_method table with new service codes from bills
         Block 2: Seed 31 Ontrac charge types with correct category IDs
                  (safe to rerun — only inserts new ones)

Source:   billing.ontrac_bill + carrier_bill JOIN (file_id filtered)
Targets:  dbo.shipping_method, dbo.charge_types

File-Based Filtering: Uses @File_id to process only the current file's data

Execution Order: THIRD in pipeline (after Insert_ELT_&_CB.sql completes).
================================================================================
*/

SET NOCOUNT ON;

DECLARE @ShippingMethodsAdded INT, @ChargeTypesAdded INT;

/*
================================================================================
Block 1: Synchronize Shipping Methods
================================================================================
Discovers distinct service codes from ontrac_bill and inserts any new methods
into shipping_method. Defaults: service_level='Standard', guaranteed_delivery=0,
is_active=1.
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
    @Carrier_id AS carrier_id,
    ob.service_code AS method_name,
    'Standard' AS service_level,
    0 AS guaranteed_delivery,
    1 AS is_active
FROM billing.ontrac_bill AS ob
JOIN billing.carrier_bill cb ON cb.carrier_bill_id = ob.carrier_bill_id
WHERE cb.file_id = @File_id
  AND ob.service_code IS NOT NULL
  AND NOT EXISTS (
      SELECT 1
      FROM dbo.shipping_method AS sm
      WHERE sm.method_name = ob.service_code
        AND sm.carrier_id = @Carrier_id
  );

SET @ShippingMethodsAdded = @@ROWCOUNT;

/*
================================================================================
Block 2: Seed Ontrac charge types
================================================================================
One row per charge column in ontrac_bill. Category IDs are mapped per
dbo.charge_type_category (see docs/carriers/ontrac.md for the full mapping):

  Transportation(15)         Service Charge
  Fuel(8)                    Fuel Surcharge
  Correction/Compliance(3)   Address Correction, Shipping Charge Correction
                             Audit Fee, Relabel Surcharge
  Delivery Area Surcharge(4) Delivery Area, Extended Area
  Residential Surcharge(14)  Residential Surcharge
  Additional Handling(1)     Extra Piece, Additional Handling
  Oversize/Dimensional(12)   Large Package, Over Maximum Limits
  Delivery Fees(5)           Delivery Intervention, Partner Delivery,
                             Signature Required, Adult Signature Required,
                             Weekend Surcharge
  Peak/Demand Surcharge(13)  Demand Surcharge + 3 Demand variants
  Operational Fees(10)       On Call Pickup, Scheduled Pickup
  Insurance(9)               Declared Value
  Discount(6)                Volume Rebate 1/2/3
  Billing Fees(2)            Late Fee, Missing PLD
  Adjustment(16)             Other Adjustments
  Other(11)                  Miscellaneous Charges

Freight flag (freight=1) set ONLY on Service Charge. All others freight=0.
dt=0 and markup=1 by convention for direct carriers.
================================================================================
*/
WITH new_charges (charge_name, freight, charge_category_id) AS (
    SELECT * FROM (VALUES
        ('Service Charge',                         1, 15),
        ('Fuel Surcharge',                         0,  8),
        ('Address Correction Surcharge',           0,  3),
        ('Shipping Charge Correction Audit Fee',   0,  3),
        ('Relabel Surcharge',                      0,  3),
        ('Delivery Area Surcharge',                0,  4),
        ('Extended Area Surcharge',                0,  4),
        ('Residential Surcharge',                  0, 14),
        ('Extra Piece Surcharge',                  0,  1),
        ('Additional Handling Surcharge',          0,  1),
        ('Large Package Surcharge',                0, 12),
        ('Over Maximum Limits Surcharge',          0, 12),
        ('Delivery Intervention Required',         0,  5),
        ('Partner Delivery Surcharge',             0,  5),
        ('Signature Required',                     0,  5),
        ('Adult Signature Required',               0,  5),
        ('Weekend Surcharge',                      0,  5),
        ('Demand Surcharge',                       0, 13),
        ('Demand Additional Handling Surcharge',   0, 13),
        ('Demand Large Package Surcharge',         0, 13),
        ('Demand Over Maximum Limits Surcharge',   0, 13),
        ('On Call Pickup',                         0, 10),
        ('Scheduled Pickup',                       0, 10),
        ('Declared Value',                         0,  9),
        ('Volume Rebate',                          0,  6),
        ('Volume Rebate 2',                        0,  6),
        ('Volume Rebate 3',                        0,  6),
        ('Late Fee',                               0,  2),
        ('Missing PLD',                            0,  2),
        ('Other Adjustments',                      0, 16),
        ('Miscellaneous Charges',                  0, 11)
    ) AS t(charge_name, freight, charge_category_id)
)
INSERT INTO dbo.charge_types (carrier_id, charge_name, freight, dt, charge_category_id, markup)
SELECT
    @Carrier_id,
    nc.charge_name,
    nc.freight,
    0 AS dt,
    nc.charge_category_id,
    1 AS markup
FROM new_charges AS nc
WHERE NOT EXISTS (
    SELECT 1
    FROM dbo.charge_types AS ct
    WHERE ct.carrier_id = @Carrier_id
      AND ct.charge_name = nc.charge_name
);

SET @ChargeTypesAdded = @@ROWCOUNT;

SELECT
    'SUCCESS' AS Status,
    @ShippingMethodsAdded AS ShippingMethodsAdded,
    @ChargeTypesAdded AS ChargeTypesAdded;
