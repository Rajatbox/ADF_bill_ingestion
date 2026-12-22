/*
================================================================================
eHub Integration - Validation Test Query
================================================================================
Purpose: Validates that the single 'Base Rate' per shipment in shipment_charges
         reconciles exactly against carrier_bill.total_amount.

         Because eHub emits one charge per shipment with no surcharges, this
         should be an EXACT match (difference < $0.01 for float rounding only).

Usage:   Run after Insert_Unified_tables.sql completes successfully.
         Replace @File_id with the file_id under test.
================================================================================
*/

DECLARE @Carrier_id INT = (SELECT carrier_id FROM dbo.carrier WHERE carrier_name = 'eHub');
DECLARE @File_id INT = /* <<< replace with the file_id under test >>> */ 0;

/*
================================================================================
Test 1: File Total vs Charges Total
================================================================================
Expected: SUM(shipment_charges.amount) == carrier_bill.total_amount for this file.
          eHub stores exactly one charge per shipment (Shipping Cost -> Base Rate),
          so this should be an exact match.
================================================================================
*/

WITH file_total AS (
    SELECT
        SUM(cb.total_amount) AS expected,
        SUM(cb.num_shipments) AS file_shipment_count
    FROM billing.carrier_bill cb
    WHERE cb.file_id = @File_id
      AND cb.carrier_id = @Carrier_id
),
charges_total AS (
    SELECT
        SUM(sc.amount) AS actual,
        COUNT(DISTINCT sc.tracking_number) AS charged_shipment_count,
        COUNT(sc.id) AS total_charge_records
    FROM billing.shipment_charges sc
    JOIN billing.carrier_bill cb ON cb.carrier_bill_id = sc.carrier_bill_id
    WHERE cb.file_id = @File_id
      AND cb.carrier_id = @Carrier_id
)
SELECT
    'eHub Validation: File Total vs Charges Total' AS test_name,
    f.expected AS expected_total,
    c.actual AS actual_total,
    ABS(ISNULL(f.expected, 0) - ISNULL(c.actual, 0)) AS difference,
    CASE
        WHEN ABS(ISNULL(f.expected, 0) - ISNULL(c.actual, 0)) < 0.01 THEN 'PASS'
        ELSE 'FAIL'
    END AS result,
    f.file_shipment_count AS file_shipment_count,
    c.charged_shipment_count AS charged_shipment_count,
    c.total_charge_records AS total_charge_records
FROM file_total f, charges_total c;

/*
================================================================================
Expected Results
================================================================================
- expected_total       = SUM(Shipping Cost) across all valid rows in the file
- actual_total         = SUM(Base Rate charges inserted for the file)
- difference           < 0.01
- file_shipment_count == charged_shipment_count == total_charge_records
  (one charge per shipment; no sentinel rows; no surcharges)

If FAIL, investigate:
  1. Was Insert_ELT_&_CB.sql's transaction rolled back? Check carrier_bill.
  2. Was the 'Base Rate' charge type seeded by Sync_Reference_Data.sql Block 2?
  3. Were null-tracking rows silently dropped by the aggregator filter? Compare
     num_shipments in carrier_bill to the raw CSV row count in delta_ehub_bill.
  4. Did any shipment hit the amount = 0 filter in Insert_Unified_tables.sql
     Part 2? (Should be rare — but see delta_ehub_bill for raw 0.00 rows.)
================================================================================
*/
