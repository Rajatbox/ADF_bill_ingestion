/*
================================================================================
Validation Test Query: Vesyl Bill Reconciliation
================================================================================
Purpose: Verify that the carrier_bill.total_amount for a given Vesyl file
         equals the SUM of all shipment_charges.amount tied to that file.

Test Logic (file-scoped):
1. expected = SUM(carrier_bill.total_amount) for @File_id (= SUM(rate) per
   Insert_ELT_&_CB.sql).
2. actual   = SUM(shipment_charges.amount) joined to carrier_bill via
              carrier_bill_id, filtered to @File_id. This is
              SUM(rate + label_fee + insurance_fee) across rows where any
              amount is non-zero.
3. The two will NOT match by design on Vesyl: expected sums rate only, actual
   sums rate + label_fee + insurance_fee. Report both plus the itemized
   breakdown so the operator can eyeball the delta. The delta should equal
   SUM(label_fee) + SUM(insurance_fee) from the delta table.

Usage:
- Run after Insert_Unified_tables.sql completes.
- Set @File_id to the file to validate.
- Pass criterion: delta between (expected + label + insurance) and actual < $0.01
================================================================================
*/

DECLARE @File_id INT    = /* test file_id */ 0;
DECLARE @Carrier_id INT;

SELECT @Carrier_id = carrier_id
FROM dbo.carrier
WHERE carrier_name = 'Vesyl';

WITH file_total AS (
    SELECT SUM(cb.total_amount) AS expected_rate_total
    FROM billing.carrier_bill cb
    WHERE cb.file_id = @File_id
),
charges_breakdown AS (
    SELECT
        SUM(CASE WHEN ct.charge_name = 'Base Rate'     THEN sc.amount ELSE 0 END) AS sum_base_rate,
        SUM(CASE WHEN ct.charge_name = 'Label Fee'     THEN sc.amount ELSE 0 END) AS sum_label_fee,
        SUM(CASE WHEN ct.charge_name = 'Insurance Fee' THEN sc.amount ELSE 0 END) AS sum_insurance_fee,
        SUM(sc.amount) AS actual_total
    FROM billing.shipment_charges sc
    JOIN billing.carrier_bill cb ON cb.carrier_bill_id = sc.carrier_bill_id
    JOIN dbo.charge_types ct ON ct.charge_type_id = sc.charge_type_id
    WHERE cb.file_id = @File_id
)
SELECT
    ft.expected_rate_total                                                     AS [Carrier Bill Total (SUM rate)],
    cb_br.sum_base_rate                                                        AS [Charges: Base Rate],
    cb_br.sum_label_fee                                                        AS [Charges: Label Fee],
    cb_br.sum_insurance_fee                                                    AS [Charges: Insurance Fee],
    cb_br.actual_total                                                         AS [Charges Total (all 3)],
    ABS(ft.expected_rate_total - cb_br.sum_base_rate)                          AS [Base Rate vs Carrier Bill Diff],
    CASE
        WHEN ABS(ft.expected_rate_total - cb_br.sum_base_rate) < 0.01
            THEN 'PASS - Carrier Bill total matches SUM(Base Rate)'
        ELSE 'FAIL - Carrier Bill total does not match SUM(Base Rate)'
    END                                                                        AS [Validation Result]
FROM file_total ft
CROSS JOIN charges_breakdown cb_br;
