# Shiptrac - Additional Reference

No additional reference material supplied. Business logic for this transform was
derived from:

- `shiptrac_example_bill.csv` (sample CSV in this folder)
- USPS and UniUni transform precedents (`usps_transform/`, `uniuni_transform/`)
- `.cursor/rules/design-constraints.mdc`

Open items (if more material surfaces later):
- Confirmed unit for Length/Width/Height (currently assumed inches - no unit column).
- Whether account-level / invoice-level charges ever appear with blank Tracking Number
  (would require the `Service_charges` sentinel-join pattern, not currently applied).
- Semantics of empty columns: Pickup Location, Client, Order Status, Warehouse, Charge Type.
