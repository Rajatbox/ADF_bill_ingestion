/*
================================================================================
Database Schema Definition
================================================================================
Note: Database name is omitted - will be parameterized via ADF Linked Service
      per environment (DEV/UAT/PROD). Use only schema.table format.
================================================================================
*/

/*
================================================================================
Delta Tables
================================================================================
*/

CREATE TABLE billing.delta_fedex_bill ( -- rename to delta_fedex_bill
	[Consolidated Account Number] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Bill to Account Number] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Invoice Date] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Invoice Number] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Store ID] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Original Amount Due] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Current Balance] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	Payor varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Ground Tracking ID Prefix] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Express or Ground Tracking ID] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Transportation Charge Amount] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Net Charge Amount] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Service Type] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Ground Service] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Shipment Date] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[POD Delivery Date] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[POD Delivery Time] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[POD Service Area Code] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[POD Signature Description] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Actual Weight Amount] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Actual Weight Units] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Rated Weight Amount] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Rated Weight Units] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Number of Pieces] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Bundle Number] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Meter Number] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	TDMasterTrackingID varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Service Packaging] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Dim Length] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Dim Width] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Dim Height] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Dim Divisor] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Dim Unit] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Recipient Name] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Recipient Company] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Recipient Address Line 1] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Recipient Address Line 2] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Recipient City] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Recipient State] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Recipient Zip Code] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Recipient Country/Territory] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Shipper Company] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Shipper Name] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Shipper Address Line 1] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Shipper Address Line 2] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Shipper City] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Shipper State] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Shipper Zip Code] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Shipper Country/Territory] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Original Customer Reference] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Original Ref#2] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Original Ref#3/PO Number] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Original Department Reference Description] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Updated Customer Reference] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Updated Ref#2] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Updated Ref#3/PO Number] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Updated Department Reference Description] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[RMA#] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Original Recipient Address Line 1] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Original Recipient Address Line 2] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Original Recipient City] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Original Recipient State] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Original Recipient Zip Code] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Original Recipient Country/Territory] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Zone Code] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Cost Allocation] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Alternate Address Line 1] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Alternate Address Line 2] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Alternate City] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Alternate State Province] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Alternate Zip Code] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Alternate Country/Territory Code] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[CrossRefTrackingID Prefix] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	CrossRefTrackingID varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Entry Date] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Entry Number] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Customs Value] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Customs Value Currency Code] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Declared Value] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Declared Value Currency Code] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Commodity Description] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Commodity Country/Territory Code] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Commodity Description_1] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Commodity Country/Territory Code_1] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Commodity Description_2] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Commodity Country/Territory Code_2] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Commodity Description_3] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Commodity Country/Territory Code_3] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Currency Conversion Date] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Currency Conversion Rate] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Multiweight Number] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Multiweight Total Multiweight Units] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Multiweight Total Multiweight Weight] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Multiweight Total Shipment Charge Amount] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Multiweight Total Shipment Weight] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Ground Tracking ID Address Correction Discount Charge Amount] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Ground Tracking ID Address Correction Gross Charge Amount] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Rated Method] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Sort Hub] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Estimated Weight] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Estimated Weight Unit] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Postal Class] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Process Category] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Package Size] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Delivery Confirmation] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tendered Date] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[MPS Package ID] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_1] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_1] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_2] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_2] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_3] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_3] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_4] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_4] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_5] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_5] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_6] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_6] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_7] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_7] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_8] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_8] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_9] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_9] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_10] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_10] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_11] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_11] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_12] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_12] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_13] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_13] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_14] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_14] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_15] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_15] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_16] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_16] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_17] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_17] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_18] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_18] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_19] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_19] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_20] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_20] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_21] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_21] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_22] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_22] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_23] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_23] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_24] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_24] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_25] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_25] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_26] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_26] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_27] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_27] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_28] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_28] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_29] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_29] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_30] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_30] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_31] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_31] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_32] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_32] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_33] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_33] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_34] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_34] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_35] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_35] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_36] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_36] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_37] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_37] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_38] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_38] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_39] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_39] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_40] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_40] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_41] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_41] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_42] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_42] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_43] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_43] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_44] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_44] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_45] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_45] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_46] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_46] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_47] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_47] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_48] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_48] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_49] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_49] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Description_50] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_50] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Shipment Notes] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL
);

-- EASYPOST DELTA TABLE
CREATE TABLE billing.delta_easypost_bill (
	[created_at] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[id] varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[tracking_code] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[status] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[from_city] varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[from_state] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[from_zip] varchar(20) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[to_name] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[to_company] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[to_phone] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[to_email] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[to_street1] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[to_street2] varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[to_city] varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[to_state] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[to_zip] varchar(20) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[to_country] varchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[length] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[width] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[height] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[weight] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[predefined_package] varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[postage_label_created_at] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[service] varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[carrier] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[rate] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[refund_status] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[label_fee] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[postage_fee] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[insurance_fee] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[carbon_offset_fee] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[usps_zone] varchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[carrier_account_id] varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL
);

-- VESYL DELTA TABLE (aggregator — Vesyl runs on EasyPost platform, superset of delta_easypost_bill)
CREATE TABLE billing.delta_vesyl_bill (
    [created_at]               varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [id]                       varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- shp_* shipment id
    [tracking_code]            varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [status]                   varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [from_address_id]          varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [from_name]                varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [from_company]             varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [from_street1]             varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [from_street2]             varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [from_city]                varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [from_state]               varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [from_zip]                 varchar(20)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [from_country]             varchar(10)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [from_residential]         varchar(10)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_address_id]            varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_name]                  varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_company]               varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_street1]               varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_street2]               varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_city]                  varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_state]                 varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_zip]                   varchar(20)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_country]               varchar(10)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_residential]           varchar(10)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_email]                 varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [to_phone]                 varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [usps_zone]                varchar(10)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [parcel_id]                varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [length]                   varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- IN (assumed, no UOM column)
    [width]                    varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- IN (assumed)
    [height]                   varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- IN (assumed)
    [weight]                   varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- OZ (assumed, no UOM column)
    [billing_weight]           varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- "2 LB" / "4 OZ" string, mostly OSMWorldwide; ignored by transform
    [predefined_package]       varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [postage_label_created_at] varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [rate_id]                  varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [service]                  varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [carrier]                  varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- sub-carrier: USPS, OSMWorldwide, ParcelSelectLightweight, ...
    [rate]                     varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- plain decimal, authoritative total
    [insured_value]            varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [is_return]                varchar(10)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [refund_status]            varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [reference]                varchar(500) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [reporting_field]          varchar(500) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [print_custom_1]           varchar(500) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [print_custom_2]           varchar(500) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [label_request_source]     varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [items_total_quantity]     varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [in_transit_days]          varchar(10)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [label_fee]                varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- "$0.00 " format; strip $ + TRIM before CAST
    [postage_fee]              varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- "$X.YY " format; strip $ + TRIM before CAST
    [insurance_fee]            varchar(50)  COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- "$X.YY " format; strip $ + TRIM before CAST
    [options]                  varchar(500) COLLATE SQL_Latin1_General_CP1_CI_AS NULL   -- JSON blob, not used by transform
);

-- UPS DELTA TABLE
CREATE TABLE billing.delta_ups_bill (
    [Version] VARCHAR(50) NULL,
    [Recipient Number] VARCHAR(50) NULL,
    [Account Number] VARCHAR(50) NULL,
    [Account Country] VARCHAR(50) NULL,
    [Invoice Date] VARCHAR(50) NULL,
    [Invoice Number] VARCHAR(50) NULL,
    [Invoice Type Code] VARCHAR(50) NULL,
    [Invoice Type Detail Code] VARCHAR(50) NULL,
    [Account Tax ID] VARCHAR(50) NULL,
    [Invoice Currency Code] VARCHAR(50) NULL,
    [Invoice Amount] VARCHAR(50) NULL,
    [Transaction Date] VARCHAR(50) NULL,
    [Pickup Record Number] VARCHAR(50) NULL,
    [Lead Shipment Number] VARCHAR(50) NULL,
    [World Ease Number] VARCHAR(50) NULL,
    [Shipment Reference Number 1] VARCHAR(500) NULL,
    [Shipment Reference Number 2] VARCHAR(500) NULL,
    [Bill Option Code] VARCHAR(50) NULL,
    [Package Quantity] VARCHAR(50) NULL,
    [Oversize Quantity] VARCHAR(50) NULL,
    [Tracking Number] VARCHAR(255) NULL,
    [Package Reference Number 1] VARCHAR(500) NULL,
    [Package Reference Number 2] VARCHAR(500) NULL,
    [Package Reference Number 3] VARCHAR(500) NULL,
    [Package Reference Number 4] VARCHAR(500) NULL,
    [Package Reference Number 5] VARCHAR(500) NULL,
    [Entered Weight] VARCHAR(50) NULL,
    [Entered Weight Unit of Measure] VARCHAR(50) NULL,
    [Billed Weight] VARCHAR(50) NULL,
    [Billed Weight Unit of Measure] VARCHAR(50) NULL,
    [Container Type] VARCHAR(50) NULL,
    [Billed Weight Type] VARCHAR(50) NULL,
    [Package Dimensions] VARCHAR(100) NULL,
    [Zone] VARCHAR(50) NULL,
    [Charge Category Code] VARCHAR(50) NULL,
    [Charge Category Detail Code] VARCHAR(50) NULL,
    [Charge Source] VARCHAR(50) NULL,
    [Type Code 1] VARCHAR(50) NULL,
    [Type Detail Code 1] VARCHAR(50) NULL,
    [Type Detail Value 1] VARCHAR(50) NULL,
    [Type Code 2] VARCHAR(50) NULL,
    [Type Detail Code 2] VARCHAR(50) NULL,
    [Type Detail Value 2] VARCHAR(50) NULL,
    [Charge Classification Code] VARCHAR(50) NULL,
    [Charge Description Code] VARCHAR(50) NULL,
    [Charge Description] VARCHAR(255) NULL,
    [Charged Unit Quantity] VARCHAR(50) NULL,
    [Basis Currency Code] VARCHAR(50) NULL,
    [Basis Value] VARCHAR(50) NULL,
    [Tax Indicator] VARCHAR(50) NULL,
    [Transaction Currency Code] VARCHAR(50) NULL,
    [Incentive Amount] VARCHAR(50) NULL,
    [Net Amount] VARCHAR(50) NULL,
    [Miscellaneous Currency Code] VARCHAR(50) NULL,
    [Miscellaneous Incentive Amount] VARCHAR(50) NULL,
    [Miscellaneous Net Amount] VARCHAR(50) NULL,
    [Alternate Invoicing Currency Code] VARCHAR(50) NULL,
    [Alternate Invoice Amount] VARCHAR(50) NULL,
    [Invoice Exchange Rate] VARCHAR(50) NULL,
    [Tax Variance Amount] VARCHAR(50) NULL,
    [Currency Variance Amount] VARCHAR(50) NULL,
    [Invoice Level Charge] VARCHAR(50) NULL,
    [Invoice Due Date] VARCHAR(50) NULL,
    [Alternate Invoice Number] VARCHAR(50) NULL,
    [Store Number] VARCHAR(50) NULL,
    [Customer Reference Number] VARCHAR(500) NULL,
    [Sender Name] VARCHAR(255) NULL,
    [Sender Company Name] VARCHAR(255) NULL,
    [Sender Address Line 1] VARCHAR(255) NULL,
    [Sender Address Line 2] VARCHAR(255) NULL,
    [Sender City] VARCHAR(100) NULL,
    [Sender State] VARCHAR(50) NULL,
    [Sender Postal] VARCHAR(100) NULL,
    [Sender Country] VARCHAR(50) NULL,
    [Receiver Name] VARCHAR(255) NULL,
    [Receiver Company Name] VARCHAR(255) NULL,
    [Receiver Address Line 1] VARCHAR(255) NULL,
    [Receiver Address Line 2] VARCHAR(255) NULL,
    [Receiver City] VARCHAR(100) NULL,
    [Receiver State] VARCHAR(50) NULL,
    [Receiver Postal] VARCHAR(100) NULL,
    [Receiver Country] VARCHAR(50) NULL,
    [Third Party Name] VARCHAR(255) NULL,
    [Third Party Company Name] VARCHAR(255) NULL,
    [Third Party Address Line 1] VARCHAR(255) NULL,
    [Third Party Address Line 2] VARCHAR(255) NULL,
    [Third Party City] VARCHAR(100) NULL,
    [Third Party State] VARCHAR(50) NULL,
    [Third Party Postal] VARCHAR(100) NULL,
    [Third Party Country] VARCHAR(50) NULL,
    [Sold To Name] VARCHAR(255) NULL,
    [Sold To Company Name] VARCHAR(255) NULL,
    [Sold To Address Line 1] VARCHAR(255) NULL,
    [Sold To Address Line 2] VARCHAR(255) NULL,
    [Sold To City] VARCHAR(100) NULL,
    [Sold To State] VARCHAR(50) NULL,
    [Sold To Postal] VARCHAR(100) NULL,
    [Sold To Country] VARCHAR(50) NULL,
    [Miscellaneous Address Qual 1] VARCHAR(50) NULL,
    [Miscellaneous Address 1 Name] VARCHAR(255) NULL,
    [Miscellaneous Address 1 Company Name] VARCHAR(255) NULL,
    [Miscellaneous Address 1 Address Line 1] VARCHAR(255) NULL,
    [Miscellaneous Address 1 Address Line 2] VARCHAR(255) NULL,
    [Miscellaneous Address 1 City] VARCHAR(100) NULL,
    [Miscellaneous Address 1 State] VARCHAR(50) NULL,
    [Miscellaneous Address 1 Postal] VARCHAR(100) NULL,
    [Miscellaneous Address 1 Country] VARCHAR(50) NULL,
    [Miscellaneous Address Qual 2] VARCHAR(50) NULL,
    [Miscellaneous Address 2 Name] VARCHAR(255) NULL,
    [Miscellaneous Address 2 Company Name] VARCHAR(255) NULL,
    [Miscellaneous Address 2 Address Line 1] VARCHAR(255) NULL,
    [Miscellaneous Address 2 Address Line 2] VARCHAR(255) NULL,
    [Miscellaneous Address 2 City] VARCHAR(100) NULL,
    [Miscellaneous Address 2 State] VARCHAR(50) NULL,
    [Miscellaneous Address 2 Postal] VARCHAR(100) NULL,
    [Miscellaneous Address 2 Country] VARCHAR(50) NULL,
    [Shipment Date] VARCHAR(50) NULL,
    [Shipment Export Date] VARCHAR(50) NULL,
    [Shipment Import Date] VARCHAR(50) NULL,
    [Entry Date] VARCHAR(50) NULL,
    [Direct Shipment Date] VARCHAR(50) NULL,
    [Shipment Delivery Date] VARCHAR(50) NULL,
    [Shipment Release Date] VARCHAR(50) NULL,
    [Cycle Date] VARCHAR(50) NULL,
    [EFT Date] VARCHAR(50) NULL,
    [Validation Date] VARCHAR(50) NULL,
    [Entry Port] VARCHAR(100) NULL,
    [Entry Number] VARCHAR(100) NULL,
    [Export Place] VARCHAR(100) NULL,
    [Shipment Value Amount] VARCHAR(50) NULL,
    [Shipment Description] VARCHAR(500) NULL,
    [Entered Currency Code] VARCHAR(50) NULL,
    [Customs Number] VARCHAR(100) NULL,
    [Exchange Rate] VARCHAR(50) NULL,
    [Master Air Waybill Number] VARCHAR(100) NULL,
    [EPU] VARCHAR(100) NULL,
    [Entry Type] VARCHAR(50) NULL,
    [CPC Code] VARCHAR(50) NULL,
    [Line Item Number] VARCHAR(50) NULL,
    [Goods Description] VARCHAR(500) NULL,
    [Entered Value] VARCHAR(50) NULL,
    [Duty Amount] VARCHAR(50) NULL,
    [Weight] VARCHAR(50) NULL,
    [Unit of Measure] VARCHAR(50) NULL,
    [Item Quantity] VARCHAR(50) NULL,
    [Item Quantity Unit of Measure] VARCHAR(50) NULL,
    [Import Tax ID] VARCHAR(100) NULL,
    [Declaration Number] VARCHAR(100) NULL,
    [Carrier Name] VARCHAR(255) NULL,
    [CCCD Number] VARCHAR(100) NULL,
    [Cycle Number] VARCHAR(100) NULL,
    [Foreign Trade Reference Number] VARCHAR(100) NULL,
    [Job Number] VARCHAR(100) NULL,
    [Transport Mode] VARCHAR(50) NULL,
    [Tax Type] VARCHAR(50) NULL,
    [Tariff Code] VARCHAR(100) NULL,
    [Tariff Rate] VARCHAR(50) NULL,
    [Tariff Treatment Number] VARCHAR(100) NULL,
    [Contact Name] VARCHAR(255) NULL,
    [Class Number] VARCHAR(50) NULL,
    [Document Type] VARCHAR(50) NULL,
    [Office Number] VARCHAR(100) NULL,
    [Document Number] VARCHAR(100) NULL,
    [Duty Value] VARCHAR(50) NULL,
    [Total Value for Duty] VARCHAR(50) NULL,
    [Excise Tax Amount] VARCHAR(50) NULL,
    [Excise Tax Rate] VARCHAR(50) NULL,
    [GST Amount] VARCHAR(50) NULL,
    [GST Rate] VARCHAR(50) NULL,
    [Order In Council] VARCHAR(100) NULL,
    [Origin Country] VARCHAR(50) NULL,
    [SIMA Access] VARCHAR(50) NULL,
    [Tax Value] VARCHAR(50) NULL,
    [Total Customs Amount] VARCHAR(50) NULL,
    [Miscellaneous Line 1] VARCHAR(500) NULL,
    [Miscellaneous Line 2] VARCHAR(500) NULL,
    [Miscellaneous Line 3] VARCHAR(500) NULL,
    [Miscellaneous Line 4] VARCHAR(500) NULL,
    [Miscellaneous Line 5] VARCHAR(500) NULL,
    [Payor Role Code] VARCHAR(50) NULL,
    [Miscellaneous Line 7] VARCHAR(500) NULL,
    [Miscellaneous Line 8] VARCHAR(500) NULL,
    [Miscellaneous Line 9] VARCHAR(500) NULL,
    [Miscellaneous Line 10] VARCHAR(500) NULL,
    [Miscellaneous Line 11] VARCHAR(500) NULL,
    [Duty Rate] VARCHAR(50) NULL,
    [VAT Basis Amount] VARCHAR(50) NULL,
    [VAT Amount] VARCHAR(50) NULL,
    [VAT Rate] VARCHAR(50) NULL,
    [Other Basis Amount] VARCHAR(50) NULL,
    [Other Amount] VARCHAR(50) NULL,
    [Other Rate] VARCHAR(50) NULL,
    [Other Customs Number Indicator] VARCHAR(50) NULL,
    [Other Customs Number] VARCHAR(100) NULL,
    [Customs Office Name] VARCHAR(255) NULL,
    [Package Dimension Unit Of Measure] VARCHAR(50) NULL,
    [Original Shipment Package Quantity] VARCHAR(50) NULL,
    [Place Holder 24] VARCHAR(50) NULL,
    [Place Holder 25] VARCHAR(50) NULL,
    [Place Holder 26] VARCHAR(50) NULL,
    [Place Holder 27] VARCHAR(50) NULL,
    [Place Holder 28] VARCHAR(50) NULL,
    [Place Holder 29] VARCHAR(50) NULL,
    [Place Holder 30] VARCHAR(50) NULL,
    [Place Holder 31] VARCHAR(50) NULL,
    [BOL # 1] VARCHAR(100) NULL,
    [BOL # 2] VARCHAR(100) NULL,
    [BOL # 3] VARCHAR(100) NULL,
    [BOL # 4] VARCHAR(100) NULL,
    [BOL # 5] VARCHAR(100) NULL,
    [PO # 1] VARCHAR(100) NULL,
    [PO # 2] VARCHAR(100) NULL,
    [PO # 3] VARCHAR(100) NULL,
    [PO # 4] VARCHAR(100) NULL,
    [PO # 5] VARCHAR(100) NULL,
    [PO # 6] VARCHAR(100) NULL,
    [PO # 7] VARCHAR(100) NULL,
    [PO # 8] VARCHAR(100) NULL,
    [PO # 9] VARCHAR(100) NULL,
    [PO # 10] VARCHAR(100) NULL,
    [NMFC] VARCHAR(100) NULL,
    [Detail Class] VARCHAR(50) NULL,
    [Freight Sequence Number] VARCHAR(50) NULL,
    [Declared Freight Class] VARCHAR(50) NULL,
    [Place Holder 34] VARCHAR(50) NULL,
    [Place Holder 35] VARCHAR(50) NULL,
    [Place Holder 36] VARCHAR(50) NULL,
    [Place Holder 37] VARCHAR(50) NULL,
    [Place Holder 38] VARCHAR(50) NULL,
    [Place Holder 39] VARCHAR(50) NULL,
    [Place Holder 40] VARCHAR(50) NULL,
    [Place Holder 41] VARCHAR(50) NULL,
    [Place Holder 42] VARCHAR(50) NULL,
    [Place Holder 43] VARCHAR(50) NULL,
    [Place Holder 44] VARCHAR(50) NULL,
    [Place Holder 45] VARCHAR(50) NULL,
    [Place Holder 46] VARCHAR(50) NULL,
    [Place Holder 47] VARCHAR(50) NULL,
    [Place Holder 48] VARCHAR(50) NULL,
    [Place Holder 49] VARCHAR(50) NULL,
    [Place Holder 50] VARCHAR(50) NULL,
    [Place Holder 51] VARCHAR(50) NULL,
    [Place Holder 52] VARCHAR(50) NULL,
    [Place Holder 53] VARCHAR(50) NULL
);

-- DHL DELTA TABLE
-- Headerless CSV: 79 columns. Names follow additional_reference.md exactly.
-- Named columns use the documented name; unnamed columns use Prop_N (N = column number).
-- ADF Prop (0-indexed) shown in comments for ADF column mapping configuration.
CREATE TABLE billing.delta_dhl_bill (
	record_type_2 varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                           -- Col 1  (ADF: Prop_0):  Record Type (always DTL)
	sold_to varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                 -- Col 2  (ADF: Prop_1):  SoldTo Number
	inventory_positioner varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                    -- Col 3  (ADF: Prop_2):  Inventory Positioner
	bol_number varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                              -- Col 4  (ADF: Prop_3):  Bill of Lading Number
	Prop_5 varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                  -- Col 5  (ADF: Prop_4):  Null field
	billing_ref1 varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                           -- Col 6  (ADF: Prop_5):  Billing Reference 1 (Domestic)
	processing_facility varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                     -- Col 7  (ADF: Prop_6):  Processing Facility
	pickup_from varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                             -- Col 8  (ADF: Prop_7):  Pickup Account Number
	pickup_date varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                             -- Col 9  (ADF: Prop_8):  Pickup Date (YYYYMMDD)
	pickup_time varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                             -- Col 10 (ADF: Prop_9):  Pickup Time (HHMMSS)
	internal_tracking varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                       -- Col 11 (ADF: Prop_10): Internal Tracking Number
	customer_confirm varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                       -- Col 12 (ADF: Prop_11): Customer Confirmation Number
	delivery_confirm varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                       -- Col 13 (ADF: Prop_12): Delivery Confirmation Number
	Prop_14 varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                 -- Col 14 (ADF: Prop_13): Null field
	recipient_address1 varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                     -- Col 15 (ADF: Prop_14): Recipient Address Line 1
	recipient_address2 varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                     -- Col 16 (ADF: Prop_15): Recipient Address Line 2
	recipient_city varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                         -- Col 17 (ADF: Prop_16): Recipient City
	recipient_state varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                         -- Col 18 (ADF: Prop_17): Recipient State
	recipient_zip varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                           -- Col 19 (ADF: Prop_18): Recipient ZIP
	recipient_country varchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                       -- Col 20 (ADF: Prop_19): Recipient Country
	material_or_vas_num varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                     -- Col 21 (ADF: Prop_20): Material/VAS Number
	material_or_vas_desc varchar(350) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                   -- Col 22 (ADF: Prop_21): Material/VAS Description
	actual_weight varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                           -- Col 23 (ADF: Prop_22): Actual Weight
	uom_actual_weight varchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                       -- Col 24 (ADF: Prop_23): UOM Actual Weight
	billing_weight varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                          -- Col 25 (ADF: Prop_24): Billing Weight
	uom_billing_weight varchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                      -- Col 26 (ADF: Prop_25): UOM Billing Weight
	quantity varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                -- Col 27 (ADF: Prop_26): Quantity
	uom_quantity varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                            -- Col 28 (ADF: Prop_27): UOM Quantity
	pricing_zone varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                            -- Col 29 (ADF: Prop_28): Pricing Zone
	charge varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                  -- Col 30 (ADF: Prop_29): Base Charge
	billing_ref2_or_cust_ref1 varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,               -- Col 31 (ADF: Prop_30): Billing Ref2 / Cust Ref1
	cust_reference2 varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                         -- Col 32 (ADF: Prop_31): Customer Reference 2
	workshare_dropoff varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                       -- Col 33 (ADF: Prop_32): Workshare - Dropoff
	workshare_sort varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                          -- Col 34 (ADF: Prop_33): Workshare - Sort
	workshare_stamp varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                         -- Col 35 (ADF: Prop_34): Workshare - Stamp
	workshare_machine varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                       -- Col 36 (ADF: Prop_35): Workshare - Machine
	workshare_manifest varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                      -- Col 37 (ADF: Prop_36): Workshare - Manifest
	workshare_bpm varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                           -- Col 38 (ADF: Prop_37): Workshare - BPM
	workshare_future_use_1 varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                  -- Col 39 (ADF: Prop_38): Reserved for future use
	workshare_future_use_2 varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                  -- Col 40 (ADF: Prop_39): Reserved for future use
	workshare_future_use_3 varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                  -- Col 41 (ADF: Prop_40): Reserved for future use
	surcharge_content_endorse varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,               -- Col 42 (ADF: Prop_41): Content Endorsement
	surcharge_unassignable_add varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,              -- Col 43 (ADF: Prop_42): Unassignable Address
	surcharge_special_handling varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,              -- Col 44 (ADF: Prop_43): Special Handling
	surcharge_late_arrival varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                  -- Col 45 (ADF: Prop_44): Late Arrival
	surcharge_usps_qualif varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                   -- Col 46 (ADF: Prop_45): USPS Qualification
	surcharge_client_srd varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                    -- Col 47 (ADF: Prop_46): Client SRD
	surcharge_nqd varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                           -- Col 48 (ADF: Prop_47): Non-Qualified Dimension
	returned_mail_unassignable varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,              -- Col 49 (ADF: Prop_48): Returned Mail - Unassignable
	returned_mail_unprocessable varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,             -- Col 50 (ADF: Prop_49): Returned Mail - Unprocessable
	returned_mail_recall varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                    -- Col 51 (ADF: Prop_50): Returned Mail - Recall
	returned_mail_duplicate varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                 -- Col 52 (ADF: Prop_51): Returned Mail - Duplicate
	returned_mail_cont_assur varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                -- Col 53 (ADF: Prop_52): Returned Mail - Content Assurance
	returned_mail_move_update varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,               -- Col 54 (ADF: Prop_53): Returned Mail - Move Update
	gst_tax varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                 -- Col 55 (ADF: Prop_54): GST Tax
	hst_tax varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                 -- Col 56 (ADF: Prop_55): HST Tax
	pst_tax varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                 -- Col 57 (ADF: Prop_56): PST Tax
	vat_tax varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                 -- Col 58 (ADF: Prop_57): VAT Tax
	duties varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                  -- Col 59 (ADF: Prop_58): Duties
	other_tax varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                               -- Col 60 (ADF: Prop_59): Other Tax
	returned_mail_paper_invoice varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,             -- Col 61 (ADF: Prop_60): Returned Mail - Paper Invoice
	returned_mail_screening varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                 -- Col 62 (ADF: Prop_61): Returned Mail - Screening
	returned_mail_non_auto_flats varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,            -- Col 63 (ADF: Prop_62): Returned Mail - Non-Auto Flats
	xb_customs_surcharge varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                    -- Col 64 (ADF: Prop_63): Cross-Border Customs Surcharge
	surcharge_fuel varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                          -- Col 65 (ADF: Prop_64): Fuel Surcharge
	min_pickup_charge varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                       -- Col 66 (ADF: Prop_65): Minimum Pickup Charge
	overlabeled_value varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                      -- Col 67 (ADF: Prop_66): Original Tracking (Overlabel)
	dim_weight varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                              -- Col 68 (ADF: Prop_67): Dimensional Weight
	uom_dim_weight varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                          -- Col 69 (ADF: Prop_68): UOM Dimensional Weight
	dim_length varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                              -- Col 70 (ADF: Prop_69): Package Length
	dim_width varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                               -- Col 71 (ADF: Prop_70): Package Width
	dim_height varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                              -- Col 72 (ADF: Prop_71): Package Height
	uom_dims varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                -- Col 73 (ADF: Prop_72): UOM Dimensions
	peak_surcharge varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                          -- Col 74 (ADF: Prop_73): Peak Surcharge
	broker_fee varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                              -- Col 75 (ADF: Prop_74): Broker Fee
	extra_length_surcharge varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                  -- Col 76 (ADF: Prop_75): Extra Length Surcharge
	extra_volume_surcharge varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                  -- Col 77 (ADF: Prop_76): Extra Volume Surcharge
	delivery_area_surcharge varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                 -- Col 78 (ADF: Prop_77): Delivery Area Surcharge (DAS)
	dangerous_goods_charge varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                  -- Col 79 (ADF: Prop_78): Dangerous Goods Charge
	-- ADF-appended columns from HDR row:
	invoice_number varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	invoice_date varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL
);

--ELITEWORKS DELTA TABLE
CREATE TABLE billing.delta_eliteworks_bill (
    time_utc VARCHAR(50) NULL,
    shipment_id VARCHAR(255) NULL,
    user_account VARCHAR(255) NULL,
    tracking_number VARCHAR(255) NULL,
    [status] VARCHAR(50) NULL,
    carrier VARCHAR(50) NULL,
    service VARCHAR(255) NULL,
    reference VARCHAR(255) NULL,
    shipment_weight_oz VARCHAR(50) NULL,
    shipment_dryice_weight_oz VARCHAR(50) NULL,
    package_type VARCHAR(50) NULL,
    package_length_in VARCHAR(50) NULL,
    package_width_in VARCHAR(50) NULL,
    package_height_in VARCHAR(50) NULL,
    from_name VARCHAR(255) NULL,
    from_company VARCHAR(255) NULL,
    from_street VARCHAR(255) NULL,
    from_apt_suite VARCHAR(50) NULL,
    from_city VARCHAR(100) NULL,
    from_state VARCHAR(50) NULL,
    from_postal VARCHAR(50) NULL,
    from_country VARCHAR(10) NULL,
    to_name VARCHAR(255) NULL,
    to_company VARCHAR(255) NULL,
    to_street VARCHAR(255) NULL,
    to_apt_suite VARCHAR(50) NULL,
    to_city VARCHAR(100) NULL,
    to_state VARCHAR(50) NULL,
    to_postal VARCHAR(50) NULL,
    to_country VARCHAR(10) NULL,
    first_scan VARCHAR(50) NULL,
    delivered VARCHAR(50) NULL,
    delivered_days VARCHAR(50) NULL,
    delivered_business_days VARCHAR(50) NULL,
    [zone] VARCHAR(50) NULL,
    charged VARCHAR(50) NULL,
    store_markup VARCHAR(50) NULL,
    platform_charged_with_corrections VARCHAR(50) NULL,
    commercial VARCHAR(50) NULL,
    order_reference VARCHAR(255) NULL,
    order_date VARCHAR(50) NULL
);

-- EHUB DELTA TABLE (aggregator — eHub manifest export, downstream carrier named in [Carrier] column)
CREATE TABLE billing.delta_ehub_bill (
    [Account Reference]               VARCHAR(100) NULL,  -- e.g. "DIME" (tenant-level, carried to carrier_bill.account_number)
    [Sender Company]                  VARCHAR(255) NULL,
    [Sender Name]                     VARCHAR(255) NULL,
    [Sender Address1]                 VARCHAR(255) NULL,
    [Sender Address2]                 VARCHAR(255) NULL,
    [Sender City]                     VARCHAR(100) NULL,
    [Sender State]                    VARCHAR(50)  NULL,
    [Sender Postal Code]              VARCHAR(50)  NULL,
    [Sender Country]                  VARCHAR(10)  NULL,
    [Recipient Company]               VARCHAR(255) NULL,
    [Recipient Name]                  VARCHAR(255) NULL,
    [Recipient Address1]              VARCHAR(255) NULL,
    [Recipient Address2]              VARCHAR(255) NULL,
    [Recipient City]                  VARCHAR(100) NULL,
    [Recipient State]                 VARCHAR(50)  NULL,
    [Recipient Postal Code]           VARCHAR(50)  NULL,
    [Recipient Country]               VARCHAR(10)  NULL,
    [Status]                          VARCHAR(50)  NULL,
    [Created at]                      VARCHAR(50)  NULL,
    [Ship date]                       VARCHAR(50)  NULL,
    [Delivery date]                   VARCHAR(50)  NULL,
    [Carrier]                         VARCHAR(100) NULL,  -- downstream carrier (UniUni in Oct-26 sample)
    [Service]                         VARCHAR(255) NULL,
    [Tracking Number]                 VARCHAR(255) NULL,
    [Order Number]                    VARCHAR(255) NULL,
    [Parcel Weight]                   VARCHAR(50)  NULL,  -- LBS (assumed, no UOM column)
    [Parcel Length]                   VARCHAR(50)  NULL,  -- IN (assumed)
    [Parcel Width]                    VARCHAR(50)  NULL,  -- IN (assumed)
    [Parcel Height]                   VARCHAR(50)  NULL,  -- IN (assumed)
    [Label Text1]                     VARCHAR(255) NULL,
    [Label Text2]                     VARCHAR(255) NULL,
    [Shipping Cost]                   VARCHAR(50)  NULL,  -- the only charge; becomes Base Rate
    [Meter Cost]                      VARCHAR(50)  NULL,  -- 100% duplicate of Shipping Cost in sample; kept for audit, DROPPED downstream
    [Package Type]                    VARCHAR(50)  NULL,
    [Price Group]                     VARCHAR(50)  NULL,  -- maps to destination_zone
    [Last Tracking Event Code]        VARCHAR(50)  NULL,  -- EH_DELIVERED, EH_TRANSIT, EH_RETURNED, EH_MANIFSTED, EH_OUT_DLVRY, EH_UNKNOWN
    [Last Tracking Event Description] VARCHAR(500) NULL
);

-- FLAVORCLOUD DELTA TABLE
CREATE TABLE billing.delta_flavorcloud_bill (
    [Invoice Number] VARCHAR(100) NULL,
    [Date] VARCHAR(50) NULL,
    [Order Number] VARCHAR(100) NULL,
    [Shipment Number] VARCHAR(255) NULL,
    [Service Level] VARCHAR(50) NULL,
    [Terms Of Trade] VARCHAR(50) NULL,
    [Origin Location] VARCHAR(255) NULL,
    [Destination Country] VARCHAR(10) NULL,
    [Ship To Address Zip] VARCHAR(50) NULL,
    [Carrier] VARCHAR(100) NULL,
    [Weight Unit] VARCHAR(10) NULL,
    [Total Weight] VARCHAR(50) NULL,
    [Dimension Unit] VARCHAR(10) NULL,
    [Length] VARCHAR(50) NULL,
    [Width] VARCHAR(50) NULL,
    [Height] VARCHAR(50) NULL,
    [Commissions (USD)] VARCHAR(50) NULL,
    [Duties (USD)] VARCHAR(50) NULL,
    [Taxes (USD)] VARCHAR(50) NULL,
    [Fees (USD)] VARCHAR(50) NULL,
    [LandedCost (Duty + Taxes + Fees) (USD)] VARCHAR(50) NULL,
    [Insurance (USD)] VARCHAR(50) NULL,
    [Shipping Charges (USD)] VARCHAR(50) NULL,
    [Order Value (USD)] VARCHAR(50) NULL,
    [Shipment Total Charges (USD)] VARCHAR(50) NULL,
    [Shipment Date] VARCHAR(50) NULL,
    [Payment Terms] VARCHAR(50) NULL,
    [Due Date] VARCHAR(50) NULL
);


-- PASSPORT DELTA TABLE

CREATE TABLE billing.delta_passport_bill (
    [INVOICE NUMBER]           VARCHAR(255) NULL,
    [INVOICE DATE]             VARCHAR(50)  NULL,
    [SHIP DATE]                VARCHAR(50)  NULL,
    [COMPANY]                  VARCHAR(255) NULL,
    [CLIENT CODE]              VARCHAR(255) NULL,
    [ORDER ID]                 VARCHAR(255) NULL,
    [SERVICE LEVEL]            VARCHAR(255) NULL,
    [SHIPPER NAME]             VARCHAR(255) NULL,
    [SHIPPER COMPANY]          VARCHAR(255) NULL,
    [SHIPPER STREET]           VARCHAR(500) NULL,
    [SHIPPER CITY]             VARCHAR(255) NULL,
    [SHIPPER STATE]            VARCHAR(50)  NULL,
    [SHIPPER ZIP]              VARCHAR(50)  NULL,
    [SHIPPER COUNTRY]          VARCHAR(100) NULL,
    [DEST STREET]              VARCHAR(500) NULL,
    [DEST CITY]                VARCHAR(255) NULL,
    [DEST STATE]               VARCHAR(50)  NULL,
    [DEST ZIP]                 VARCHAR(50)  NULL,
    [DEST COUNTRY]             VARCHAR(100) NULL,
    [TRACKING ID]              VARCHAR(255) NULL,
    [ACTUAL WEIGHT (OZ)]       VARCHAR(50)  NULL,
    [DIMENSIONAL WEIGHT (OZ)]  VARCHAR(50)  NULL,
    [BILLABLE WEIGHT (OZ)]     VARCHAR(50)  NULL,
    [LENGTH (IN)]              VARCHAR(50)  NULL,
    [WIDTH (IN)]               VARCHAR(50)  NULL,
    [HEIGHT (IN)]              VARCHAR(50)  NULL,
    [CURRENCY]                 VARCHAR(10)  NULL,
    [RATE]                     VARCHAR(50)  NULL,
    [FUEL SURCHARGE]           VARCHAR(50)  NULL,
    [TAX]                      VARCHAR(50)  NULL,
    [DUTY]                     VARCHAR(50)  NULL,
    [INSURANCE]                VARCHAR(50)  NULL,
    [CLEARANCE FEE]            VARCHAR(50)  NULL,
    [FEE 1 DESCRIPTION]        VARCHAR(255) NULL,
    [FEE 1 AMOUNT]             VARCHAR(50)  NULL,
    [FEE 2 DESCRIPTION]        VARCHAR(255) NULL,
    [FEE 2 AMOUNT]             VARCHAR(50)  NULL,
    [FEE 3 DESCRIPTION]        VARCHAR(255) NULL,
    [FEE 3 AMOUNT]             VARCHAR(50)  NULL,
    [FEE 4 DESCRIPTION]        VARCHAR(255) NULL,
    [FEE 4 AMOUNT]             VARCHAR(50)  NULL,
    [FEE 5 DESCRIPTION]        VARCHAR(255) NULL,
    [FEE 5 AMOUNT]             VARCHAR(50)  NULL,
    [FEE 6 DESCRIPTION]        VARCHAR(255) NULL,
    [FEE 6 AMOUNT]             VARCHAR(50)  NULL,
    [FEE 7 DESCRIPTION]        VARCHAR(255) NULL,
    [FEE 7 AMOUNT]             VARCHAR(50)  NULL,
    [FEE 8 DESCRIPTION]        VARCHAR(255) NULL,
    [FEE 8 AMOUNT]             VARCHAR(50)  NULL,
    [TOTAL]                    VARCHAR(50)  NULL
);


-- BUKUSHIP DELTA TABLE

CREATE TABLE billing.delta_bukuship_bill (
    CompanyName                 VARCHAR(255) NULL,
    CarrierName                 VARCHAR(255) NULL,
    AccountNumber               VARCHAR(255) NULL,
    InvoiceDate                 VARCHAR(50)  NULL,
    ShipDate                    VARCHAR(50)  NULL,
    DeliveryDate                VARCHAR(50)  NULL,
    TrackingNumber              VARCHAR(255) NULL,
    LeadTrackingNumber          VARCHAR(255) NULL,
    ChargeType                  VARCHAR(255) NULL,
    ServiceName                 VARCHAR(255) NULL,
    ChargeGroup                 VARCHAR(255) NULL,
    ChargeName                  VARCHAR(255) NULL,
    [Zone]                      VARCHAR(50)  NULL,
    NetCost                     VARCHAR(50)  NULL,
    PackageWeight               VARCHAR(50)  NULL,
    PackageWeightUnit           VARCHAR(20)  NULL,
    BilledWeight                VARCHAR(50)  NULL,
    BilledWeightUnits           VARCHAR(20)  NULL,
    WeightBreak                 VARCHAR(100) NULL,
    [Length]                    VARCHAR(50)  NULL,
    [Width]                     VARCHAR(50)  NULL,
    [Height]                    VARCHAR(50)  NULL,
    DimDivisor                  VARCHAR(50)  NULL,
    IsDim                       VARCHAR(10)  NULL,
    DimIncrease                 VARCHAR(50)  NULL,
    Pieces                      VARCHAR(20)  NULL,
    BundleNumber                VARCHAR(100) NULL,
    Payor                       VARCHAR(100) NULL,
    SenderName                  VARCHAR(255) NULL,
    SenderCompany               VARCHAR(255) NULL,
    SenderAddressLine1          VARCHAR(500) NULL,
    SenderAddressLine2          VARCHAR(500) NULL,
    SenderCity                  VARCHAR(255) NULL,
    SenderState                 VARCHAR(50)  NULL,
    SenderZipCode               VARCHAR(50)  NULL,
    SenderCountry               VARCHAR(100) NULL,
    ReceiverName                VARCHAR(255) NULL,
    ReceiverCompany             VARCHAR(255) NULL,
    ReceiverAddressLine1        VARCHAR(500) NULL,
    ReceiverAddressLine2        VARCHAR(500) NULL,
    ReceiverCity                VARCHAR(255) NULL,
    ReceiverState               VARCHAR(50)  NULL,
    ReceiverZipCode             VARCHAR(50)  NULL,
    ReceiverCountry             VARCHAR(100) NULL,
    Residential                 VARCHAR(10)  NULL,
    ShipmentReference1          VARCHAR(255) NULL,
    ShipmentReference2          VARCHAR(255) NULL,
    Reference1                  VARCHAR(255) NULL,
    Reference2                  VARCHAR(255) NULL,
    Reference3                  VARCHAR(255) NULL,
    CustomsValue                VARCHAR(50)  NULL,
    CustomsValueCurrencyCode    VARCHAR(10)  NULL,
    DeliveryConfirmation        VARCHAR(255) NULL,
    IntlStatus                  VARCHAR(100) NULL,
    Packaging                   VARCHAR(100) NULL,
    EnteredLength               VARCHAR(50)  NULL,
    EnteredWidth                VARCHAR(50)  NULL,
    EnteredHeight               VARCHAR(50)  NULL
);

CREATE TABLE billing.delta_shipx_bill (
    [Shipment Number]       VARCHAR(255) NULL,
    [Tracking Number]       VARCHAR(255) NULL,
    [Company Id]            VARCHAR(255) NULL,
    [Order #]               VARCHAR(255) NULL,
    [Warehouse Id]          VARCHAR(255) NULL,
    [Pickup Company]        VARCHAR(255) NULL,
    [Pickup Warehouse Name] VARCHAR(255) NULL,
    [Pickup Address 1]      VARCHAR(255) NULL,
    [Pickup City]           VARCHAR(255) NULL,
    [Pickup State]          VARCHAR(255) NULL,
    [Pickup Zip Code]       VARCHAR(255) NULL,
    [Pickup Country]        VARCHAR(255) NULL,
    [Delivery Name]         VARCHAR(255) NULL,
    [Delivery Address 1]    VARCHAR(255) NULL,
    [Delivery Address 2]    VARCHAR(255) NULL,
    [Delivery City]         VARCHAR(255) NULL,
    [Delivery State]        VARCHAR(255) NULL,
    [Delivery Zip Code]     VARCHAR(255) NULL,
    [Delivery Country]      VARCHAR(255) NULL,
    [Package Count]         VARCHAR(255) NULL,
    [Service Level]         VARCHAR(255) NULL,
    [Zone]                  VARCHAR(255) NULL,
    [Creation Date]         VARCHAR(255) NULL,
    [Expected Ship Date]    VARCHAR(255) NULL,
    [Actual Delivery Date]  VARCHAR(255) NULL,
    [Fuel Surcharge]        VARCHAR(255) NULL,
    [Delivery Charge]       VARCHAR(255) NULL,
    [Total Charge]          VARCHAR(255) NULL,
    [Status]                VARCHAR(255) NULL,
    [Weight]                VARCHAR(255) NULL,
    [Weight UOM]            VARCHAR(255) NULL,
    [Length]                VARCHAR(255) NULL,
    [Width]                 VARCHAR(255) NULL,
    [Height]                VARCHAR(255) NULL,
    [Dims UOM]              VARCHAR(255) NULL,
    [Currency]              VARCHAR(255) NULL,
    [Invoice Number]        VARCHAR(255) NULL,
    [Invoice Date]          VARCHAR(255) NULL
);

-- VEHO DELTA TABLE
-- 1:1 replica of Veho invoice CSV (38 columns, all VARCHAR).
-- Three charge slots (Charge Name/Code/Amount 1-3) — only occupied slots carry data.
-- Invoice Total contains commas (e.g., "9,266.78") — stripped before casting in transform.
-- Created Timestamp format: "June 21, 2026, 6:18 AM" — parsed via CONVERT style 100.
CREATE TABLE billing.delta_veho_bill (
    [Client Name]            VARCHAR(255) NULL,
    [Invoice Date]           VARCHAR(50)  NULL,
    [Invoice Number]         VARCHAR(100) NULL,
    [Total Rate]             VARCHAR(50)  NULL,
    [Tracking ID]            VARCHAR(255) NULL,
    [Package ID]             VARCHAR(255) NULL,
    [Created Timestamp]      VARCHAR(100) NULL,   -- "June 21, 2026, 6:18 AM"
    [Tendered Timestamp]     VARCHAR(100) NULL,
    [Origin Zip]             VARCHAR(20)  NULL,
    [Injection Market]       VARCHAR(100) NULL,
    [Delivery Market]        VARCHAR(100) NULL,
    [Delivery Zip]           VARCHAR(20)  NULL,
    [Zone]                   VARCHAR(20)  NULL,
    [Actual Weight]          VARCHAR(50)  NULL,   -- LB
    [Billable Weight]        VARCHAR(50)  NULL,   -- LB
    [Length]                 VARCHAR(50)  NULL,   -- IN
    [Width]                  VARCHAR(50)  NULL,   -- IN
    [Height]                 VARCHAR(50)  NULL,   -- IN
    [External ID]            VARCHAR(255) NULL,
    [Bar Code]               VARCHAR(255) NULL,
    [Charge Name 1]          VARCHAR(255) NULL,
    [Charge Code 1]          VARCHAR(50)  NULL,   -- GP, DAS, ADC, or other
    [Charge Code 1 Amount]   VARCHAR(50)  NULL,
    [Charge Name 2]          VARCHAR(255) NULL,
    [Charge Code 2]          VARCHAR(50)  NULL,
    [Charge Code 2 Amount]   VARCHAR(50)  NULL,
    [Charge Name 3]          VARCHAR(255) NULL,
    [Charge Code 3]          VARCHAR(50)  NULL,
    [Charge Code 3 Amount]   VARCHAR(50)  NULL,
    [Invoice Total]          VARCHAR(50)  NULL,   -- may contain commas, e.g. "9,266.78"
    [Account Number]         VARCHAR(50)  NULL,   -- always "1123"
    [Ship From Street]       VARCHAR(500) NULL,
    [Ship From City]         VARCHAR(100) NULL,
    [Ship From State]        VARCHAR(50)  NULL,
    [Ship From Zip]          VARCHAR(20)  NULL,
    [Ship To Street]         VARCHAR(500) NULL,
    [Ship To City]           VARCHAR(100) NULL,
    [Ship To State]          VARCHAR(50)  NULL,
    [Ship To Zip]            VARCHAR(20)  NULL
);

-- USPS DELTA TABLE
-- 1:1 replica of USPS EPS billing export CSV (21 columns, all VARCHAR).
-- Narrow format: one row per charge event (tranType = PURCHASE/ADJUSTMENT/REFUND).
-- No weight/dimension columns in this feed — no unit conversion applies.
-- permit_number/permit_type/permit_finance_number are always empty in observed exports.
CREATE TABLE billing.delta_usps_bill (
    ach_debit_trans_id      VARCHAR(50)  NULL,
    ach_withdrawal_amount   VARCHAR(50)  NULL,
    eps_acct_num            VARCHAR(50)  NULL,
    eps_tran_id             VARCHAR(50)  NULL,
    tran_amt                VARCHAR(50)  NULL,
    tran_date               VARCHAR(50)  NULL,
    tran_type               VARCHAR(50)  NULL,   -- PURCHASE, ADJUSTMENT, REFUND
    efn                     VARCHAR(100) NULL,
    pic                     VARCHAR(255) NULL,   -- tracking number
    postage                 VARCHAR(50)  NULL,   -- charge amount
    crid                    VARCHAR(50)  NULL,
    master_mid              VARCHAR(50)  NULL,
    permit_number           VARCHAR(50)  NULL,   -- always empty in observed exports
    permit_type             VARCHAR(50)  NULL,   -- always empty in observed exports
    permit_finance_number   VARCHAR(50)  NULL,   -- always empty in observed exports
    assessment_type         VARCHAR(100) NULL,
    assessment_details      VARCHAR(255) NULL,
    cust_ref_num1           VARCHAR(100) NULL,
    cust_ref_num2           VARCHAR(100) NULL,
    mail_class              VARCHAR(20)  NULL,
    dispute_id              VARCHAR(50)  NULL
);

-- SHIPPO DELTA TABLE
-- 1:1 replica of Shippo label export CSV (40 columns, all VARCHAR).
-- Only SUCCESS rows (status = 'SUCCESS') are processed — ERROR rows have no tracking number.
-- object_created uses ISO 8601 format with Z suffix (e.g. 2026-06-29T12:51:54.133Z).
-- parcel_weight/dimensions and unit columns are empty in current export; stored as NULL.
CREATE TABLE billing.delta_shippo_bill (
    [object_id]               VARCHAR(255) NULL,
    [object_created]          VARCHAR(255) NULL,   -- ISO 8601 with Z suffix
    [object_updated]          VARCHAR(255) NULL,
    [status]                  VARCHAR(255) NULL,   -- SUCCESS or ERROR
    [tracking_number]         VARCHAR(255) NULL,
    [tracking_status]         VARCHAR(255) NULL,
    [tracking_url_provider]   VARCHAR(255) NULL,
    [eta]                     VARCHAR(255) NULL,
    [label_url]               VARCHAR(MAX)  NULL,   -- signed CloudFront URLs exceed 255 chars
    [label_file_type]         VARCHAR(255) NULL,
    [metadata]                VARCHAR(255) NULL,
    [test]                    VARCHAR(255) NULL,
    [rate_amount]             VARCHAR(255) NULL,
    [rate_currency]           VARCHAR(255) NULL,
    [rate_provider]           VARCHAR(255) NULL,   -- Integrated carrier (USPS, FedEx, etc.)
    [rate_servicelevel_name]  VARCHAR(255) NULL,   -- Shipping method
    [rate_servicelevel_token] VARCHAR(255) NULL,
    [rate_carrier_account]    VARCHAR(255) NULL,   -- Account number (Prop_17 in ADF)
    [parcel_weight]           VARCHAR(255) NULL,
    [parcel_length]           VARCHAR(255) NULL,
    [parcel_width]            VARCHAR(255) NULL,
    [parcel_height]           VARCHAR(255) NULL,
    [parcel_distance_unit]    VARCHAR(255) NULL,
    [parcel_mass_unit]        VARCHAR(255) NULL
);

/*
================================================================================
Normalized Carrier Tables
================================================================================
*/

--FEDEX BILL TABLE

CREATE TABLE billing.fedex_bill (
	id int IDENTITY(1,1) NOT NULL,
	invoice_number nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	invoice_date date NOT NULL,
	service_type nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	shipment_date date NULL,
	express_or_ground_tracking_id nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	msp_tracking_id nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	zone_code nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	net_charge_amount decimal(18,2) NULL,
	rated_weight_amount decimal(18,2) NULL,
	rated_weight_units nvarchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	dim_length decimal(18,2) NULL,
	dim_width decimal(18,2) NULL,
	dim_height decimal(18,2) NULL,
	dim_unit nvarchar(9) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	created_date datetime2 DEFAULT sysdatetime() NOT NULL,
	carrier_bill_id int NULL,
	shipper_zip_code nvarchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	shipper_company nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	shipper_name nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	original_ref2 nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Transportation Charge Amount] decimal(18,2) NULL,
	[Tracking ID Charge Description] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount] decimal(18,2) NULL,
	[Tracking ID Charge Description_1] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_1] decimal(18,2) NULL,
	[Tracking ID Charge Description_2] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_2] decimal(18,2) NULL,
	[Tracking ID Charge Description_3] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_3] decimal(18,2) NULL,
	[Tracking ID Charge Description_4] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_4] decimal(18,2) NULL,
	[Tracking ID Charge Description_5] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_5] decimal(18,2) NULL,
	[Tracking ID Charge Description_6] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_6] decimal(18,2) NULL,
	[Tracking ID Charge Description_7] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_7] decimal(18,2) NULL,
	[Tracking ID Charge Description_8] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_8] decimal(18,2) NULL,
	[Tracking ID Charge Description_9] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_9] decimal(18,2) NULL,
	[Tracking ID Charge Description_10] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_10] decimal(18,2) NULL,
	[Tracking ID Charge Description_11] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_11] decimal(18,2) NULL,
	[Tracking ID Charge Description_12] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_12] decimal(18,2) NULL,
	[Tracking ID Charge Description_13] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_13] decimal(18,2) NULL,
	[Tracking ID Charge Description_14] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_14] decimal(18,2) NULL,
	[Tracking ID Charge Description_15] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_15] decimal(18,2) NULL,
	[Tracking ID Charge Description_16] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_16] decimal(18,2) NULL,
	[Tracking ID Charge Description_17] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_17] decimal(18,2) NULL,
	[Tracking ID Charge Description_18] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_18] decimal(18,2) NULL,
	[Tracking ID Charge Description_19] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_19] decimal(18,2) NULL,
	[Tracking ID Charge Description_20] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_20] decimal(18,2) NULL,
	[Tracking ID Charge Description_21] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_21] decimal(18,2) NULL,
	[Tracking ID Charge Description_22] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_22] decimal(18,2) NULL,
	[Tracking ID Charge Description_23] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_23] decimal(18,2) NULL,
	[Tracking ID Charge Description_24] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_24] decimal(18,2) NULL,
	[Tracking ID Charge Description_25] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_25] decimal(18,2) NULL,
	[Tracking ID Charge Description_26] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_26] decimal(18,2) NULL,
	[Tracking ID Charge Description_27] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_27] decimal(18,2) NULL,
	[Tracking ID Charge Description_28] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_28] decimal(18,2) NULL,
	[Tracking ID Charge Description_29] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_29] decimal(18,2) NULL,
	[Tracking ID Charge Description_30] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_30] decimal(18,2) NULL,
	[Tracking ID Charge Description_31] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_31] decimal(18,2) NULL,
	[Tracking ID Charge Description_32] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_32] decimal(18,2) NULL,
	[Tracking ID Charge Description_33] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_33] decimal(18,2) NULL,
	[Tracking ID Charge Description_34] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_34] decimal(18,2) NULL,
	[Tracking ID Charge Description_35] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_35] decimal(18,2) NULL,
	[Tracking ID Charge Description_36] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_36] decimal(18,2) NULL,
	[Tracking ID Charge Description_37] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_37] decimal(18,2) NULL,
	[Tracking ID Charge Description_38] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_38] decimal(18,2) NULL,
	[Tracking ID Charge Description_39] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_39] decimal(18,2) NULL,
	[Tracking ID Charge Description_40] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_40] decimal(18,2) NULL,
	[Tracking ID Charge Description_41] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_41] decimal(18,2) NULL,
	[Tracking ID Charge Description_42] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_42] decimal(18,2) NULL,
	[Tracking ID Charge Description_43] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_43] decimal(18,2) NULL,
	[Tracking ID Charge Description_44] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_44] decimal(18,2) NULL,
	[Tracking ID Charge Description_45] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_45] decimal(18,2) NULL,
	[Tracking ID Charge Description_46] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_46] decimal(18,2) NULL,
	[Tracking ID Charge Description_47] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_47] decimal(18,2) NULL,
	[Tracking ID Charge Description_48] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_48] decimal(18,2) NULL,
	[Tracking ID Charge Description_49] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_49] decimal(18,2) NULL,
	[Tracking ID Charge Description_50] varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[Tracking ID Charge Amount_50] decimal(18,2) NULL,
	
	CONSTRAINT PK_fedex_carrier_bill_id PRIMARY KEY (id),
	CONSTRAINT FK_fedex_bill_carrier_bill FOREIGN KEY (carrier_bill_id) 
		REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Index for FK lookup performance (join with carrier_bill)
CREATE NONCLUSTERED INDEX IX_fedex_bill_carrier_bill_id
ON billing.fedex_bill (carrier_bill_id);

-- Index for incremental processing (used by Insert_Unified_tables.sql)
CREATE NONCLUSTERED INDEX IX_fedex_bill_created_date
ON billing.fedex_bill (created_date);

-- Composite index for tracking number lookups (used in mapping queries)
CREATE NONCLUSTERED INDEX IX_fedex_bill_tracking_number_invoice
ON billing.fedex_bill (express_or_ground_tracking_id, invoice_number, invoice_date);

-- EASYPOST BILL TABLE
CREATE TABLE billing.easypost_bill (
	id bigint IDENTITY(1,1) NOT NULL,
	tracking_code varchar(40) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	invoice_number varchar(200) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	carrier_bill_id int NULL,
	[weight] decimal(18,2) NULL,
	[rate] decimal(18,2) NULL,
	label_fee decimal(18,2) NULL,
	postage_fee decimal(18,2) NULL,
	usps_zone tinyint NULL,
	from_zip char(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[length] decimal(18,2) NULL,
	[width] decimal(18,2) NULL,
	[height] decimal(18,2) NULL,
	postage_label_created_at datetime2(0) NULL,
	insurance_fee decimal(18,2) NULL,
	carbon_offset_fee decimal(18,2) NULL,
	bill_date datetime2(0) NOT NULL,
	service varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	integrated_carrier varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- NEW: Actual carrier name (USPS, FedEx, UPS, etc.)
	created_at datetime2(0) DEFAULT sysdatetime() NOT NULL,
	CONSTRAINT PK__easypost__3213E83F62CA7274 PRIMARY KEY (id)
);

-- VESYL BILL TABLE (strict column subset of billing.easypost_bill; omits carbon_offset_fee — absent in Vesyl source)
CREATE TABLE billing.vesyl_bill (
    id bigint IDENTITY(1,1) NOT NULL,
    tracking_code varchar(40) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    invoice_number varchar(200) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
    carrier_bill_id int NULL,
    [weight] decimal(18,2) NULL,  -- OZ (hardcoded assumption; no UOM in source)
    [rate] decimal(18,2) NULL,    -- authoritative total per shipment
    label_fee decimal(18,2) NULL,
    postage_fee decimal(18,2) NULL,
    usps_zone tinyint NULL,
    from_zip char(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [length] decimal(18,2) NULL,  -- IN
    [width] decimal(18,2) NULL,   -- IN
    [height] decimal(18,2) NULL,  -- IN
    postage_label_created_at datetime2(0) NULL,
    insurance_fee decimal(18,2) NULL,
    bill_date datetime2(0) NOT NULL,
    service varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    integrated_carrier varchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,  -- sub-carrier: OSMWorldwide, USPS, ParcelSelect, ...
    created_at datetime2(0) DEFAULT sysdatetime() NOT NULL,
    CONSTRAINT PK_vesyl_bill PRIMARY KEY (id),
    CONSTRAINT FK_vesyl_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

CREATE NONCLUSTERED INDEX IX_vesyl_bill_carrier_bill_id
ON billing.vesyl_bill (carrier_bill_id);

CREATE NONCLUSTERED INDEX IX_vesyl_bill_tracking_code
ON billing.vesyl_bill (tracking_code);

--UPS BILL TABLE

CREATE TABLE billing.ups_bill (
	id int IDENTITY(1,1) NOT NULL,
	invoice_number nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	invoice_date date NOT NULL,
	charge_description nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	charge_classification_code nvarchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	charge_category_code nvarchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	charge_category_detail_code nvarchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	transaction_date datetime2 NULL,
	tracking_number nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	[zone] nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	net_amount decimal(18,2) NOT NULL,
	billed_weight decimal(18,2) NULL,
	billed_weight_unit nvarchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	dim_length decimal(18,2) NULL,
	dim_width decimal(18,2) NULL,
	dim_height decimal(18,2) NULL,
	dim_unit nvarchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	created_date datetime2 DEFAULT sysdatetime() NOT NULL,
	carrier_bill_id int NULL,
	sender_postal nvarchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	shipment_reference_1 nvarchar(500) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	shipment_reference_2 nvarchar(500) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,

	CONSTRAINT PK_ups_carrier_bill_id PRIMARY KEY (id),
	CONSTRAINT FK_ups_bill_carrier_bill FOREIGN KEY (carrier_bill_id) 
		REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Index for FK lookup performance (join with carrier_bill)
CREATE NONCLUSTERED INDEX IX_ups_bill_carrier_bill_id
ON billing.ups_bill (carrier_bill_id);

-- Index for incremental processing (used by Insert_Unified_tables.sql)
CREATE NONCLUSTERED INDEX IX_ups_bill_created_date
ON billing.ups_bill (created_date);

-- Composite index for tracking number lookups (used in mapping queries)
CREATE NONCLUSTERED INDEX IX_ups_bill_tracking_number_invoice
ON billing.ups_bill (tracking_number, invoice_number, invoice_date);



-- DHL BILL TABLE (Normalized carrier bill line items)
-- Column order follows the real bill (CSV) column sequence
CREATE TABLE billing.dhl_bill (
	id int IDENTITY(1,1) NOT NULL,
	carrier_bill_id int NULL,
	invoice_number nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	invoice_date date NOT NULL,
	shipping_date date NULL,                                                                       -- Col 9
	international_tracking_number nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,         -- Col 12: as-is from CSV
	domestic_tracking_number nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,              -- Col 13: computed '420' + zip5 + unique_id
	recipient_zip_postal_code nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,             -- Col 19
	recipient_country nvarchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                      -- Col 20
	shipping_method nvarchar(350) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                       -- Col 22
	shipped_weight decimal(18,2) NULL,                                                             -- Col 23
	shipped_weight_unit nvarchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                    -- Col 24
	billed_weight decimal(18,2) NULL,                                                              -- Col 25
	billed_weight_unit nvarchar(10) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                     -- Col 26
	[zone] nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,                                -- Col 29
	transportation_cost decimal(18,2) NULL,                                                        -- Col 30
	workshare_dropoff decimal(18,2) NULL,                                                          -- Col 33
	workshare_sort decimal(18,2) NULL,                                                             -- Col 34
	workshare_stamp decimal(18,2) NULL,                                                            -- Col 35
	workshare_machine decimal(18,2) NULL,                                                          -- Col 36
	workshare_manifest decimal(18,2) NULL,                                                         -- Col 37
	workshare_bpm decimal(18,2) NULL,                                                              -- Col 38
	surcharge_content_endorse decimal(18,2) NULL,                                                  -- Col 42
	surcharge_unassignable_add decimal(18,2) NULL,                                                 -- Col 43
	surcharge_special_handling decimal(18,2) NULL,                                                 -- Col 44
	surcharge_late_arrival decimal(18,2) NULL,                                                     -- Col 45
	surcharge_usps_qualif decimal(18,2) NULL,                                                      -- Col 46
	surcharge_client_srd decimal(18,2) NULL,                                                       -- Col 47
	non_qualified_dimensional_charges decimal(18,2) NULL,                                          -- Col 48
	returned_mail_unassignable decimal(18,2) NULL,                                                 -- Col 49
	returned_mail_unprocessable decimal(18,2) NULL,                                                -- Col 50
	returned_mail_recall decimal(18,2) NULL,                                                       -- Col 51
	returned_mail_duplicate decimal(18,2) NULL,                                                    -- Col 52
	returned_mail_cont_assur decimal(18,2) NULL,                                                   -- Col 53
	returned_mail_move_update decimal(18,2) NULL,                                                  -- Col 54
	gst_tax decimal(18,2) NULL,                                                                    -- Col 55
	hst_tax decimal(18,2) NULL,                                                                    -- Col 56
	pst_tax decimal(18,2) NULL,                                                                    -- Col 57
	vat_tax decimal(18,2) NULL,                                                                    -- Col 58
	duties decimal(18,2) NULL,                                                                     -- Col 59
	other_tax decimal(18,2) NULL,                                                                  -- Col 60
	returned_mail_paper_invoice decimal(18,2) NULL,                                                -- Col 61
	returned_mail_screening decimal(18,2) NULL,                                                    -- Col 62
	returned_mail_non_auto_flats decimal(18,2) NULL,                                               -- Col 63
	xb_customs_surcharge decimal(18,2) NULL,                                                       -- Col 64
	fuel_surcharge_amount decimal(18,2) NULL,                                                      -- Col 65
	min_pickup_charge decimal(18,2) NULL,                                                          -- Col 66
	overlabel_tracking_number nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,             -- Col 67
	peak_surcharge decimal(18,2) NULL,                                                             -- Col 74
	broker_fee decimal(18,2) NULL,                                                                 -- Col 75
	extra_length_surcharge decimal(18,2) NULL,                                                     -- Col 76
	extra_volume_surcharge decimal(18,2) NULL,                                                     -- Col 77
	delivery_area_surcharge_amount decimal(18,2) NULL,                                             -- Col 78 (DAS)
	dangerous_goods_charge decimal(18,2) NULL,                                                     -- Col 79
	created_date datetime2 DEFAULT sysdatetime() NOT NULL,

	CONSTRAINT PK_dhl_bill PRIMARY KEY (id),
	CONSTRAINT FK_dhl_bill_carrier_bill FOREIGN KEY (carrier_bill_id) 
		REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Index for FK lookup performance (join with carrier_bill)
CREATE NONCLUSTERED INDEX IX_dhl_bill_carrier_bill_id
ON billing.dhl_bill (carrier_bill_id);

-- Index for incremental processing (used by Insert_Unified_tables.sql)
CREATE NONCLUSTERED INDEX IX_dhl_bill_created_date
ON billing.dhl_bill (created_date);

-- Composite index for tracking number lookups
CREATE NONCLUSTERED INDEX IX_dhl_bill_tracking
ON billing.dhl_bill (domestic_tracking_number, international_tracking_number, invoice_number);

--ELITEWORKS BILL TABLE (Normalized carrier bill line items)
CREATE TABLE billing.eliteworks_bill (
    id INT IDENTITY(1,1) NOT NULL,
    carrier_bill_id INT NULL,
    invoice_number NVARCHAR(50) NOT NULL,
    invoice_date DATE NOT NULL,
    tracking_number NVARCHAR(255) NOT NULL,
    shipment_date DATETIME NULL,
    service_method NVARCHAR(255) NULL,
    [zone] NVARCHAR(50) NULL,
    charged_amount DECIMAL(18,2) NULL,
    store_markup DECIMAL(18,2) NULL,
    platform_charged DECIMAL(18,2) NULL,
    billed_weight_oz DECIMAL(18,2) NULL,
    package_length_in DECIMAL(18,2) NULL,
    package_width_in DECIMAL(18,2) NULL,
    package_height_in DECIMAL(18,2) NULL,
    from_postal NVARCHAR(50) NULL,
    to_postal NVARCHAR(50) NULL,
    to_city NVARCHAR(100) NULL,
    to_state NVARCHAR(50) NULL,
    to_country NVARCHAR(10) NULL,
    shipment_status NVARCHAR(50) NULL,
    integrated_carrier NVARCHAR(50) NULL,  -- NEW: Actual carrier name (USPS, FedEx, UPS, etc.)
    created_date DATETIME2 DEFAULT SYSDATETIME() NOT NULL,
    
    CONSTRAINT PK_eliteworks_bill PRIMARY KEY (id),
    CONSTRAINT FK_eliteworks_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Index for FK lookup performance (join with carrier_bill)
CREATE NONCLUSTERED INDEX IX_eliteworks_bill_carrier_bill_id
ON billing.eliteworks_bill (carrier_bill_id);

-- Index for incremental processing (used by Insert_Unified_tables.sql)
CREATE NONCLUSTERED INDEX IX_eliteworks_bill_created_date
ON billing.eliteworks_bill (created_date);

-- Composite index for tracking number lookups
CREATE NONCLUSTERED INDEX IX_eliteworks_bill_tracking_number_invoice
ON billing.eliteworks_bill (tracking_number, invoice_number, invoice_date);

-- EHUB BILL TABLE (aggregator — mirrors Eliteworks shape; LBS weight preserved raw, OZ conversion deferred to unified step)
CREATE TABLE billing.ehub_bill (
    id INT IDENTITY(1,1) NOT NULL,
    carrier_bill_id INT NULL,
    invoice_number NVARCHAR(50) NOT NULL,
    invoice_date DATE NOT NULL,
    tracking_number NVARCHAR(255) NOT NULL,
    shipment_date DATETIME NULL,
    service_method NVARCHAR(255) NULL,
    [zone] NVARCHAR(50) NULL,                       -- from CSV "Price Group"
    charged_amount DECIMAL(18,2) NULL,              -- from CSV "Shipping Cost"
    platform_charged DECIMAL(18,2) NULL,            -- also from "Shipping Cost"; Insert_Unified_tables.sql reads this as shipment_charges.amount (Eliteworks pattern)
    shipment_weight_lbs DECIMAL(18,2) NULL,         -- raw OZ (column name is a misnomer; raw CSV value is already ounces - pass-through in Insert_Unified_tables.sql)
    package_length_in DECIMAL(18,2) NULL,
    package_width_in DECIMAL(18,2) NULL,
    package_height_in DECIMAL(18,2) NULL,
    from_postal NVARCHAR(50) NULL,
    to_postal NVARCHAR(50) NULL,
    to_city NVARCHAR(100) NULL,
    to_state NVARCHAR(50) NULL,
    to_country NVARCHAR(10) NULL,
    shipment_status NVARCHAR(50) NULL,              -- CSV "Status" (shipped, ...)
    last_event_code NVARCHAR(50) NULL,              -- CSV "Last Tracking Event Code" (EH_DELIVERED, EH_TRANSIT, ...)
    integrated_carrier NVARCHAR(50) NULL,           -- downstream carrier (UniUni in Oct-26 sample)
    created_date DATETIME2 DEFAULT SYSDATETIME() NOT NULL,

    CONSTRAINT PK_ehub_bill PRIMARY KEY (id),
    CONSTRAINT FK_ehub_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Index for FK lookup performance (join with carrier_bill)
CREATE NONCLUSTERED INDEX IX_ehub_bill_carrier_bill_id
ON billing.ehub_bill (carrier_bill_id);

-- Index for incremental processing (used by Insert_Unified_tables.sql)
CREATE NONCLUSTERED INDEX IX_ehub_bill_created_date
ON billing.ehub_bill (created_date);

-- Composite index for tracking number lookups
CREATE NONCLUSTERED INDEX IX_ehub_bill_tracking_number_invoice
ON billing.ehub_bill (tracking_number, invoice_number, invoice_date);

-- FLAVORCLOUD BILL TABLE (Normalized carrier bill line items)
CREATE TABLE billing.flavorcloud_bill (
    id INT IDENTITY(1,1) NOT NULL,
    carrier_bill_id INT NULL,
    invoice_number NVARCHAR(100) NOT NULL,
    invoice_date DATE NOT NULL,
    order_number NVARCHAR(100) NULL,
    tracking_number NVARCHAR(255) NOT NULL,
    service_level NVARCHAR(50) NULL,
    terms_of_trade NVARCHAR(50) NULL,
    origin_location NVARCHAR(255) NULL,
    destination_country NVARCHAR(10) NULL,
    ship_to_zip NVARCHAR(50) NULL,
    integrated_carrier NVARCHAR(100) NULL,  -- Actual carrier name (DHL, FedEx, UPS, etc.)
    total_weight DECIMAL(18,6) NULL,
    weight_unit NVARCHAR(10) NULL,
    [length] DECIMAL(18,2) NULL,
    [width] DECIMAL(18,2) NULL,
    [height] DECIMAL(18,2) NULL,
    dimension_unit NVARCHAR(10) NULL,
    commissions DECIMAL(18,2) NULL,
    duties DECIMAL(18,2) NULL,
    taxes DECIMAL(18,2) NULL,
    fees DECIMAL(18,2) NULL,
    landed_cost DECIMAL(18,2) NULL,
    insurance DECIMAL(18,2) NULL,
    shipping_charges DECIMAL(18,2) NULL,
    order_value DECIMAL(18,2) NULL,
    shipment_total_charges DECIMAL(18,2) NULL,
    shipment_date DATE NULL,
    payment_terms NVARCHAR(50) NULL,
    due_date DATE NULL,
    created_date DATETIME2 DEFAULT SYSDATETIME() NOT NULL,
    
    CONSTRAINT PK_flavorcloud_bill PRIMARY KEY (id),
    CONSTRAINT FK_flavorcloud_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Index for FK lookup performance (join with carrier_bill)
CREATE NONCLUSTERED INDEX IX_flavorcloud_bill_carrier_bill_id
ON billing.flavorcloud_bill (carrier_bill_id);

-- Index for incremental processing (used by Insert_Unified_tables.sql)
CREATE NONCLUSTERED INDEX IX_flavorcloud_bill_created_date
ON billing.flavorcloud_bill (created_date);

-- Composite index for tracking number lookups
CREATE NONCLUSTERED INDEX IX_flavorcloud_bill_tracking_number_invoice
ON billing.flavorcloud_bill (tracking_number, invoice_number, invoice_date);


-- Bukuship BILL TABLE

CREATE TABLE billing.bukuship_bill (
    id                  INT IDENTITY(1,1)   NOT NULL,
    carrier_bill_id     INT                 NULL,
    carrier_name        NVARCHAR(255)       NULL,       -- integrated carrier (DHL eCommerce / Landmark Global)
    account_number      NVARCHAR(100)       NOT NULL,
    invoice_date        DATE                NOT NULL,
    ship_date           NVARCHAR(50)        NULL,
    tracking_number     NVARCHAR(255)       NOT NULL,   -- DHL: '420' + zip + TrackingNumber; others: TrackingNumber as-is
    lead_tracking_number NVARCHAR(255)      NULL,
    charge_type         NVARCHAR(255)       NULL,       -- e.g. "Freight Charge", "Accessorial"
    service_name        NVARCHAR(255)       NULL,
    charge_name         NVARCHAR(255)       NOT NULL,
    [zone]              NVARCHAR(50)        NULL,
    net_cost            DECIMAL(18,2)       NOT NULL,
    billed_weight       DECIMAL(18,6)       NULL,
    billed_weight_units NVARCHAR(20)        NULL,
    [length]            DECIMAL(18,2)       NULL,
    [width]             DECIMAL(18,2)       NULL,
    [height]            DECIMAL(18,2)       NULL,
    created_date        DATETIME2           DEFAULT SYSDATETIME() NOT NULL,

    CONSTRAINT PK_bukuship_bill PRIMARY KEY (id),
    CONSTRAINT FK_bukuship_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- FK lookup performance
CREATE NONCLUSTERED INDEX IX_bukuship_bill_carrier_bill_id
ON billing.bukuship_bill (carrier_bill_id);

-- Tracking number lookups (used by Insert_Unified_tables.sql)
CREATE NONCLUSTERED INDEX IX_bukuship_bill_tracking_number
ON billing.bukuship_bill (tracking_number, carrier_bill_id);


-- PASSPORT BILL TABLE

CREATE TABLE billing.passport_bill (
    id                      INT IDENTITY(1,1) NOT NULL,
    carrier_bill_id         INT              NULL,
    invoice_number          NVARCHAR(50)     NOT NULL,
    invoice_date            DATE             NOT NULL,
    ship_date               DATE             NULL,
    company                 NVARCHAR(255)    NULL,
    client_code             NVARCHAR(255)    NULL,
    order_id                NVARCHAR(255)    NULL,
    service_level           NVARCHAR(255)    NULL,
    shipper_name            NVARCHAR(255)    NULL,
    shipper_company         NVARCHAR(255)    NULL,
    shipper_street          NVARCHAR(500)    NULL,
    shipper_city            NVARCHAR(255)    NULL,
    shipper_state           NVARCHAR(50)     NULL,
    shipper_zip             NVARCHAR(50)     NULL,
    shipper_country         NVARCHAR(100)    NULL,
    dest_street             NVARCHAR(500)    NULL,
    dest_city               NVARCHAR(255)    NULL,
    dest_state              NVARCHAR(50)     NULL,
    dest_zip                NVARCHAR(50)     NULL,
    dest_country            NVARCHAR(100)    NULL,
    tracking_number         NVARCHAR(255)    NOT NULL,
    actual_weight_oz        DECIMAL(18,6)    NULL,
    dimensional_weight_oz   DECIMAL(18,6)    NULL,
    billable_weight_oz      DECIMAL(18,6)    NULL,
    length_in               DECIMAL(18,2)    NULL,
    width_in                DECIMAL(18,2)    NULL,
    height_in               DECIMAL(18,2)    NULL,
    currency                NVARCHAR(10)     NULL,
    [rate]                  DECIMAL(18,2)    NULL,
    fuel_surcharge          DECIMAL(18,2)    NULL,
    tax                     DECIMAL(18,2)    NULL,
    duty                    DECIMAL(18,2)    NULL,
    insurance               DECIMAL(18,2)    NULL,
    clearance_fee           DECIMAL(18,2)    NULL,
    fee_1_description       NVARCHAR(255)    NULL,
    fee_1_amount            DECIMAL(18,2)    NULL,
    fee_2_description       NVARCHAR(255)    NULL,
    fee_2_amount            DECIMAL(18,2)    NULL,
    fee_3_description       NVARCHAR(255)    NULL,
    fee_3_amount            DECIMAL(18,2)    NULL,
    fee_4_description       NVARCHAR(255)    NULL,
    fee_4_amount            DECIMAL(18,2)    NULL,
    fee_5_description       NVARCHAR(255)    NULL,
    fee_5_amount            DECIMAL(18,2)    NULL,
    fee_6_description       NVARCHAR(255)    NULL,
    fee_6_amount            DECIMAL(18,2)    NULL,
    fee_7_description       NVARCHAR(255)    NULL,
    fee_7_amount            DECIMAL(18,2)    NULL,
    fee_8_description       NVARCHAR(255)    NULL,
    fee_8_amount            DECIMAL(18,2)    NULL,
    total                   DECIMAL(18,2)    NULL,
    created_date            DATETIME2        DEFAULT SYSDATETIME() NOT NULL,

    CONSTRAINT PK_passport_bill PRIMARY KEY (id),
    CONSTRAINT FK_passport_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Index for FK lookup performance (join with carrier_bill)
CREATE NONCLUSTERED INDEX IX_passport_bill_carrier_bill_id
ON billing.passport_bill (carrier_bill_id);

-- Index for incremental processing
CREATE NONCLUSTERED INDEX IX_passport_bill_created_date
ON billing.passport_bill (created_date);

-- Composite index for tracking number lookups
CREATE NONCLUSTERED INDEX IX_passport_bill_tracking_number
ON billing.passport_bill (tracking_number, invoice_number, invoice_date);


-- USPS MODERN BILL TABLE (Normalized carrier bill line items)
-- Source: ShipHero label API export. One row per shipment.
-- Weight stored in raw LB; converted to OZ in Insert_Unified_tables.sql.
-- Dimensions already in inches; stored as-is.
CREATE TABLE billing.usps_modern_bill (
    id                      INT IDENTITY(1,1)   NOT NULL,
    carrier_bill_id         INT                 NULL,
    invoice_number          NVARCHAR(100)       NOT NULL,
    invoice_date            DATE                NOT NULL,
    tracking_number         NVARCHAR(255)       NOT NULL,
    label_id                NVARCHAR(255)       NULL,
    label_legacy_id         NVARCHAR(255)       NULL,
    order_number            NVARCHAR(255)       NULL,
    order_account_id        NVARCHAR(255)       NULL,
    shipment_created_date   DATETIME2           NULL,
    label_created_date      DATETIME2           NULL,   -- used as ship date
    shipping_method         NVARCHAR(255)       NULL,
    billed_weight_lb        DECIMAL(18,4)       NULL,   -- raw LB; convert × 16 in unified layer
    billed_height_in        DECIMAL(18,4)       NULL,
    billed_length_in        DECIMAL(18,4)       NULL,
    billed_width_in         DECIMAL(18,4)       NULL,
    cost                    DECIMAL(18,2)       NULL,   -- charge ingested as "Freight charge"
    status                  NVARCHAR(50)        NULL,
    box_name                NVARCHAR(255)       NULL,
    carrier_account_id      NVARCHAR(255)       NULL,
    warehouse               NVARCHAR(255)       NULL,
    created_date            DATETIME2           DEFAULT sysdatetime() NOT NULL,

    CONSTRAINT PK_usps_modern_bill PRIMARY KEY (id),
    CONSTRAINT FK_usps_modern_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Index for FK lookup performance (join with carrier_bill)
CREATE NONCLUSTERED INDEX IX_usps_modern_bill_carrier_bill_id
ON billing.usps_modern_bill (carrier_bill_id);

-- Composite index for tracking number lookups
CREATE NONCLUSTERED INDEX IX_usps_modern_bill_tracking_number
ON billing.usps_modern_bill (tracking_number, invoice_number, invoice_date);

CREATE TABLE billing.shipx_bill (
    id                      INT IDENTITY(1,1)   NOT NULL,
    carrier_bill_id         INT                 NULL,
    invoice_number          NVARCHAR(100)       NOT NULL,
    invoice_date            DATE                NOT NULL,
    tracking_number         NVARCHAR(255)       NOT NULL,
    shipment_number         NVARCHAR(255)       NULL,
    company_id              NVARCHAR(100)       NULL,
    service_level           NVARCHAR(255)       NULL,
    destination_zone        NVARCHAR(100)       NULL,
    shipment_date           DATETIME2           NULL,   -- Creation Date
    actual_delivery_date    DATETIME2           NULL,
    weight                  DECIMAL(18,4)       NULL,
    weight_uom              NVARCHAR(10)        NULL,
    length                  DECIMAL(18,4)       NULL,
    width                   DECIMAL(18,4)       NULL,
    height                  DECIMAL(18,4)       NULL,
    dims_uom                NVARCHAR(10)        NULL,
    fuel_surcharge          DECIMAL(18,2)       NULL,
    delivery_charge         DECIMAL(18,2)       NULL,
    total_charge            DECIMAL(18,2)       NULL,
    currency                NVARCHAR(10)        NULL,
    status                  NVARCHAR(100)       NULL,
    created_date            DATETIME2           DEFAULT SYSDATETIME() NOT NULL,

    CONSTRAINT PK_shipx_bill PRIMARY KEY (id),
    CONSTRAINT FK_shipx_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

CREATE NONCLUSTERED INDEX IX_shipx_bill_carrier_bill_id
ON billing.shipx_bill (carrier_bill_id);

CREATE NONCLUSTERED INDEX IX_shipx_bill_tracking_number
ON billing.shipx_bill (tracking_number, invoice_number, invoice_date);


-- VEHO BILL TABLE (Normalized carrier bill line items)
-- One row per Tracking ID. Three charge slots preserved as typed columns.
-- Weight stored in LB (raw); converted × 16 → OZ in Insert_Unified_tables.sql.
-- Dimensions stored in IN (as-is from CSV — no conversion needed).
-- shipping_method: derived from [Charge Name 1] when [Charge Code 1] != 'ADC'; NULL otherwise.
CREATE TABLE billing.veho_bill (
    id                  INT IDENTITY(1,1)   NOT NULL,
    carrier_bill_id     INT                 NULL,
    invoice_date        DATE                NOT NULL,
    invoice_number      NVARCHAR(100)       NOT NULL,
    tracking_id         NVARCHAR(255)       NOT NULL,
    package_id          NVARCHAR(255)       NULL,
    shipment_date       DATETIME            NULL,   -- Created Timestamp (date + time)
    tendered_timestamp  DATETIME            NULL,   -- Tendered Timestamp
    origin_zip          NVARCHAR(20)        NULL,
    injection_market    NVARCHAR(100)       NULL,
    delivery_market     NVARCHAR(100)       NULL,
    delivery_zip        NVARCHAR(20)        NULL,
    [zone]              INT                 NULL,
    actual_weight_lb    DECIMAL(18,4)       NULL,   -- raw LB
    billable_weight_lb  DECIMAL(18,4)       NULL,   -- raw LB; convert × 16 in unified layer
    dim_length_in       DECIMAL(18,4)       NULL,   -- IN
    dim_width_in        DECIMAL(18,4)       NULL,   -- IN
    dim_height_in       DECIMAL(18,4)       NULL,   -- IN
    external_id         NVARCHAR(255)       NULL,
    bar_code            NVARCHAR(255)       NULL,
    total_rate          DECIMAL(18,2)       NULL,
    invoice_total       DECIMAL(18,2)       NULL,
    account_number      NVARCHAR(50)        NULL,
    shipping_method     NVARCHAR(255)       NULL,   -- NULL when Charge Code 1 = 'ADC'
    charge_name_1       NVARCHAR(255)       NULL,
    charge_code_1       NVARCHAR(50)        NULL,
    charge_amount_1     DECIMAL(18,2)       NULL,
    charge_name_2       NVARCHAR(255)       NULL,
    charge_code_2       NVARCHAR(50)        NULL,
    charge_amount_2     DECIMAL(18,2)       NULL,
    charge_name_3       NVARCHAR(255)       NULL,
    charge_code_3       NVARCHAR(50)        NULL,
    charge_amount_3     DECIMAL(18,2)       NULL,
    ship_from_street    NVARCHAR(500)       NULL,
    ship_from_city      NVARCHAR(100)       NULL,
    ship_from_state     NVARCHAR(50)        NULL,
    ship_from_zip       NVARCHAR(20)        NULL,
    ship_to_street      NVARCHAR(500)       NULL,
    ship_to_city        NVARCHAR(100)       NULL,
    ship_to_state       NVARCHAR(50)        NULL,
    ship_to_zip         NVARCHAR(20)        NULL,
    created_date        DATETIME2           DEFAULT SYSDATETIME() NOT NULL,

    CONSTRAINT PK_veho_bill PRIMARY KEY (id),
    CONSTRAINT FK_veho_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Index for FK lookup performance (join with carrier_bill)
CREATE NONCLUSTERED INDEX IX_veho_bill_carrier_bill_id
ON billing.veho_bill (carrier_bill_id);

-- Index for incremental processing (used by Insert_Unified_tables.sql)
CREATE NONCLUSTERED INDEX IX_veho_bill_created_date
ON billing.veho_bill (created_date);

-- Composite index for tracking number lookups
CREATE NONCLUSTERED INDEX IX_veho_bill_tracking_number
ON billing.veho_bill (tracking_id, invoice_number, invoice_date);

-- USPS BILL TABLE (Normalized carrier bill line items)
-- One row per delta_usps_bill row (narrow format, one charge event per row).
-- cust_ref_num1/2 retained (order/reference reconciliation). Excluded: ach_debit_trans_id,
-- ach_withdrawal_amount, efn, crid, master_mid, permit_*, dispute_id — not used downstream
-- (see delta_usps_bill for raw data if ever needed).
CREATE TABLE billing.usps_bill (
    id                  INT IDENTITY(1,1)   NOT NULL,
    carrier_bill_id     INT                 NULL,
    eps_acct_num        NVARCHAR(50)        NOT NULL,
    eps_tran_id         NVARCHAR(50)        NOT NULL,
    tran_amt            DECIMAL(18,2)       NOT NULL,
    tran_date           DATETIME2           NOT NULL,
    tran_type           NVARCHAR(50)        NOT NULL,   -- PURCHASE, ADJUSTMENT, REFUND
    tracking_number     NVARCHAR(255)       NOT NULL,   -- CSV column: pic
    postage             DECIMAL(18,2)       NOT NULL,   -- charge amount
    assessment_type     NVARCHAR(100)       NULL,
    assessment_details  NVARCHAR(255)       NULL,
    cust_ref_num1       NVARCHAR(100)       NULL,
    cust_ref_num2       NVARCHAR(100)       NULL,
    mail_class          NVARCHAR(20)        NULL,
    created_date        DATETIME2           DEFAULT SYSDATETIME() NOT NULL,

    CONSTRAINT PK_usps_bill PRIMARY KEY (id),
    CONSTRAINT FK_usps_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Index for FK lookup performance (join with carrier_bill)
CREATE NONCLUSTERED INDEX IX_usps_bill_carrier_bill_id
ON billing.usps_bill (carrier_bill_id);

-- Composite index for tracking number / event lookups
CREATE NONCLUSTERED INDEX IX_usps_bill_eps_tran_tracking_number
ON billing.usps_bill (eps_tran_id, tracking_number);

-- SHIPPO BILL TABLE (Normalized carrier bill line items)
-- One row per successful label purchase. Only status = 'SUCCESS' rows from delta_shippo_bill.
-- object_created stored as DATETIME2 (Z suffix stripped during Insert_ELT_&_CB.sql).
-- parcel_weight/dimensions and unit columns are NULL when omitted from export.
-- rate_provider = integrated carrier name (e.g. USPS) — used for shipping_method FK resolution.
CREATE TABLE billing.shippo_bill (
    id                      INT IDENTITY(1,1) NOT NULL,
    carrier_bill_id         INT              NULL,
    object_id               NVARCHAR(100)    NOT NULL,   -- Shippo label UUID
    object_created          DATETIME2        NULL,
    tracking_number         NVARCHAR(255)    NULL,
    tracking_status         NVARCHAR(50)     NULL,
    rate_amount             DECIMAL(18,2)    NULL,
    rate_currency           NVARCHAR(10)     NULL,
    rate_provider           NVARCHAR(100)    NULL,       -- Integrated carrier (USPS, FedEx, etc.)
    rate_servicelevel_name  NVARCHAR(255)    NULL,       -- Shipping method name
    rate_servicelevel_token NVARCHAR(255)    NULL,
    rate_carrier_account    NVARCHAR(100)    NULL,
    parcel_weight           DECIMAL(18,4)    NULL,
    parcel_length           DECIMAL(18,4)    NULL,
    parcel_width            DECIMAL(18,4)    NULL,
    parcel_height           DECIMAL(18,4)    NULL,
    parcel_distance_unit    NVARCHAR(10)     NULL,
    parcel_mass_unit        NVARCHAR(10)     NULL,
    created_date            DATETIME2        DEFAULT SYSDATETIME() NOT NULL,
    CONSTRAINT PK_shippo_bill PRIMARY KEY (id),
    CONSTRAINT FK_shippo_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

CREATE NONCLUSTERED INDEX IX_shippo_bill_carrier_bill_id
ON billing.shippo_bill (carrier_bill_id);

CREATE NONCLUSTERED INDEX IX_shippo_bill_object_id
ON billing.shippo_bill (object_id);

CREATE NONCLUSTERED INDEX IX_shippo_bill_tracking_number
ON billing.shippo_bill (tracking_number);

/*
================================================================================
GOLD LAYER TABLES
================================================================================
*/

/*
Note: dbo.carrier table (reference table - assumed to exist in database)
New column added via migration: is_aggregator BIT DEFAULT 0 NULL
  - Identifies if carrier is an aggregator (Eliteworks, EasyPost, Passport, FlavorCloud, Bukuship)
  - NULL/0 = direct carrier (FedEx, UPS, USPS, DHL, Landmark Global)
  - 1 = aggregator

Seed / migration INSERT for Bukuship (run once per environment):
  INSERT INTO dbo.carrier (carrier_name, is_active, is_aggregator)
  SELECT 'Bukuship', 1, 1
  WHERE NOT EXISTS (SELECT 1 FROM dbo.carrier WHERE LOWER(carrier_name) = 'bukuship');

  Bukuship routes through DHL eCommerce and Landmark Global as integrated carriers.
  Both are auto-discovered from CarrierName in billing.bukuship_bill via
  Sync_Reference_Data.sql Block 0 (INSERT-IF-NOT-EXISTS, is_aggregator = 0).
*/

CREATE TABLE billing.carrier_bill ( -- rename to carrier_bill
	carrier_bill_id int IDENTITY(1,1) NOT NULL,
	bill_id int NULL,
	carrier_id int NULL,
	bill_date date NULL,
	total_amount decimal(18,2) NULL,
	num_shipments int NULL,
	reconciled_amount decimal(18,2) NULL,
	discrepancy_amount decimal(18,2) NULL,
	bill_number varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	account_number varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	file_id int NULL,  -- NEW: Links to file_ingestion_tracker for file-based processing
	CONSTRAINT PK__carrier___A6B346871A6B3E58 PRIMARY KEY (carrier_bill_id),
	CONSTRAINT FK_carrier_bill_file_ingestion FOREIGN KEY (file_id) 
		REFERENCES billing.file_ingestion_tracker(file_id)
);

-- Unique constraint: Prevent duplicate invoices per carrier per file
CREATE UNIQUE NONCLUSTERED INDEX UQ_carrier_bill_number_date_carrier_file
ON billing.carrier_bill (bill_number, bill_date, carrier_id, file_id)
WHERE carrier_id IS NOT NULL AND bill_date IS NOT NULL AND file_id IS NOT NULL;

-- Index for carrier-based queries
CREATE NONCLUSTERED INDEX IX_carrier_bill_carrier_id
ON billing.carrier_bill (carrier_id, bill_date);

-- Index for file-based queries (NEW)
CREATE NONCLUSTERED INDEX IX_carrier_bill_file_id
ON billing.carrier_bill (file_id);

-----------------------------------------------------------------------------------------------------------------

-- Carrier Ingestion Tracker Table
-- Purpose: LEGACY - Previously tracked last run timestamp per carrier (replaced by file_ingestion_tracker)
-- Current Usage: May be used by Load_to_gold.sql for backwards compatibility
-- Note: New implementations use file-based tracking via file_ingestion_tracker table
CREATE TABLE billing.carrier_ingestion_tracker (
	carrier_name varchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	last_run_time datetime2 NOT NULL,
	CONSTRAINT PK_carrier_ingestion_tracker PRIMARY KEY (carrier_name)
);

-----------------------------------------------------------------------------------------------------------------

-- File Ingestion Tracker Table (NEW)
-- Purpose: Tracks individual file processing status for parallel cross-carrier processing
-- Usage: Replaces time-based incremental processing with file-based tracking
--        Enables fail-fast duplicate detection and selective file retry
CREATE TABLE billing.file_ingestion_tracker (
	file_id int IDENTITY(1,1) NOT NULL,
	file_name varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	carrier_id int NOT NULL,
	created_at datetime2 DEFAULT sysdatetime() NOT NULL,
	completed_at datetime2 NULL,  -- NULL = in progress/failed/retry, NOT NULL = completed
	CONSTRAINT PK_file_ingestion_tracker PRIMARY KEY (file_id),
	CONSTRAINT FK_file_ingestion_tracker_carrier FOREIGN KEY (carrier_id) 
		REFERENCES dbo.carrier(carrier_id),
	CONSTRAINT UQ_file_ingestion_tracker_file_carrier UNIQUE (file_name, carrier_id)
);

-- Index for completion queries
CREATE NONCLUSTERED INDEX IX_file_ingestion_tracker_completed
ON billing.file_ingestion_tracker (carrier_id, completed_at, created_at);

-----------------------------------------------------------------------------------------------------------------

CREATE TABLE dbo.shipping_method (
	shipping_method_id int NOT NULL,
	carrier_id int NULL,
	method_name nvarchar(510) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	service_level nvarchar(510) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	average_transit_days decimal(18,4) NULL,
	guaranteed_delivery bit NULL,
	is_active bit NULL,
	integrated_carrier_id int NULL,  -- NEW: FK to actual carrier when using aggregator (NULL = direct carrier)
	CONSTRAINT PK__shipping__DCF5023B0C181765 PRIMARY KEY (shipping_method_id),
	CONSTRAINT FK_shipping_method_carrier 
		FOREIGN KEY (carrier_id) 
		REFERENCES dbo.carrier(carrier_id),
	CONSTRAINT FK_shipping_method_integrated_carrier 
		FOREIGN KEY (integrated_carrier_id) 
		REFERENCES dbo.carrier(carrier_id)
);

-- Unique constraint: Prevent duplicate shipping methods for direct carriers
CREATE UNIQUE NONCLUSTERED INDEX UQ_shipping_method_carrier_name
ON dbo.shipping_method (carrier_id, method_name)
WHERE integrated_carrier_id IS NULL;

-- Unique constraint: Prevent duplicate shipping methods for aggregator+carrier combinations
CREATE UNIQUE NONCLUSTERED INDEX UQ_shipping_method_carrier_integrated_method
ON dbo.shipping_method (carrier_id, integrated_carrier_id, method_name)
WHERE integrated_carrier_id IS NOT NULL;

-- Index for carrier-based lookups
CREATE NONCLUSTERED INDEX IX_shipping_method_carrier_active
ON dbo.shipping_method (carrier_id, is_active);

-- Index for integrated carrier lookups
CREATE NONCLUSTERED INDEX IX_shipping_method_integrated_carrier
ON dbo.shipping_method (integrated_carrier_id)
WHERE integrated_carrier_id IS NOT NULL;

-----------------------------------------------------------------------------------------------------------------

CREATE TABLE dbo.charge_types (
	charge_type_id int IDENTITY(1,1) NOT NULL,
	carrier_id int NULL,
	charge_name nvarchar(510) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	freight bit NULL,
	dt bit NULL,
	charge_category_id int NULL,
	markup bit NULL,
	CONSTRAINT PK__charge_t__3BEF5FDF5218DF44 PRIMARY KEY (charge_type_id)
);

-- Unique constraint: Prevent duplicate charge types per carrier
CREATE UNIQUE NONCLUSTERED INDEX UQ_charge_types_carrier_name
ON dbo.charge_types (carrier_id, charge_name);

-- Index for category-based queries
CREATE NONCLUSTERED INDEX IX_charge_types_carrier_category
ON dbo.charge_types (carrier_id, charge_category_id);

-----------------------------------------------------------------------------------------------------------------

CREATE TABLE billing.shipment_charges (
	id bigint IDENTITY(1,1) NOT NULL,
	carrier_id int NOT NULL,
	carrier_bill_id int NOT NULL,
	tracking_number nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	charge_type_id int NOT NULL,
	amount decimal(18,2) NULL,
	shipment_attribute_id bigint NOT NULL,
	created_date datetime2 DEFAULT sysdatetime() NOT NULL,
	CONSTRAINT PK__shipment__charges PRIMARY KEY (id),
	CONSTRAINT FK_shipment_charges_attributes FOREIGN KEY (shipment_attribute_id) 
		REFERENCES billing.shipment_attributes(id)
);

-- Index for FK lookup performance
CREATE NONCLUSTERED INDEX IX_shipment_charges_attribute_id
ON billing.shipment_charges (shipment_attribute_id);

-- Unique constraint: Prevent duplicate charges for same shipment/carrier_bill/charge_type
CREATE UNIQUE NONCLUSTERED INDEX UQ_shipment_charges_bill_tracking_charge
ON billing.shipment_charges (carrier_bill_id, tracking_number, charge_type_id);

-- Index for carrier-based queries
CREATE NONCLUSTERED INDEX IX_shipment_charges_carrier_date
ON billing.shipment_charges (carrier_id, created_date);


-----------------------------------------------------------------------------------------------------------------


CREATE TABLE billing.shipment_attributes (
	id bigint IDENTITY(1,1) NOT NULL,
	carrier_id int NOT NULL,
	shipment_date datetime NULL,
	shipping_method nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	destination_zone varchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	tracking_number nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	billed_weight_oz decimal(18,2) NULL,
	billed_length_in decimal(18,2) NULL,
	billed_width_in decimal(18,2) NULL,
	billed_height_in decimal(18,2) NULL,
	integrated_carrier_id int NULL,  -- NEW: FK to actual carrier when using aggregator
	created_date datetime2 DEFAULT sysdatetime() NOT NULL,
	updated_date datetime2 DEFAULT sysdatetime() NOT NULL
	CONSTRAINT PK__shipment__attribute PRIMARY KEY (id)
);

-- Enforce business key uniqueness to prevent duplicate tracking numbers
CREATE UNIQUE NONCLUSTERED INDEX UQ_shipment_attributes_business_key 
ON billing.shipment_attributes (carrier_id, tracking_number);


-----------------------------------------------------------------------------------------------------------------

CREATE TABLE dbo.carrier_cost_ledger (
	id int IDENTITY(1,1) NOT NULL,
	carrier_invoice_number nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	tracking_number nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	shipment_date datetime NULL,
	shipment_external_id bigint NULL,
	customer_id int NULL,
	carrier_id int NOT NULL,
	shipping_method_id int NULL,
	category nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	cost_item nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	amount decimal(18,2) NOT NULL,
	charge_type_id int NULL,
	shipment_package_id int NULL,
	carrier_bill_id int NULL,
	shipment_attribute_id bigint NULL,  -- NEW: Links to physical shipment data for variance calculation
	fee_id int NULL,
	created_date datetime2 DEFAULT sysdatetime() NOT NULL,
	carrier_invoice_date date NOT NULL,
	is_processed bit DEFAULT 0 NOT NULL,
	has_data bit DEFAULT 0 NULL,
	[status] varchar(30) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	reason nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	note nvarchar(MAX) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	status_updated_at datetime2(0) NULL,
	
	CONSTRAINT PK_carrier_cost_ledger PRIMARY KEY (id),
	
	-- Foreign Key Constraints
	CONSTRAINT FK_carrier_cost_ledger_carrier_bill 
		FOREIGN KEY (carrier_bill_id) 
		REFERENCES billing.carrier_bill(carrier_bill_id),
	
	CONSTRAINT FK_carrier_cost_ledger_charge_types 
		FOREIGN KEY (charge_type_id) 
		REFERENCES dbo.charge_types(charge_type_id),
	
	CONSTRAINT FK_carrier_cost_ledger_shipping_method 
		FOREIGN KEY (shipping_method_id) 
		REFERENCES dbo.shipping_method(shipping_method_id),
	
	CONSTRAINT FK_carrier_cost_ledger_shipment_attributes 
		FOREIGN KEY (shipment_attribute_id) 
		REFERENCES billing.shipment_attributes(id)
);

-- Unique Constraint: Prevent duplicate charges for same invoice/tracking/charge type combination
CREATE UNIQUE NONCLUSTERED INDEX UQ_carrier_cost_ledger_invoice_tracking_charge
ON dbo.carrier_cost_ledger (carrier_bill_id, tracking_number, charge_type_id)
WHERE carrier_bill_id IS NOT NULL AND charge_type_id IS NOT NULL;

-- Note: IX_carrier_cost_ledger_status_date intentionally omitted.
-- The reference design INCLUDEs variance_amount which does not exist in the current schema.

-- Index for shipment attribute FK lookup performance
CREATE NONCLUSTERED INDEX IX_carrier_cost_ledger_shipment_attribute_id
ON dbo.carrier_cost_ledger (shipment_attribute_id);

-----------------------------------------------------------------------------------------------------------------

CREATE TABLE dbo.global_carrier_markups (
	id int IDENTITY(1,1) NOT NULL,
	carrier_id int NOT NULL,
	shipping_method_id int NOT NULL,
	markup decimal(18,4) NULL,
	markup_type nvarchar(20) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	is_active bit DEFAULT 1 NOT NULL,
	created_at datetime2 DEFAULT getdate() NOT NULL,
	updated_at datetime2 DEFAULT getdate() NOT NULL,
	updated_by nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	version int DEFAULT 1 NOT NULL,
	rule_id int NULL,
	parent_id int NULL,
	charge_type_id int NULL,
	zone_id int NULL,
	valid_from datetime2 NULL,
	valid_till datetime2 NULL,
	min_weight decimal(18,4) NULL,
	max_weight decimal(18,4) NULL,
	weight_unit nvarchar(20) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	created_by nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
	charge_category_id int NULL,
	integrated_carrier_id int NULL,
	CONSTRAINT PK__global_carrier_markups PRIMARY KEY (id)
);


-- dbo.global_carrier_markups foreign keys

ALTER TABLE dbo.global_carrier_markups ADD CONSTRAINT FK_global_carrier_markups_integrated_carrier_id 
FOREIGN KEY (integrated_carrier_id) REFERENCES dbo.carrier(carrier_id);

-----------------------------------------------------------------------------------------------------------------

CREATE TABLE dbo.default_markups (
	id int IDENTITY(1,1) NOT NULL,
	markup decimal(18,4) NOT NULL,
	created_at datetime2 DEFAULT getdate() NULL,
	created_by nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NOT NULL,
	deleted_at datetime2 DEFAULT NULL NULL,
	deleted_by nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS DEFAULT NULL NULL,
	CONSTRAINT PK__default___3213E83FA9DCF407 PRIMARY KEY (id)
);

/*
================================================================================
GOLD LAYER VIEWS
================================================================================
*/

-----------------------------------------------------------------------------------------------------------------
-- View: Shipment Summary with Calculated Cost
-----------------------------------------------------------------------------------------------------------------
-- Purpose: Provides shipment attributes with billed_shipping_cost calculated from itemized charges
-- Design: Single source of truth (shipment_charges), view calculates aggregate on-the-fly
-- Performance: Fast via indexed FK relationship (shipment_attribute_id)

CREATE VIEW billing.vw_shipment_summary AS
SELECT 
    sa.id,
    sa.carrier_id,
    sa.tracking_number,
    sa.shipment_date,
    sa.shipping_method,
    sa.destination_zone,
    sa.billed_weight_oz,
    sa.billed_length_in,
    sa.billed_width_in,
    sa.billed_height_in,
    sa.integrated_carrier_id,
    sa.created_date,
    sa.updated_date,
    -- Calculated fields from charges
    ISNULL(SUM(sc.amount), 0) AS billed_shipping_cost,
    COUNT(sc.id) AS charge_count
FROM billing.shipment_attributes sa
LEFT JOIN billing.shipment_charges sc 
    ON sc.shipment_attribute_id = sa.id
GROUP BY 
    sa.id, sa.carrier_id, sa.tracking_number, sa.shipment_date,
    sa.shipping_method, sa.destination_zone, sa.billed_weight_oz,
    sa.billed_length_in, sa.billed_width_in, sa.billed_height_in,
    sa.integrated_carrier_id, sa.created_date, sa.updated_date;

-----------------------------------------------------------------------------------------------------------------
-- View: FedEx Charges (Unpivot)
-----------------------------------------------------------------------------------------------------------------
-- Purpose: Unpivots FedEx bill wide format (50 charge columns) into narrow format
-- Design: Uses OUTER APPLY to unpivot charge description/amount pairs
-- Usage: Used by Insert_Unified_tables.sql to map charges to shipment_charges table

CREATE VIEW billing.vw_FedExCharges AS
SELECT
    fb.carrier_bill_id,
    fb.invoice_number,
    fb.express_or_ground_tracking_id,
    fb.created_date,
    cb.file_id,  -- NEW: For file-based filtering
    v.charge_type,
    v.charge_amount
FROM billing.fedex_bill fb
JOIN billing.carrier_bill cb ON cb.carrier_bill_id = fb.carrier_bill_id  -- NEW: Join for file_id
OUTER APPLY (
    VALUES
        ('Transportation Charge', fb.[Transportation Charge Amount]),
        (fb.[Tracking ID Charge Description], fb.[Tracking ID Charge Amount]),
        (fb.[Tracking ID Charge Description_1], fb.[Tracking ID Charge Amount_1]),
        (fb.[Tracking ID Charge Description_2], fb.[Tracking ID Charge Amount_2]),
        (fb.[Tracking ID Charge Description_3], fb.[Tracking ID Charge Amount_3]),
        (fb.[Tracking ID Charge Description_4], fb.[Tracking ID Charge Amount_4]),
        (fb.[Tracking ID Charge Description_5], fb.[Tracking ID Charge Amount_5]),
        (fb.[Tracking ID Charge Description_6], fb.[Tracking ID Charge Amount_6]),
        (fb.[Tracking ID Charge Description_7], fb.[Tracking ID Charge Amount_7]),
        (fb.[Tracking ID Charge Description_8], fb.[Tracking ID Charge Amount_8]),
        (fb.[Tracking ID Charge Description_9], fb.[Tracking ID Charge Amount_9]),
        (fb.[Tracking ID Charge Description_10], fb.[Tracking ID Charge Amount_10]),
        (fb.[Tracking ID Charge Description_11], fb.[Tracking ID Charge Amount_11]),
        (fb.[Tracking ID Charge Description_12], fb.[Tracking ID Charge Amount_12]),
        (fb.[Tracking ID Charge Description_13], fb.[Tracking ID Charge Amount_13]),
        (fb.[Tracking ID Charge Description_14], fb.[Tracking ID Charge Amount_14]),
        (fb.[Tracking ID Charge Description_15], fb.[Tracking ID Charge Amount_15]),
        (fb.[Tracking ID Charge Description_16], fb.[Tracking ID Charge Amount_16]),
        (fb.[Tracking ID Charge Description_17], fb.[Tracking ID Charge Amount_17]),
        (fb.[Tracking ID Charge Description_18], fb.[Tracking ID Charge Amount_18]),
        (fb.[Tracking ID Charge Description_19], fb.[Tracking ID Charge Amount_19]),
        (fb.[Tracking ID Charge Description_20], fb.[Tracking ID Charge Amount_20]),
        (fb.[Tracking ID Charge Description_21], fb.[Tracking ID Charge Amount_21]),
        (fb.[Tracking ID Charge Description_22], fb.[Tracking ID Charge Amount_22]),
        (fb.[Tracking ID Charge Description_23], fb.[Tracking ID Charge Amount_23]),
        (fb.[Tracking ID Charge Description_24], fb.[Tracking ID Charge Amount_24]),
        (fb.[Tracking ID Charge Description_25], fb.[Tracking ID Charge Amount_25]),
        (fb.[Tracking ID Charge Description_26], fb.[Tracking ID Charge Amount_26]),
        (fb.[Tracking ID Charge Description_27], fb.[Tracking ID Charge Amount_27]),
        (fb.[Tracking ID Charge Description_28], fb.[Tracking ID Charge Amount_28]),
        (fb.[Tracking ID Charge Description_29], fb.[Tracking ID Charge Amount_29]),
        (fb.[Tracking ID Charge Description_30], fb.[Tracking ID Charge Amount_30]),
        (fb.[Tracking ID Charge Description_31], fb.[Tracking ID Charge Amount_31]),
        (fb.[Tracking ID Charge Description_32], fb.[Tracking ID Charge Amount_32]),
        (fb.[Tracking ID Charge Description_33], fb.[Tracking ID Charge Amount_33]),
        (fb.[Tracking ID Charge Description_34], fb.[Tracking ID Charge Amount_34]),
        (fb.[Tracking ID Charge Description_35], fb.[Tracking ID Charge Amount_35]),
        (fb.[Tracking ID Charge Description_36], fb.[Tracking ID Charge Amount_36]),
        (fb.[Tracking ID Charge Description_37], fb.[Tracking ID Charge Amount_37]),
        (fb.[Tracking ID Charge Description_38], fb.[Tracking ID Charge Amount_38]),
        (fb.[Tracking ID Charge Description_39], fb.[Tracking ID Charge Amount_39]),
        (fb.[Tracking ID Charge Description_40], fb.[Tracking ID Charge Amount_40]),
        (fb.[Tracking ID Charge Description_41], fb.[Tracking ID Charge Amount_41]),
        (fb.[Tracking ID Charge Description_42], fb.[Tracking ID Charge Amount_42]),
        (fb.[Tracking ID Charge Description_43], fb.[Tracking ID Charge Amount_43]),
        (fb.[Tracking ID Charge Description_44], fb.[Tracking ID Charge Amount_44]),
        (fb.[Tracking ID Charge Description_45], fb.[Tracking ID Charge Amount_45]),
        (fb.[Tracking ID Charge Description_46], fb.[Tracking ID Charge Amount_46]),
        (fb.[Tracking ID Charge Description_47], fb.[Tracking ID Charge Amount_47]),
        (fb.[Tracking ID Charge Description_48], fb.[Tracking ID Charge Amount_48]),
        (fb.[Tracking ID Charge Description_49], fb.[Tracking ID Charge Amount_49]),
        (fb.[Tracking ID Charge Description_50], fb.[Tracking ID Charge Amount_50])
) v (charge_type, charge_amount)
WHERE NULLIF(v.charge_type, '') IS NOT NULL
  AND v.charge_amount IS NOT NULL
  AND v.charge_amount <> 0;

-----------------------------------------------------------------------------------------------------------------
-- View: DHL Charges (Unpivot)
-----------------------------------------------------------------------------------------------------------------
-- Purpose: Unpivots DHL bill wide format (38 charge columns) into narrow format
-- Design: Uses OUTER APPLY to unpivot static charge column/amount pairs
-- Usage: Used by Sync_Reference_Data.sql and Insert_Unified_tables.sql

CREATE VIEW billing.vw_DHLCharges
AS
SELECT
    dhl.carrier_bill_id,
    dhl.invoice_number,
    CASE
        WHEN NULLIF(TRIM(dhl.recipient_country), '') IS NULL
            OR UPPER(TRIM(dhl.recipient_country)) = 'US'
            THEN dhl.domestic_tracking_number
        ELSE dhl.international_tracking_number
    END AS tracking_number,
    dhl.created_date,
    cb.file_id,
    v.charge_type,
    v.charge_amount
FROM billing.dhl_bill dhl
JOIN billing.carrier_bill cb ON cb.carrier_bill_id = dhl.carrier_bill_id
OUTER APPLY (
    VALUES
        (N'Transportation Cost',            dhl.transportation_cost),
        (N'Workshare Dropoff',              dhl.workshare_dropoff),
        (N'Workshare Sort',                 dhl.workshare_sort),
        (N'Workshare Stamp',                dhl.workshare_stamp),
        (N'Workshare Machine',              dhl.workshare_machine),
        (N'Workshare Manifest',             dhl.workshare_manifest),
        (N'Workshare Bpm',                  dhl.workshare_bpm),
        (N'Surcharge Content Endorse',      dhl.surcharge_content_endorse),
        (N'Surcharge Unassignable Add',     dhl.surcharge_unassignable_add),
        (N'Surcharge Special Handling',     dhl.surcharge_special_handling),
        (N'Surcharge Late Arrival',         dhl.surcharge_late_arrival),
        (N'Surcharge Usps Qualif',          dhl.surcharge_usps_qualif),
        (N'Surcharge Client Srd',           dhl.surcharge_client_srd),
        (N'Non-Qualified Dim',              dhl.non_qualified_dimensional_charges),
        (N'Returned Mail Unassignable',     dhl.returned_mail_unassignable),
        (N'Returned Mail Unprocessable',    dhl.returned_mail_unprocessable),
        (N'Returned Mail Recall',           dhl.returned_mail_recall),
        (N'Returned Mail Duplicate',        dhl.returned_mail_duplicate),
        (N'Returned Mail Cont Assur',       dhl.returned_mail_cont_assur),
        (N'Returned Mail Move Update',      dhl.returned_mail_move_update),
        (N'Gst Tax',                        dhl.gst_tax),
        (N'Hst Tax',                        dhl.hst_tax),
        (N'Pst Tax',                        dhl.pst_tax),
        (N'Vat Tax',                        dhl.vat_tax),
        (N'Duties',                         dhl.duties),
        (N'Other Tax',                      dhl.other_tax),
        (N'Returned Mail Paper Invoice',    dhl.returned_mail_paper_invoice),
        (N'Returned Mail Screening',        dhl.returned_mail_screening),
        (N'Returned Mail Non Auto Flats',   dhl.returned_mail_non_auto_flats),
        (N'Xb Customs Surcharge',           dhl.xb_customs_surcharge),
        (N'Fuel Surcharge',                 dhl.fuel_surcharge_amount),
        (N'Min Pickup Charge',              dhl.min_pickup_charge),
        (N'Peak Surcharge',                 dhl.peak_surcharge),
        (N'Broker Fee',                     dhl.broker_fee),
        (N'Extra Length Surcharge',         dhl.extra_length_surcharge),
        (N'Extra Volume Surcharge',         dhl.extra_volume_surcharge),
        (N'Delivery Area Surcharge',        dhl.delivery_area_surcharge_amount),
        (N'Dangerous Goods Charge',         dhl.dangerous_goods_charge)
) v (charge_type, charge_amount)
WHERE v.charge_amount IS NOT NULL
  AND v.charge_amount <> 0;

-----------------------------------------------------------------------------------------------------------------
-- View: Reconciliation Variance Analysis
-----------------------------------------------------------------------------------------------------------------
-- Purpose: Identifies cost and weight variances between WMS and carrier billed amounts
-- Design: Multi-stage CTE approach with gated variance logic (weight only flagged if cost is exception)
-- Usage: Reconciliation dashboard and exception reporting
-- Note: References shipment_package table (WMS source data)

CREATE VIEW dbo.vw_recon_variance AS
WITH standardized_weights AS (
    SELECT 
        shipment_package_id,
        tracking_number,
        -- Standardize units for the audit
        CEILING(actual_weight_oz / 16.0) AS actual_weight_lb,
        billed_weight_oz / 16.0 AS billed_weight_lb,
        billed_weight_oz,
        CEILING(actual_weight_oz) AS actual_weight_oz,
        wms_shipping_cost,
        billed_shipping_cost 
    FROM shipment_package
),
cost_audit AS (
    SELECT 
        *,
        CASE 
            WHEN [billed_shipping_cost] > [wms_shipping_cost] * 1.1 OR [billed_shipping_cost] < [wms_shipping_cost] * 0.9 THEN 1 
            ELSE 0 
        END AS is_cost_exception,
        CASE 
            WHEN [billed_shipping_cost] > [wms_shipping_cost] * 1.1 THEN 'cost_high' 
            WHEN [billed_shipping_cost] < [wms_shipping_cost] * 0.9 THEN 'cost_low' 
            ELSE 'Normal' 
        END AS cost_exception_type,
        CONVERT(DECIMAL(10,2), [billed_shipping_cost] - [wms_shipping_cost]) AS cost_variance_amount
    FROM standardized_weights
),
weight_audit AS (
    SELECT
        *,
        -- 1. Weight Exception Flag (Gated by is_cost_exception)
        CASE 
            WHEN is_cost_exception = 0 THEN 0 -- If cost is normal, weight is ignored
            WHEN billed_weight_oz < 16 THEN
                CASE 
                    WHEN billed_weight_oz > (actual_weight_oz * 1.1) OR billed_weight_oz < (actual_weight_oz * 0.9) THEN 1 
                    ELSE 0 
                END
            ELSE
                CASE 
                    WHEN billed_weight_lb > (actual_weight_lb * 1.1) OR billed_weight_lb < (actual_weight_lb * 0.9) THEN 1 
                    ELSE 0 
                END
        END AS is_weight_exception,

        -- 2. Exception Type (Gated by is_cost_exception)
        CASE 
            WHEN is_cost_exception = 0 THEN 'Normal' -- If cost is normal, type is Normal
            WHEN billed_weight_oz < 16 THEN
                CASE 
                    WHEN billed_weight_oz > (actual_weight_oz * 1.1) THEN 'weight_high' 
                    WHEN billed_weight_oz < (actual_weight_oz * 0.9) THEN 'weight_low' 
                    ELSE 'Normal' 
                END
            ELSE
                CASE 
                    WHEN billed_weight_lb > (actual_weight_lb * 1.1) THEN 'weight_high' 
                    WHEN billed_weight_lb < (actual_weight_lb * 0.9) THEN 'weight_low' 
                    ELSE 'Normal' 
                END
        END AS weight_exception_type,

        -- 3. Weight Variance Percent (Always calculated for data visibility)
        CASE 
            WHEN ISNULL(actual_weight_oz, 0) = 0 THEN 100.0
            WHEN billed_weight_oz < 16 THEN
                CAST(((billed_weight_oz - actual_weight_oz) / CAST(NULLIF(actual_weight_oz, 0) AS FLOAT)) * 100 AS DECIMAL(10,2))
            ELSE
                CAST(((billed_weight_lb - actual_weight_lb) / CAST(NULLIF(actual_weight_lb, 0) AS FLOAT)) * 100 AS DECIMAL(10,2))
        END AS weight_variance_percent
    FROM cost_audit
)

-----------------------------------------------------------------------------------------------------------------
-- Service Charges: Make carrier_id nullable on shipment_attributes
-- Required for the sentinel row (tracking_number = 'Service_charges', carrier_id = NULL)
-----------------------------------------------------------------------------------------------------------------
ALTER TABLE billing.shipment_attributes
ALTER COLUMN carrier_id INT NULL;

-- Seed the sentinel row for invoice-level (null-tracking) charges
-- One permanent row; all null-tracking charges across all carriers point to this id via FK.
INSERT INTO billing.shipment_attributes (carrier_id, tracking_number, created_date, updated_date)
VALUES (NULL, 'Service_charges', GETUTCDATE(), GETUTCDATE());

-----------------------------------------------------------------------------------------------------------------
-- GOFO Carrier: Staging, Normalized, and Charges View
-- GOFO invoices per shipment only (no account-level charges) -- no Service_charges sentinel needed.
-- Invoice number and bill date are not derived from body columns (never present in any data row,
-- regardless of format version). Instead they're extracted from the row-1 metadata line via an ADF
-- Lookup activity + dynamic content expressions, and passed into Insert_ELT_&_CB.sql as
-- @Invoice_Number / @Bill_Date. See gofo_transform/Attribute_fetch.md.
-- A-scan Date: present in the current/latest GOFO file format (used for shipment_date); absent in
-- older-format files on hand, which are not expected going forward.
-----------------------------------------------------------------------------------------------------------------

CREATE TABLE billing.delta_gofo_bill (
    [Customer ID]                VARCHAR(50)  NULL,
    [Customer Name]              VARCHAR(255) NULL,
    [Tracking Number]             VARCHAR(255) NULL,
    [Order Number]                VARCHAR(255) NULL,
    [A-scan Date]                 VARCHAR(50)  NULL,
    [Delivery Date]               VARCHAR(50)  NULL,
    [Reference1]                  VARCHAR(255) NULL,
    [Reference2]                  VARCHAR(255) NULL,
    [Product]                     VARCHAR(255) NULL,
    [Prealerted Hub]              VARCHAR(50)  NULL,
    [Injection Hub]               VARCHAR(50)  NULL,
    [Destination State]           VARCHAR(100) NULL,
    [Zip Code]                    VARCHAR(20)  NULL,
    [Zone]                        VARCHAR(20)  NULL,
    [Actual weight (lbs)]         VARCHAR(50)  NULL,
    [Invoicing weight (lbs)]      VARCHAR(50)  NULL,
    [Dimensions (inch)]           VARCHAR(50)  NULL,   -- "L*W*H", e.g. "8.000*4.500*4.000"
    [Delivery Fee]                VARCHAR(50)  NULL,
    [Overweight Fees]             VARCHAR(50)  NULL,
    [Oversized Fees]              VARCHAR(50)  NULL,
    [Return Fees]                 VARCHAR(50)  NULL,
    [Remote Area Fees]            VARCHAR(50)  NULL,
    [Fuel Surcharges]             VARCHAR(50)  NULL,
    [Delivery Area Fees]          VARCHAR(50)  NULL,
    [Additional Interception Fees] VARCHAR(50) NULL,
    [Relabelling Fee]             VARCHAR(50)  NULL,
    [Return Reship FEE]           VARCHAR(50)  NULL,
    [Credit for Delivery Fees]    VARCHAR(50)  NULL,
    [Credit for Order Value]      VARCHAR(50)  NULL,
    [Other]                       VARCHAR(50)  NULL,
    [Total]                       VARCHAR(50)  NULL,
    [Remarks]                     VARCHAR(500) NULL
);

CREATE TABLE billing.gofo_bill (
    id int IDENTITY(1,1) NOT NULL,
    carrier_bill_id int NULL,
    customer_id nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    customer_name nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    tracking_number nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    order_number nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    ascan_date date NULL,
    delivery_date date NULL,
    product nvarchar(255) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,        -- blank -> 'GOFO Parcel Pickup'
    prealerted_hub nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    injection_hub nvarchar(50) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    destination_state nvarchar(100) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    zip_code nvarchar(20) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    [zone] nvarchar(20) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    actual_weight_lbs decimal(18,2) NULL,
    invoicing_weight_lbs decimal(18,2) NULL,
    dim_length_in decimal(18,2) NULL,
    dim_width_in decimal(18,2) NULL,
    dim_height_in decimal(18,2) NULL,
    delivery_fee decimal(18,2) NULL,
    overweight_fees decimal(18,2) NULL,
    oversized_fees decimal(18,2) NULL,
    return_fees decimal(18,2) NULL,
    remote_area_fees decimal(18,2) NULL,
    fuel_surcharges decimal(18,2) NULL,
    delivery_area_fees decimal(18,2) NULL,
    additional_interception_fees decimal(18,2) NULL,
    relabelling_fee decimal(18,2) NULL,
    return_reship_fee decimal(18,2) NULL,
    credit_for_delivery_fees decimal(18,2) NULL,
    credit_for_order_value decimal(18,2) NULL,
    other_fee decimal(18,2) NULL,
    total_amount decimal(18,2) NULL,
    remarks nvarchar(500) COLLATE SQL_Latin1_General_CP1_CI_AS NULL,
    created_date datetime2 DEFAULT sysdatetime() NOT NULL,

    CONSTRAINT PK_gofo_bill PRIMARY KEY (id),
    CONSTRAINT FK_gofo_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- No unpivot view for GOFO charges: the 13 charge columns are fixed and known at design
-- time (unlike FedEx's genuinely dynamic/pivoted charge-to-column mapping, which is why
-- vw_FedExCharges exists). The OUTER APPLY (VALUES ...) unpivot is inlined directly in
-- Sync_Reference_Data.sql and Insert_Unified_tables.sql instead.

CREATE TABLE billing.delta_uniuni_bill (
    [Document Number]               VARCHAR(255) NULL,
    [Invoice Number]                VARCHAR(255) NULL,
    [Invoice Time]                  VARCHAR(255) NULL,
    [GUID]                          VARCHAR(255) NULL,
    [Merchant Reference Number]     VARCHAR(255) NULL,
    [Tracking Number]               VARCHAR(255) NULL,
    [Parent Merchant ID]            VARCHAR(255) NULL,
    [Merchant ID]                   VARCHAR(255) NULL,
    [Merchant Name]                 VARCHAR(255) NULL,
    [Currency]                      VARCHAR(255) NULL,
    [Base Fee]                      VARCHAR(255) NULL,
    [Discount Fee]                  VARCHAR(255) NULL,
    [Discount Percentage]           VARCHAR(255) NULL,
    [Billed Fee]                    VARCHAR(255) NULL,
    [Signature Fee]                 VARCHAR(255) NULL,
    [Pickup Fee]                    VARCHAR(255) NULL,
    [Over Dimension Fee]            VARCHAR(255) NULL,
    [Over Max Size Fee]             VARCHAR(255) NULL,
    [Over-weight Fee]               VARCHAR(255) NULL,
    [Fuel Surcharge]                VARCHAR(255) NULL,
    [Peak Season Surcharge]         VARCHAR(255) NULL,
    [Delivery Area Surcharge]       VARCHAR(255) NULL,
    [Delivery Area Surcharge Extend] VARCHAR(255) NULL,
    [Truck Fee]                     VARCHAR(255) NULL,
    [Relabel Fee]                   VARCHAR(255) NULL,
    [Return Fee]                    VARCHAR(255) NULL,
    [Miscellaneous Fee]             VARCHAR(255) NULL,
    [Credit]                        VARCHAR(255) NULL,
    [Approved Claim]                VARCHAR(255) NULL,
    [Credit Card Surcharge]         VARCHAR(255) NULL,
    [Total Billed Amount]           VARCHAR(255) NULL,
    [Induction Facility]            VARCHAR(255) NULL,
    [Induction Facility ZipCode]    VARCHAR(255) NULL,
    [Consignee Address]             VARCHAR(255) NULL,
    [Destination Facility]          VARCHAR(255) NULL,
    [Destination ZipCode]           VARCHAR(255) NULL,
    [Channel Code]                  VARCHAR(255) NULL,
    [Zone]                          VARCHAR(255) NULL,
    [Manifest Billing]              VARCHAR(255) NULL,
    [Billable Weight]               VARCHAR(255) NULL,
    [Billable Weight UOM]           VARCHAR(255) NULL,
    [Scaled Weight]                 VARCHAR(255) NULL,
    [Scaled Weight UOM]             VARCHAR(255) NULL,
    [Manifested Weight(lb/oz)]      VARCHAR(255) NULL,
    [Manifested Weight UOM(lb/oz)]  VARCHAR(255) NULL,
    [Manifested Weight]             VARCHAR(255) NULL,
    [Manifested Weight UOM]         VARCHAR(255) NULL,
    [IS Rated As DIM Weight]        VARCHAR(255) NULL,
    [DIM Factor]                    VARCHAR(255) NULL,
    [Dim Weight(lbs)]               VARCHAR(255) NULL,
    [Dim Weight UOM(lbs)]           VARCHAR(255) NULL,
    [Dim Weight]                    VARCHAR(255) NULL,
    [Dim Weight UOM]                VARCHAR(255) NULL,
    [Package Length]                VARCHAR(255) NULL,
    [Package Width]                 VARCHAR(255) NULL,
    [Package Height]                VARCHAR(255) NULL,
    [Package DIM UOM]               VARCHAR(255) NULL,
    [Shipping Order Created Time]   VARCHAR(255) NULL,
    [Induction Time]                VARCHAR(255) NULL,
    [Billable Time]                 VARCHAR(255) NULL,
    [GUID Created Time]             VARCHAR(255) NULL,
    [Shipped Time]                  VARCHAR(255) NULL,
    [Delivered Time]                VARCHAR(255) NULL,
    [Service Type]                  VARCHAR(255) NULL
);

CREATE TABLE billing.uniuni_bill (
    id                              INT IDENTITY(1,1) NOT NULL,
    invoice_time                    DATE             NOT NULL,
    invoice_number                  BIGINT           NOT NULL,
    tracking_number                 NVARCHAR(50)     NOT NULL,
    total_billed_amount             DECIMAL(18,2)    NULL,
    billable_weight                 DECIMAL(18,4)    NULL,
    billable_weight_uom             NVARCHAR(10)     NULL,
    scaled_weight                   DECIMAL(18,4)    NULL,
    scaled_weight_uom               NVARCHAR(10)     NULL,
    dim_weight                      DECIMAL(18,4)    NULL,
    dim_weight_uom                  NVARCHAR(10)     NULL,
    [zone]                          INT              NULL,
    induction_facility_zipcode      INT              NULL,
    dim_length                      DECIMAL(18,4)    NULL,
    dim_width                       DECIMAL(18,4)    NULL,
    dim_height                      DECIMAL(18,4)    NULL,
    package_dim_uom                 NVARCHAR(10)     NULL,
    service_type                    NVARCHAR(255)    NULL,
    shipment_date                   DATE             NULL,
    induction_time                  DATE             NULL,
    base_fee                        DECIMAL(10,2)    NOT NULL,
    discount_fee                    DECIMAL(10,2)    NULL,
    billed_fee                      DECIMAL(10,2)    NULL,
    signature_fee                   DECIMAL(10,2)    NULL,
    pickup_fee                      DECIMAL(10,2)    NULL,
    over_dimension_fee              DECIMAL(10,2)    NULL,
    over_max_size_fee               DECIMAL(10,2)    NULL,
    over_weight_fee                 DECIMAL(10,2)    NULL,
    fuel_surcharge                  DECIMAL(10,2)    NULL,
    peak_season_surcharge           DECIMAL(10,2)    NULL,
    delivery_area_surcharge         DECIMAL(10,2)    NULL,
    delivery_area_surcharge_extend  DECIMAL(10,2)    NULL,
    truck_fee                       DECIMAL(10,2)    NULL,
    relabel_fee                     DECIMAL(10,2)    NULL,
    return_fee                      DECIMAL(10,2)    NULL,
    miscellaneous_fee               DECIMAL(10,2)    NULL,
    credit_card_surcharge           DECIMAL(10,2)    NULL,
    credit                          DECIMAL(10,2)    NULL,
    approved_claim                  DECIMAL(10,2)    NULL,
    carrier_bill_id                 INT              NULL,
    created_date                    DATETIME2        DEFAULT sysdatetime() NOT NULL,

    CONSTRAINT PK_uniuni_bill PRIMARY KEY (id),
    CONSTRAINT FK_uniuni_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Shiptrac: direct carrier (USPS reseller behind the scenes). Narrow 33-column CSV,
-- one row per shipment. No account-level/invoice-level charges observed in the
-- sample; the service_charges sentinel-join pattern can be added later if such
-- rows appear.
CREATE TABLE billing.delta_shiptrac_bill (
    [Invoice Number]                     VARCHAR(255) NULL,
    [Account]                            VARCHAR(255) NULL,
    [Invoice date]                       VARCHAR(255) NULL,
    [Due date]                           VARCHAR(255) NULL,
    [Total Invoice (USD)]                VARCHAR(255) NULL,
    [Tracking Number]                    VARCHAR(255) NULL,
    [Pickup Location]                    VARCHAR(255) NULL,
    [Client]                             VARCHAR(255) NULL,
    [Reference]                          VARCHAR(255) NULL,
    [Date Label Created]                 VARCHAR(255) NULL,
    [Shipping service]                   VARCHAR(255) NULL,
    [Order Status]                       VARCHAR(255) NULL,
    [Zone]                               VARCHAR(255) NULL,
    [Base Rate (USD)]                    VARCHAR(255) NULL,
    [Delivery Area Surcharge(DAS) (USD)] VARCHAR(255) NULL,
    [Fuel Surcharge (USD)]               VARCHAR(255) NULL,
    [Additional Surcharges (USD)]        VARCHAR(255) NULL,
    [Additional Surcharge Details]       VARCHAR(255) NULL,
    [Total Charge (USD)]                 VARCHAR(255) NULL,
    [Length]                             VARCHAR(255) NULL,
    [Width]                              VARCHAR(255) NULL,
    [Height]                             VARCHAR(255) NULL,
    [Entered Weight]                     VARCHAR(255) NULL,
    [Billable Weight]                    VARCHAR(255) NULL,
    [Weight Units]                       VARCHAR(255) NULL,
    [Address line 1]                     VARCHAR(255) NULL,
    [Address line 2]                     VARCHAR(255) NULL,
    [City]                               VARCHAR(255) NULL,
    [State]                              VARCHAR(255) NULL,
    [Pincode]                            VARCHAR(255) NULL,
    [Date of Charge]                     VARCHAR(255) NULL,
    [Warehouse]                          VARCHAR(255) NULL,
    [Charge Type]                        VARCHAR(255) NULL
);

CREATE TABLE billing.shiptrac_bill (
    id                              INT IDENTITY(1,1) NOT NULL,
    carrier_bill_id                 INT              NOT NULL,
    tracking_number                 NVARCHAR(255)    NOT NULL,
    reference                       NVARCHAR(255)    NULL,
    shipping_service                NVARCHAR(255)    NULL,
    [zone]                          VARCHAR(50)      NULL,
    date_label_created              DATE             NULL,
    date_of_charge                  DATE             NULL,
    base_rate                       DECIMAL(18,4)    NULL,
    das_amount                      DECIMAL(18,4)    NULL,
    fuel_surcharge                  DECIMAL(18,4)    NULL,
    additional_surcharges           DECIMAL(18,4)    NULL,
    additional_surcharge_details    NVARCHAR(500)    NULL,
    total_charge                    DECIMAL(18,4)    NULL,
    length                          DECIMAL(18,2)    NULL,
    width                           DECIMAL(18,2)    NULL,
    height                          DECIMAL(18,2)    NULL,
    entered_weight                  DECIMAL(18,4)    NULL,
    billable_weight                 DECIMAL(18,4)    NULL,
    weight_units                    VARCHAR(10)      NULL,
    address_line_1                  NVARCHAR(255)    NULL,
    address_line_2                  NVARCHAR(255)    NULL,
    city                            NVARCHAR(100)    NULL,
    [state]                         VARCHAR(10)      NULL,
    pincode                         VARCHAR(20)      NULL,
    created_date                    DATETIME2        DEFAULT sysdatetime() NOT NULL,

    CONSTRAINT PK_shiptrac_bill PRIMARY KEY (id),
    CONSTRAINT FK_shiptrac_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

-- Ontrac: direct regional parcel carrier. Wide format (71 columns, 31 surcharge columns).
-- Weight already in lbs, dimensions already in inches — no unit columns in CSV.
-- Service Charge is the only freight line; everything else is a surcharge / accessorial.
-- Supports the service_charges sentinel-join pattern for any account-level rows
-- (none seen in sample, but kept for forward compatibility).
--
-- Seed INSERT for dbo.carrier (run once per environment):
--   INSERT INTO dbo.carrier (carrier_name, is_active, is_aggregator)
--   SELECT 'Ontrac', 1, 0
--   WHERE NOT EXISTS (SELECT 1 FROM dbo.carrier WHERE LOWER(carrier_name) = 'ontrac');
CREATE TABLE billing.delta_ontrac_bill (
    [Invoice Number]                        VARCHAR(255) NULL,
    [Billing Date]                          VARCHAR(255) NULL,
    [Ontrac Destination Facility Code]      VARCHAR(255) NULL,
    [Reference1]                            VARCHAR(255) NULL,
    [Reference2]                            VARCHAR(255) NULL,
    [Customer Order Number]                 VARCHAR(255) NULL,
    [3RD Party Account Number]              VARCHAR(255) NULL,
    [Tracking Number]                       VARCHAR(255) NULL,
    [Shipper Company Name]                  VARCHAR(255) NULL,
    [Shipper Street]                        VARCHAR(255) NULL,
    [Shipper City]                          VARCHAR(255) NULL,
    [Shipper State]                         VARCHAR(255) NULL,
    [Shipper Country]                       VARCHAR(255) NULL,
    [Shipper Postalcode]                    VARCHAR(255) NULL,
    [Destination Contact]                   VARCHAR(255) NULL,
    [Destination Street]                    VARCHAR(255) NULL,
    [Destination City]                      VARCHAR(255) NULL,
    [Destination State]                     VARCHAR(255) NULL,
    [Destination Country]                   VARCHAR(255) NULL,
    [Destination Postalcode]                VARCHAR(255) NULL,
    [Service Code]                          VARCHAR(255) NULL,
    [Zone]                                  VARCHAR(255) NULL,
    [Return to Sender]                      VARCHAR(255) NULL,
    [Residential]                           VARCHAR(255) NULL,
    [Irregular Category]                    VARCHAR(255) NULL,
    [Proof of Delivery Name]                VARCHAR(255) NULL,
    [Proof of Delivery DateTime]            VARCHAR(255) NULL,
    [First Scan Date Time]                  VARCHAR(255) NULL,
    [Customer Account]                      VARCHAR(255) NULL,
    [Injection Postalcode]                  VARCHAR(255) NULL,
    [Weight(lbs)]                           VARCHAR(255) NULL,
    [Length(in)]                            VARCHAR(255) NULL,
    [Width(in)]                             VARCHAR(255) NULL,
    [Height(in)]                            VARCHAR(255) NULL,
    [Billed Weight (lbs)]                   VARCHAR(255) NULL,
    [Billed Length(in)]                     VARCHAR(255) NULL,
    [Billed Width(in)]                      VARCHAR(255) NULL,
    [Billed Height(in)]                     VARCHAR(255) NULL,
    [DIM Factor]                            VARCHAR(255) NULL,
    [Weight Source]                         VARCHAR(255) NULL,
    [Total Charges]                         VARCHAR(255) NULL,
    [Service Charge]                        VARCHAR(255) NULL,
    [Address Correction Surcharge]          VARCHAR(255) NULL,
    [Delivery Intervention Required]        VARCHAR(255) NULL,
    [Extra Piece Surcharge]                 VARCHAR(255) NULL,
    [Residential Surcharge]                 VARCHAR(255) NULL,
    [Delivery Area Surcharge]               VARCHAR(255) NULL,
    [Extended Area Surcharge]               VARCHAR(255) NULL,
    [Partner Delivery Surcharge]            VARCHAR(255) NULL,
    [Additional Handling Surcharge]         VARCHAR(255) NULL,
    [Large Package Surcharge]               VARCHAR(255) NULL,
    [Over Maximum Limits Surcharge]         VARCHAR(255) NULL,
    [Signature Required]                    VARCHAR(255) NULL,
    [Adult Signature Required]              VARCHAR(255) NULL,
    [Relabel Surcharge]                     VARCHAR(255) NULL,
    [Weekend Surcharge]                     VARCHAR(255) NULL,
    [Demand Surcharge]                      VARCHAR(255) NULL,
    [Demand Additional Handling Surcharge]  VARCHAR(255) NULL,
    [Demand Large Package Surcharge]        VARCHAR(255) NULL,
    [Demand Over Maximum Limits Surcharge]  VARCHAR(255) NULL,
    [On Call Pickup]                        VARCHAR(255) NULL,
    [Scheduled Pickup]                      VARCHAR(255) NULL,
    [Declared Value]                        VARCHAR(255) NULL,
    [Shipping Charge Correction Audit Fee]  VARCHAR(255) NULL,
    [Volume Rebate]                         VARCHAR(255) NULL,
    [Volume Rebate 2]                       VARCHAR(255) NULL,
    [Volume Rebate 3]                       VARCHAR(255) NULL,
    [Late Fee]                              VARCHAR(255) NULL,
    [Missing PLD]                           VARCHAR(255) NULL,
    [Other Adjustments]                     VARCHAR(255) NULL,
    [Miscellaneous Charges]                 VARCHAR(255) NULL,
    [Fuel Surcharge]                        VARCHAR(255) NULL
);

CREATE TABLE billing.ontrac_bill (
    id                                   INT IDENTITY(1,1) NOT NULL,
    invoice_number                       VARCHAR(50)      NOT NULL,
    billing_date                         DATE             NULL,
    destination_facility_code            VARCHAR(10)      NULL,
    reference1                           VARCHAR(100)     NULL,
    reference2                           VARCHAR(100)     NULL,
    customer_order_number                VARCHAR(100)     NULL,
    third_party_account_number           VARCHAR(50)      NULL,
    tracking_number                      VARCHAR(50)      NULL,
    shipper_company_name                 NVARCHAR(255)    NULL,
    shipper_street                       NVARCHAR(255)    NULL,
    shipper_city                         NVARCHAR(100)    NULL,
    shipper_state                        VARCHAR(10)      NULL,
    shipper_country                      VARCHAR(10)      NULL,
    shipper_postalcode                   VARCHAR(20)      NULL,
    destination_contact                  NVARCHAR(255)    NULL,
    destination_street                   NVARCHAR(255)    NULL,
    destination_city                     NVARCHAR(100)    NULL,
    destination_state                    VARCHAR(10)      NULL,
    destination_country                  VARCHAR(10)      NULL,
    destination_postalcode               VARCHAR(20)      NULL,
    service_code                         VARCHAR(10)      NULL,
    [zone]                               TINYINT          NULL,
    return_to_sender                     CHAR(1)          NULL,
    residential                          CHAR(1)          NULL,
    irregular_category                   CHAR(1)          NULL,
    proof_of_delivery_name               NVARCHAR(255)    NULL,
    proof_of_delivery_datetime           DATETIME2        NULL,
    first_scan_datetime                  DATETIME2        NULL,
    customer_account                     VARCHAR(50)      NULL,
    injection_postalcode                 VARCHAR(20)      NULL,
    weight_lbs                           DECIMAL(10,2)    NULL,
    length_in                            DECIMAL(10,2)    NULL,
    width_in                             DECIMAL(10,2)    NULL,
    height_in                            DECIMAL(10,2)    NULL,
    billed_weight_lbs                    DECIMAL(10,2)    NULL,
    billed_length_in                     DECIMAL(10,2)    NULL,
    billed_width_in                      DECIMAL(10,2)    NULL,
    billed_height_in                     DECIMAL(10,2)    NULL,
    dim_factor                           INT              NULL,
    weight_source                        VARCHAR(50)      NULL,
    total_charges                        DECIMAL(10,4)    NULL,
    service_charge                       DECIMAL(10,4)    NULL,
    address_correction_surcharge         DECIMAL(10,4)    NULL,
    delivery_intervention_required       DECIMAL(10,4)    NULL,
    extra_piece_surcharge                DECIMAL(10,4)    NULL,
    residential_surcharge                DECIMAL(10,4)    NULL,
    delivery_area_surcharge              DECIMAL(10,4)    NULL,
    extended_area_surcharge              DECIMAL(10,4)    NULL,
    partner_delivery_surcharge           DECIMAL(10,4)    NULL,
    additional_handling_surcharge        DECIMAL(10,4)    NULL,
    large_package_surcharge              DECIMAL(10,4)    NULL,
    over_maximum_limits_surcharge        DECIMAL(10,4)    NULL,
    signature_required                   DECIMAL(10,4)    NULL,
    adult_signature_required             DECIMAL(10,4)    NULL,
    relabel_surcharge                    DECIMAL(10,4)    NULL,
    weekend_surcharge                    DECIMAL(10,4)    NULL,
    demand_surcharge                     DECIMAL(10,4)    NULL,
    demand_additional_handling_surcharge DECIMAL(10,4)    NULL,
    demand_large_package_surcharge       DECIMAL(10,4)    NULL,
    demand_over_maximum_limits_surcharge DECIMAL(10,4)    NULL,
    on_call_pickup                       DECIMAL(10,4)    NULL,
    scheduled_pickup                     DECIMAL(10,4)    NULL,
    declared_value                       DECIMAL(10,4)    NULL,
    shipping_charge_correction_audit_fee DECIMAL(10,4)    NULL,
    volume_rebate                        DECIMAL(10,4)    NULL,
    volume_rebate_2                      DECIMAL(10,4)    NULL,
    volume_rebate_3                      DECIMAL(10,4)    NULL,
    late_fee                             DECIMAL(10,4)    NULL,
    missing_pld                          DECIMAL(10,4)    NULL,
    other_adjustments                    DECIMAL(10,4)    NULL,
    miscellaneous_charges                DECIMAL(10,4)    NULL,
    fuel_surcharge                       DECIMAL(10,4)    NULL,
    carrier_bill_id                      INT              NULL,
    created_date                         DATETIME2        DEFAULT sysdatetime() NOT NULL,

    CONSTRAINT PK_ontrac_bill PRIMARY KEY (id),
    CONSTRAINT FK_ontrac_bill_carrier_bill FOREIGN KEY (carrier_bill_id)
        REFERENCES billing.carrier_bill(carrier_bill_id)
);

CREATE NONCLUSTERED INDEX IX_ontrac_bill_carrier_bill_id
ON billing.ontrac_bill (carrier_bill_id);

CREATE NONCLUSTERED INDEX IX_ontrac_bill_tracking_number
ON billing.ontrac_bill (tracking_number);

SELECT * FROM weight_audit WHERE is_cost_exception = 1;