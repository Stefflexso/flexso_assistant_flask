# Source Table

| Column Name                    | @EndUserText.label                                   | key   | notNull   | type             | length   | precision   | scale   | default                          |
|:-------------------------------|:-----------------------------------------------------|:------|:----------|:-----------------|:---------|:------------|:--------|:---------------------------------|
| SalesDocumentItem              | Sales document item                                  | True  | True      | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| DeliveryDocument               | Delivery                                             | True  | True      | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| DeliveryDocumentItem           | Delivery item                                        | True  | True      | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| BillingDocument                | Billing document                                     | True  | True      | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| BillingDocumentItem            | Billing item                                         | True  | True      | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| CS_BillingDocument             | CS - Billing document                                | True  | True      | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CS_BillingDocumentItem         | CS - Billing item                                    | True  | True      | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| SourceLedger                   | Source ledger                                        | True  | True      | cds.String       | 2.0      | N/A         | N/A     | N/A                              |
| FiscalYear                     | Fiscal year                                          | True  | True      | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| AccountingDocument             | Journal entry                                        | True  | True      | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| LedgerGLLineItem               | General ledger journal entry line item               | True  | True      | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| SalesDocument                  | Sales document                                       | True  | True      | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| Change_Type                    | Change Type                                          | False | True      | cds.String       | 1.0      | N/A         | N/A     | {'val': 'I'}                     |
| Change_Date                    | Change Date                                          | False | True      | cds.Timestamp    | N/A      | N/A         | N/A     | {'func': 'CURRENT_UTCTIMESTAMP'} |
| CCCertificatePrintDate         | CCCertificatePrintDate                               | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CCReportingDate                | CCReportingDate (Collection Date)                    | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| YTFS_Disposaldatedeliveries    | Disposal date deliveries                             | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| YCollectionDate                | Collection date                                      | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CS_CreationDate                | CS - Record creation date                            | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CS_CCLastClearingDate          | CS - CCLastClearingDate                              | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CS_NetDueDate                  | CS - Net due date                                    | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CS_BillingDocumentDate         | CS - Billing date                                    | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| PlannedGoodsIssueDate          | Planned goods movement date                          | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CCPlannedDeliveryDate          | CCPlannedDeliveryDate                                | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CCInvoiceClearingDate          | CCInvoiceClearingDate                                | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CCBillingDocumentDate          | CCBillingDocumentDate                                | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CreationDate                   | Record creation date                                 | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CCQuotationValidFrom           | CCQuotationValidFrom                                 | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CCQuotationValidTo             | CCQuotationValidTo                                   | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| PricingDate                    | Date for pricing and exchange rate                   | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| RequestedDeliveryDate          | Requested delivery date                              | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| BillingDocCreationDate         | Record creation date                                 | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CCOutletArrivalDate            | CCOutletArrivalDate                                  | False | False     | cds.Date         | N/A      | N/A         | N/A     | N/A                              |
| CCOrderQuantity                | CCOrderQuantity                                      | False | False     | cds.Decimal      | N/A      | 35.0        | 3.0     | N/A                              |
| YNumberofweighingunits         | Number of weighing units                             | False | False     | cds.Decimal      | N/A      | 15.0        | 3.0     | N/A                              |
| BrutoWeight                    | Total weight                                         | False | False     | cds.Decimal      | N/A      | 15.0        | 3.0     | N/A                              |
| NetWeight                      | Net weight                                           | False | False     | cds.Decimal      | N/A      | 15.0        | 3.0     | N/A                              |
| DlvQtyInStckKeepingUnits       | Actual quantity delivered in stockkeeping units      | False | False     | cds.Decimal      | N/A      | 13.0        | 3.0     | N/A                              |
| YPMN_Rate                      | YPMN_Rate                                            | False | False     | cds.Decimal      | N/A      | 30.0        | 9.0     | N/A                              |
| YPMX_Rate                      | YPMX_Rate                                            | False | False     | cds.Decimal      | N/A      | 30.0        | 9.0     | N/A                              |
| YMM0_Rate                      | YMM0_Rate                                            | False | False     | cds.Decimal      | N/A      | 28.0        | 9.0     | N/A                              |
| CCPlanningQuantity_Net         | CCPlanningQuantity_Net                               | False | False     | cds.Decimal      | N/A      | 23.0        | 3.0     | N/A                              |
| YSD0_Rate                      | YSD0_Rate                                            | False | False     | cds.Decimal      | N/A      | 30.0        | 9.0     | N/A                              |
| OrderQuantity                  | Cumulative order quantity in sales units             | False | False     | cds.Decimal      | N/A      | 15.0        | 3.0     | N/A                              |
| ItemNetWeight                  | Net weight of the item                               | False | False     | cds.Decimal      | N/A      | 15.0        | 3.0     | N/A                              |
| NetPriceAmount                 | Net price                                            | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCCleanTankPrice               | CCCleanTankPrice                                     | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCConsultingPrice              | CCConsultingPrice                                    | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCEnvironmentalTax             | CCEnvironmentalTax                                   | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCForfaitPrice                 | CCForfaitPrice                                       | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCMinTreatmentPrice            | CCMinTreatmentPrice                                  | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCMunicipalTax                 | CCMunicipalTax                                       | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCNonDeductibleExpense         | CCNonDeductibleExpense                               | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCColliWeight                  | CCColliWeight                                        | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCOtherServicesPrice           | CCOtherServicesPrice                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCOtherTransportSurcharge      | CCOtherTransportSurcharge                            | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCOtherPrice                   | CCOtherPrice                                         | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCOvertimeLoading              | CCOvertimeLoading                                    | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCOvertimeUnloading            | CCOvertimeUnloading                                  | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCPackageRentPrice             | CCPackageRentPrice                                   | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCPackageSellPrice             | CCPackageSellPrice                                   | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCSupplementPallet             | CCSupplementPallet                                   | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCTreatmentPrice               | CCTreatmentPrice                                     | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCTransportPrice               | CCTransportPrice                                     | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| BUAllocation                   | Condition amount or percentage where no scale exists | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| NetAmount                      | Net value of the document item in document currency  | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC21                           | YC21                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YNVP                           | YNVP                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YAA2                           | YAA2                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YVA2                           | YVA2                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YP05                           | YP05                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YA00                           | YA00                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YVA0                           | YVA0                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YAA0                           | YAA0                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| PNTP                           | PNTP                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| NETP                           | NETP                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC16                           | YC16                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC17                           | YC17                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC18                           | YC18                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YF01                           | YF01                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YP08                           | YP08                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC11                           | YC11                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YMM0                           | YMM0                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC31                           | YC31                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YP00                           | YP00                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YP01                           | YP01                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YP02                           | YP02                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YMH3                           | YMH3                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YP03                           | YP03                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YP04                           | YP04                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YF03                           | YF03                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC05                           | YC05                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YPMX                           | YPMX                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YPMN                           | YPMN                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YNPX                           | YNPX                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YMHC                           | YMHC                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YM21                           | YM21                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC01                           | YC01                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YPFP                           | YPFP                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC06                           | YC06                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YCD1                           | YCD1                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC19                           | YC19                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC09                           | YC09                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YC07                           | YC07                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YPPD                           | YPPD                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YP06                           | YP06                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YP07                           | YP07                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| YSD0                           | YSD0                                                 | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCTreatmentCost                | CCTreatmentCost                                      | False | False     | cds.DecimalFloat | N/A      | N/A         | N/A     | N/A                              |
| CCTotalCost                    | CCTotalCost                                          | False | False     | cds.Double       | N/A      | N/A         | N/A     | N/A                              |
| CCTotalRevenue                 | CCTotalRevenue                                       | False | False     | cds.Double       | N/A      | N/A         | N/A     | N/A                              |
| CCRevExclNonDeductibleExpense  | CCRevExclNonDeductibleExpense                        | False | False     | cds.Double       | N/A      | N/A         | N/A     | N/A                              |
| CCRevInclEnvironmentalTax      | CCRevInclEnvironmentalTax                            | False | False     | cds.Double       | N/A      | N/A         | N/A     | N/A                              |
| CCMargin                       | CCMargin                                             | False | False     | cds.Double       | N/A      | N/A         | N/A     | N/A                              |
| CCCostExclNonDeductibleExpense | CCCostExclNonDeductibleExpense                       | False | False     | cds.Double       | N/A      | N/A         | N/A     | N/A                              |
| CCAvgPurchasingPriceExclNDE    | CCAvgPurchasingPrice                                 | False | False     | cds.Double       | N/A      | N/A         | N/A     | N/A                              |
| CCAvgSalesPriceExclNDE         | CCAvgSalesPriceExclNDE                               | False | False     | cds.Double       | N/A      | N/A         | N/A     | N/A                              |
| CCAvgSalesPrice                | CCAvgSalesPrice                                      | False | False     | cds.Double       | N/A      | N/A         | N/A     | N/A                              |
| CCOrderQuantityTons_SB         | CCOrderQuantityTons_SB                               | False | False     | cds.Double       | N/A      | N/A         | N/A     | N/A                              |
| CCTotalPriceWastePlus          | CCTotalPriceWastePlus                                | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCWasteReportingFlag           | CCWasteReportingFlag                                 | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCDaysCollClear                | CCDaysCollClear                                      | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCDaysCreaClear                | CCDaysCreaClear                                      | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCDaysDelInv                   | CCDaysDelInv                                         | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCDaysCreaColl                 | CCDaysCreaColl                                       | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCDaysCollInv                  | CCDaysCollInv                                        | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCDaysDelClear                 | CCDaysDelClear                                       | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCDaysCreaInv                  | CCDaysCreaInv                                        | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCDaysCollDel                  | CCDaysCollDel                                        | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCDaysCreaDel                  | CCDaysCreaDel                                        | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCDaysInvClear                 | CCDaysInvClear                                       | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCAccrualYear                  | Accrual Year                                         | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| CCFlagWasteCostReport          | CCFlagWasteCostReport                                | False | False     | cds.Integer      | N/A      | N/A         | N/A     | N/A                              |
| MaterialByCustomer             | MaterialByCustomer                                   | False | False     | cds.String       | 35.0     | N/A         | N/A     | N/A                              |
| YASNNumber                     | Asn number                                           | False | False     | cds.String       | 12.0     | N/A         | N/A     | N/A                              |
| TFS_YTFS_BaselCode_HD          | TFS_Basel code                                       | False | False     | cds.String       | 20.0     | N/A         | N/A     | N/A                              |
| YWTFForm_HD                    | Wtf form                                             | False | False     | cds.String       | 20.0     | N/A         | N/A     | N/A                              |
| YCertificateNumber             | Pisa: certificaat nummer                             | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| SDDocumentCategory             | Sd document category                                 | False | False     | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| Currency                       | Currency key                                         | False | False     | cds.String       | 5.0      | N/A         | N/A     | N/A                              |
| SalesDocumentItemText          | Short text for sales order item                      | False | False     | cds.String       | 40.0     | N/A         | N/A     | N/A                              |
| YCustreferencematerial         | Cust.reference material                              | False | False     | cds.String       | 18.0     | N/A         | N/A     | N/A                              |
| YBulkOrPack                    | Bulk/pack                                            | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| YeGAR                          | E-gar                                                | False | False     | cds.String       | 20.0     | N/A         | N/A     | N/A                              |
| CCInvoiceNumber                | CCInvoiceNumber                                      | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCInvoiceItemNumber            | CCInvoiceItemNumber                                  | False | False     | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| CustomerPOReference            | CustomerPOReference                                  | False | False     | cds.String       | 35.0     | N/A         | N/A     | N/A                              |
| CCQuotationItemDescription     | CCQuotationItemDescription                           | False | False     | cds.String       | 100.0    | N/A         | N/A     | N/A                              |
| FinancialAccountType           | Account type                                         | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| CancelledBillingDocument       | Number of canceled billing document                  | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| YContainerNumber               | Container number                                     | False | False     | cds.String       | 40.0     | N/A         | N/A     | N/A                              |
| BillingDocumentType            | Billing type                                         | False | False     | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| YTFSCountrycode                | Tfs country code                                     | False | False     | cds.String       | 3.0      | N/A         | N/A     | N/A                              |
| CS_ReferenceSDDocument         | CS - Document number of reference document           | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| YourReference                  | YourReference                                        | False | False     | cds.String       | 12.0     | N/A         | N/A     | N/A                              |
| CS_ReferenceSDDocumentItem     | CS - Item number of the reference item               | False | False     | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| BillingBlockStatus             | Billing block status (item)                          | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| CS_CreationTime                | CS - Entry time                                      | False | False     | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| CCZorder                       | CCZorder                                             | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| MaterialPricingGroup           | MaterialPricingGroup                                 | False | False     | cds.String       | 100.0    | N/A         | N/A     | N/A                              |
| SalesDocumentRjcnReason        | Reason for rejection of sales documents              | False | False     | cds.String       | 2.0      | N/A         | N/A     | N/A                              |
| HeaderBillingBlockReason       | Billing block in sd document                         | False | False     | cds.String       | 2.0      | N/A         | N/A     | N/A                              |
| OverallOrdReltdBillgStatus     | Order-related billing status (all items)             | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| OrderRelatedBillingStatus      | Order-related billing status (item)                  | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| CCCombinedStatus               | CCCombinedStatus                                     | False | False     | cds.String       | 16.0     | N/A         | N/A     | N/A                              |
| YPlanningStatus                | Planning status                                      | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| YRDcodeFinaltreatment          | R/d code: final treatment                            | False | False     | cds.String       | 3.0      | N/A         | N/A     | N/A                              |
| YRDcodeinstallation            | R/d code: installation                               | False | False     | cds.String       | 11.0     | N/A         | N/A     | N/A                              |
| CCInstallationBI               | CCInstallationBI                                     | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCSold-to party                | CCSold-to party                                      | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCShip-to party                | CCShip-to party                                      | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCEnd Treatment Centre         | CCEnd Treatment Centre                               | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCTreatmentCenterBI            | CCTreatmentCenterBI                                  | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCNotifier/IHM/VIHB            | CCNotifier/IHM/VIHB                                  | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCForwarding agent             | CCForwarding agent                                   | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCWaste producer               | CCWaste producer                                     | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| Product                        | Product number                                       | False | False     | cds.String       | 40.0     | N/A         | N/A     | N/A                              |
| CCUnitOfMeasure                | CCUnitOfMeasure                                      | False | False     | cds.String       | 3.0      | N/A         | N/A     | N/A                              |
| HigherLevelItem                | HigherLevelItem                                      | False | False     | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| YTFSFollowingNumber            | Tfs following number                                 | False | False     | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| CCThirdParty                   | CCThirdParty                                         | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| YTFSNumber_IT                  | Tfs number                                           | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| SalesOrganization              | Sales organization                                   | False | False     | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| Plant                          | Plant (own or external)                              | False | False     | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| ReferenceSDDocumentQuotation   | ReferenceSDDocumentQuotation                         | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| TransportIDCode                | Means of transport id                                | False | False     | cds.String       | 20.0     | N/A         | N/A     | N/A                              |
| ReferenceSDDocumentQuotItem    | ReferenceSDDocumentQuotItem                          | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| ReferenceSDDocumentContract    | ReferenceSDDocumentContract                          | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| ReferenceSDDocumentItemContrac | ReferenceSDDocumentItemContract                      | False | False     | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| MaterialGroup                  | Material group                                       | False | False     | cds.String       | 9.0      | N/A         | N/A     | N/A                              |
| CCRDCodes                      | CCRDCodes                                            | False | False     | cds.String       | 15.0     | N/A         | N/A     | N/A                              |
| CCQuotationNumberItem          | CCQuotationNumberItem                                | False | False     | cds.String       | 17.0     | N/A         | N/A     | N/A                              |
| CCCostIndicator                | CCCostIndicator                                      | False | False     | cds.String       | 7.0      | N/A         | N/A     | N/A                              |
| BillingDocumentDate            | Billing date                                         | False | False     | cds.String       | 8.0      | N/A         | N/A     | N/A                              |
| CCTreatment center             | CCTreatment center                                   | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCMaterialNumber               | CCMaterialNumber                                     | False | False     | cds.String       | 83.0     | N/A         | N/A     | N/A                              |
| CCCustomerArticleDesc          | CCCustomerArticleDesc                                | False | False     | cds.String       | 100.0    | N/A         | N/A     | N/A                              |
| CCSalesDocHighLvlItem          | CCSalesDocHighLvlItem                                | False | False     | cds.String       | 19.0     | N/A         | N/A     | N/A                              |
| CCInvoiceClearingCompleted     | CCInvoiceClearingCompleted                           | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| ClearingDate                   | Clearing date                                        | False | False     | cds.String       | 8.0      | N/A         | N/A     | N/A                              |
| CCInvoiceYN                    | CCInvoiceYN                                          | False | False     | cds.String       | 12.0     | N/A         | N/A     | N/A                              |
| CCInstallation                 | CCInstallation                                       | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCInstallation Origin          | CCInstallation Origin                                | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCSales representative         | CCSales representative                               | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCTreatment ctr origin         | CCTreatment ctr origin                               | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCPrenotes                     | Prenotes                                             | False | False     | cds.String       | 7.0      | N/A         | N/A     | N/A                              |
| CCQuotationIncomplete          | CCQuotationIncomplete                                | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| MatlUsageIndicator             | Usage indicator                                      | False | False     | cds.String       | 3.0      | N/A         | N/A     | N/A                              |
| YMaterialNumberUsedbyVendor    | Material number used by supplier                     | False | False     | cds.String       | 35.0     | N/A         | N/A     | N/A                              |
| COB_Path                       | COB Physical path name                               | False | False     | cds.String       | 200.0    | N/A         | N/A     | N/A                              |
| PayerParty                     | Payer                                                | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| COR_Path                       | COR Physical path name                               | False | False     | cds.String       | 200.0    | N/A         | N/A     | N/A                              |
| DISP_SalesDocument             | DISP_SalesDocument                                   | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| DISP_SalesDocumentItem         | DISP_SalesDocumentItem                               | False | False     | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| OrderID                        | Order number                                         | False | False     | cds.String       | 12.0     | N/A         | N/A     | N/A                              |
| YGreenList                     | Transboundary procedure excl. tfs                    | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| CustomerGroup                  | Customer group                                       | False | False     | cds.String       | 2.0      | N/A         | N/A     | N/A                              |
| ProfitCenter                   | Profit center                                        | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCHeaderComment                | CCHeaderComment                                      | False | False     | cds.String       | 500.0    | N/A         | N/A     | N/A                              |
| CreatedByUser                  | CreatedByUser                                        | False | False     | cds.String       | 12.0     | N/A         | N/A     | N/A                              |
| Yvempflag                      | Empty flag                                           | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| SalesDocumentType              | Sales document type                                  | False | False     | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| Route                          | Route                                                | False | False     | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| UsageIndicator                 | UsageIndicator                                       | False | False     | cds.String       | 3.0      | N/A         | N/A     | N/A                              |
| HdrGeneralIncompletionStatus   | HdrGeneralIncompletionStatus                         | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| PackMatType                    | PackMatType                                          | False | False     | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| SpecialProcessingIndicator     | SpecialProcessingIndicator                           | False | False     | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| PriceListType                  | PriceListType                                        | False | False     | cds.String       | 2.0      | N/A         | N/A     | N/A                              |
| CCRecyclage Forfait            | CCRecyclage Forfait                                  | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCHeadquarter                  | CCHeadquarter                                        | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCProfitCenterIC               | CCProfitCenterIC                                     | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| AdditionalMaterialGroup3       | Material group 3                                     | False | False     | cds.String       | 3.0      | N/A         | N/A     | N/A                              |
| CCInstallation Process         | CCInstallation Process                               | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| YDGKey                         | Material assigned to dg material                     | False | False     | cds.String       | 40.0     | N/A         | N/A     | N/A                              |
| CCMaterialDescription          | Material Description                                 | False | False     | cds.String       | 40.0     | N/A         | N/A     | N/A                              |
| CCFreight_Forwarder            | CCFreight Forwarder                                  | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCBill-to party                | CCBill-to party                                      | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| SalesGroup                     | Sales group                                          | False | False     | cds.String       | 3.0      | N/A         | N/A     | N/A                              |
| CCDerivedProfitCenterOrigin    | CCDerivedProfitCenterOrigin                          | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCForfaitIndicator             | CCForfaitIndicator                                   | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| SalesDocumentItemCategory      | Sales document item category                         | False | False     | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| CCCarrier                      | CCCarrier                                            | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| BU_SoldToParty                 | BU_SoldToParty                                       | False | False     | cds.String       | 18.0     | N/A         | N/A     | N/A                              |
| CreationTime                   | Time at which record was created                     | False | False     | cds.String       | 6.0      | N/A         | N/A     | N/A                              |
| CCContractNumberItem           | CCContractNumberItem                                 | False | False     | cds.String       | 20.0     | N/A         | N/A     | N/A                              |
| BillingCompanyCode             | Company code to be billed                            | False | False     | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| CCPayer                        | CCPayer                                              | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCDerivedProfitcenter          | CCDerivedProfitcenter                                | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCInvoice presented by         | CCInvoice presented by                               | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| AdditionalMaterialGroup4       | Material group 4                                     | False | False     | cds.String       | 3.0      | N/A         | N/A     | N/A                              |
| CCOrderType                    | CCOrderType                                          | False | False     | cds.String       | 8.0      | N/A         | N/A     | N/A                              |
| GoodsMovementStatus            | Goods movement status (item)                         | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| CCOrderStatus                  | CCOrderStatus                                        | False | False     | cds.String       | 17.0     | N/A         | N/A     | N/A                              |
| BaseUnit                       | Base unit of measure                                 | False | False     | cds.String       | 3.0      | N/A         | N/A     | N/A                              |
| OrderQuantityUnit              | Sales unit                                           | False | False     | cds.String       | 3.0      | N/A         | N/A     | N/A                              |
| ProfitCenterForBilling         | ProfitCenterForBilling                               | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| ItemWeightUnit                 | Unit of weight                                       | False | False     | cds.String       | 3.0      | N/A         | N/A     | N/A                              |
| CCProfitCenter                 | CCProfitCenter                                       | False | False     | cds.String       | 15.0     | N/A         | N/A     | N/A                              |
| CCAnalysisText                 | CCAnalysisText                                       | False | False     | cds.String       | 132.0    | N/A         | N/A     | N/A                              |
| CCGreenPoint_SB                | CCGreenPoint_SB                                      | False | False     | cds.String       | 255.0    | N/A         | N/A     | N/A                              |
| CCPriceText                    | CCPriceText                                          | False | False     | cds.String       | 132.0    | N/A         | N/A     | N/A                              |
| CCInitialTreatment_SB          | CCInitialTreatment_SB                                | False | False     | cds.String       | 255.0    | N/A         | N/A     | N/A                              |
| CCFinalManager_SB              | CCFinalManager_SB                                    | False | False     | cds.String       | 255.0    | N/A         | N/A     | N/A                              |
| CCLicencePlate_SB              | CCLicencePlate_SB                                    | False | False     | cds.String       | 255.0    | N/A         | N/A     | N/A                              |
| CCFinalTreatment_SB            | CCFinalTreatment_SB                                  | False | False     | cds.String       | 255.0    | N/A         | N/A     | N/A                              |
| CCFinalRDCodes_SB              | CCFinalRDCodes_SB                                    | False | False     | cds.String       | 11.0     | N/A         | N/A     | N/A                              |
| CCDI_SB                        | CCDI_SB                                              | False | False     | cds.String       | 255.0    | N/A         | N/A     | N/A                              |
| CustomerDeliveryNumber         | External identification of delivery note             | False | False     | cds.String       | 35.0     | N/A         | N/A     | N/A                              |
| CCHideFromCustomer             | CCHideFromCustomer                                   | False | False     | cds.String       | 1.0      | N/A         | N/A     | N/A                              |
| YNumberofPackages              | Number of packages                                   | False | False     | cds.String       | 4.0      | N/A         | N/A     | N/A                              |
| CCInvoice responsible          | CCInvoice responsible                                | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCTreatmentCenterNoZeros       | Treatment Center No Zeros                            | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| CCInstallationOriginNoZeros    | Installation Origin No Zeros                         | False | False     | cds.String       | 10.0     | N/A         | N/A     | N/A                              |
| YSecondWeighingTime            | Time second weighing                                 | False | False     | cds.Timestamp    | N/A      | N/A         | N/A     | N/A                              |
| YArrivalTime                   | Time arrival                                         | False | False     | cds.Timestamp    | N/A      | N/A         | N/A     | N/A                              |