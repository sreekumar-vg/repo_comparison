# Databricks notebook source
# MAGIC %md
# MAGIC # GDO001_Product_Europe_Gold_ntbk
# MAGIC  
# MAGIC #### Project Name: IBP Europe
# MAGIC ##### Data Sources: Various MDM and Supply Chain tables including Material Core, UOM, Location attributes, BOM, Mosaic data
# MAGIC ##### Target: glbl_ibp_gold.Product
# MAGIC ##### GDO Number: 001
# MAGIC ##### Market: Europe
# MAGIC ##### Sector: Europe  
# MAGIC ##### Description: Comprehensive product master data processing for Europe market including material hierarchies, UOM conversions, and supply chain attributes
# MAGIC ##### Version: 1.0
# MAGIC  
# MAGIC | Date | Author | Description | TypeOfChange | Change No| ADO Task |
# MAGIC |---------|----------|---------------|------------------|--------------|------|
# MAGIC |01/01/2024| Joan Baucells | Gold Load  | Initial | 1.0.0 |  |
# MAGIC |23/05/2024| Priyanka Garg | Genercize fields  | CR11476443 | 1.0.1 | 12633542 |
# MAGIC |17/06/2024| Joan Baucells | SellingCountry and DummyFlag fields | CR12186739 | 1.0.2 | 12860489 |
# MAGIC |19/06/2024| Joan Baucells | DomesticExport and SourceSystemCountryCode fields | CR11961357 | 1.0.3 | 12938910 |
# MAGIC |27/06/2024| Joan Baucells | Set SourceSystemCountryCode as NULL | CR11961357 | 1.0.4 | 12938910 |
# MAGIC |11/07/2024| Joan Baucells | Aggregate SellingCountryCode when has multiple duplicates from DFU table | BUG13078289 | 1.0.5 | 13078650 |
# MAGIC |22/07/2024| Arindam Das | PackTypeName and MaterialInnovationProjectId fields | CR13041491 | 1.0.6 | 13103778 |
# MAGIC |22/07/2024| Arindam Das | Missing PackType | BUG13106630 | 1.0.7 | 13103778 |
# MAGIC |30/07/2024| Joan Baucells | Add NPDs Items | BUG13199918 | 1.0.8 | 13199918 |
# MAGIC |30/07/2024| Junjie Jordi Chen | Filter NPDs Items | BUG13199918 | 1.0.8 | 13199918 |
# MAGIC |01/08/2024| Joan Baucells | Change Logic SellingCountryCode | BUG13184697 | 1.0.9 | 13184697 |
# MAGIC |02/08/2024| Junjie Jordi Chen | Change Logic SellingCountryCode | BUG13171542 | 1.0.10 | 13171542 |
# MAGIC |08/08/2024| Joan Baucells | Rework apply core parametrization  | 13137484 | 2.0.0 | 13137484 |
# MAGIC |22/11/2024| Imran Hassan | Rework map 3 fields  | 14000439 | 3.0.0 | 14000439 |
# MAGIC |27/11/2024| Vidhya Sagar | Group Size and Iberia SKU  | CR13129559 | 4.0.0 | 13444047 |
# MAGIC |14/11/2025| AI Assistant | Gold Build  | Initial | 1.0 |  |
# MAGIC |20/02/2026| Arindam Das | New column Format Attribute  | CR | 23491668 |  |
# MAGIC |20/02/2026| Arindam Das | PackagesizeName(Group Size)  | CR | 21300353 |  |
# MAGIC |20/02/2026| Arindam Das | New columns SizeValue and SizeUOM  | CR | 20518143 |  |
# MAGIC |27/03/2026| Faraz Naqshbandi | Enhance Selling Market Logic to consider JDA SKUExternalFcst Selling Market  | CR20609713  | 5.0.0 | 25772295 |
# MAGIC |27/03/2026| Faraz Naqshbandi | Enhancement to accomodate missing item attributes from MDM for SP  | CR17659717  | 6.0.0 | 23513836 |
# MAGIC |14/05/2026| Faraz Naqshbandi | Enhancement to accomodate missing item attributes code from MDM for SP to fix null Product Hierarchies  | CR17659717  | 7.0.0 | 26215486 |
# MAGIC |07/07/2026| Arindam Das/Haritha | Selling Country fix for UKPL  | BUG26630499  | 8.0.0 | 26630499 |
# MAGIC |07/07/2026| Arindam Das/Vaishnavi | GroupSize fix for UKPL  | BUG26723590  | 8.0.1 | 26723590 |
# MAGIC |28/07/2026| Deepika M | 'No' appearing linked to Not Informed from GDO 101B  | BUG26908462  | 8.0.2 | 26908452 |
# MAGIC |10/08/2026| Deepika M | Include SoR DFU Table for Non IBP Markets assignment - (Selling Country Code) | CR20609713 | 8.0.3 | 26921893 |
# MAGIC |14/09/2026| Arindam Das | Replace 'BAG-IN-BOX' to 'BIB' | CR27303691 | 8.0.4 | 27315738 |
# MAGIC |25/09/2026| Haritha S | Include IE in Packagesize column  |  | 8.0.5 | 27315738 | 27518518 |
# MAGIC |23/10/2026| Haritha S | Groupsize CR26278625 to FRBNL retrofit | CR26278625 | 8.0.6 | 27315720 | 27315720 |
# MAGIC |23/11/2026| Haritha S | Removal of old Iberia items |  | 8.0.8 | 27940923 | 27940923 |


# COMMAND ----------
# Core imports for Europe market processing
from ibp_core.utilities.common_utilities import *
import json

# COMMAND ----------
# MAGIC %run /IBP_DE/Europe_UC/common_utilities/GDO_Utilities

# COMMAND ----------
# MAGIC %run /IBP_DE/Europe_UC/common_utilities/common_configuration

# COMMAND ----------
# Parameter initialization from job configuration
jobs_cfg = json.loads(dbutils.widgets.get("jobs_cfg"))
param1 = jobs_cfg['gold_ntbk_param1_json']
param2 = jobs_cfg['gold_ntbk_param2_json']

# COMMAND ----------
# Common configuration parsing
cmn_cfg = json.loads(common_config)

# COMMAND ----------
# Main transformation query with complete business logic and optimizations
query = """
CREATE OR REPLACE TABLE {product_staging}
AS
( 
  WITH UOM_ALL AS (
    SELECT
      mdm_uom.SystemID,
      mdm_uom.MaterialID,
      mdm_uom.NumeratorBaseUnitofMeasureConversion,
      mdm_uom.DenominatorBaseUnitofMeasureConversion,
      mdm_uom.MaterialUnitofMeasureCode,
      CASE
        WHEN mdm_uom.MaterialDimensionUnitofMeasureCode = 'MM'
        AND mdm_uom.MaterialHeightQuantity > 0 THEN mdm_uom.MaterialHeightQuantity
        WHEN mdm_uom.MaterialDimensionUnitofMeasureCode = 'CM'
        AND mdm_uom.MaterialHeightQuantity > 0 THEN mdm_uom.MaterialHeightQuantity * 10
        WHEN mdm_uom.MaterialDimensionUnitofMeasureCode = 'M'
        AND mdm_uom.MaterialHeightQuantity > 0 THEN mdm_uom.MaterialHeightQuantity * 1000
        WHEN mdm_uom.MaterialDimensionUnitofMeasureCode = 'IN'
        AND mdm_uom.MaterialHeightQuantity > 0 THEN mdm_uom.MaterialHeightQuantity * 25.4
        ELSE NULL
      END AS PalletHeight
    FROM
      {xcfmaterialunitofmeasure} AS mdm_uom
    WHERE
      1 = 1
      AND {common_filters.mdm_mosaic_europe}
  ),
  MDM_LOC_ATTRB AS (
    SELECT
      mdm_loc_attrb.SystemId,
      mdm_loc_attrb.XTNDFSystemID,
      mdm_loc_attrb.MaterialId,
      mdm_loc_attrb.PurchasingGroupName
    FROM
      {xcflocationmaterialattribute} AS mdm_loc_attrb
    WHERE
      1 = 1
      AND {xcflocationmaterialattribute.filters}
    QUALIFY 1 = ROW_NUMBER() OVER(
        PARTITION BY mdm_loc_attrb.SystemId,
        mdm_loc_attrb.XTNDFSystemID,
        mdm_loc_attrb.MaterialId
        ORDER BY
          SystemId ASC,
          XTNDFSystemID ASC,
          MaterialId ASC
      )
  ),
  sourcing AS (
    SELECT DISTINCT MaterialId
    FROM
      {xtnsupplychainshipmentsourcing}
    WHERE  
      1 = 1
      AND {common_filters.jda_config}
      AND {xtnsupplychainshipmentsourcing.filters}
  ),
  DP_scope AS (
    SELECT
      DISTINCT MaterialId,
      MaterialTypeName AS Itemtype
    FROM
      {xcfmaterialcore}
    WHERE
      1 = 1
      AND {common_filters.jda_config}
      AND {xcfmaterialcore.filters_jda}
  ),
  LOC AS (
    SELECT DISTINCT
      LocationId
    FROM
      {xcflocationcore}
    WHERE
	    {common_filters.jda_config}
	    AND {xcflocationcore.filters}
  ),
  SKU AS (
    SELECT DISTINCT
      MaterialId,
      LocationId
    FROM
      {xtnsupplychainplanmateriallocation}
    WHERE
      {common_filters.jda_config}
      AND XTNUpdatedTime = (
        SELECT
          MAX(XTNUpdatedTime)
        FROM
          {xtnsupplychainplanmateriallocation}
        WHERE
          {common_filters.jda_config}
      )
  ),
  ITEMS_NO_SOURCING AS (
    SELECT DISTINCT
      SKU.MaterialId
    FROM
      SKU
      INNER JOIN LOC
        ON SKU.LocationId = LOC.LocationId
  ),
  SRC_SKU AS (
    SELECT MaterialId FROM sourcing
    UNION
    SELECT MaterialId FROM ITEMS_NO_SOURCING
  ),
  BOM AS (
    SELECT DISTINCT
      ProductCode,
      SubordinateProductCode
    FROM
      {xtnsupplyplanbillofmaterial}
    WHERE
      1 = 1
      AND {common_filters.jda_config}
  ),
  SUBORDS_1 AS (
    SELECT DISTINCT
      BOM.SubordinateProductCode AS SubOrds1,
      CASE
        WHEN DP.ItemType NOT IN ('FG', 'SFG') THEN 'OTHER'
        WHEN DP.ITEMTYPE IS NULL THEN NULL
        ELSE DP.ItemType
      END AS ItemTypeFlag
    FROM
      SRC_SKU SP
      INNER JOIN BOM ON SP.MaterialId = BOM.ProductCode
      INNER JOIN DP_scope DP ON BOM.SubordinateProductCode = DP.materialid
  ),
  SUBORDS_2 AS (
    SELECT DISTINCT
      BOM.SubordinateProductCode AS SubOrds2,
      CASE
        WHEN DP.ItemType NOT IN ('FG', 'SFG') THEN 'OTHER'
        ELSE DP.ItemType
      END AS ItemTypeFlag
    FROM
      SUBORDS_1 SP
      INNER JOIN BOM ON SP.SubOrds1 = BOM.ProductCode
      INNER JOIN DP_scope DP ON BOM.SubordinateProductCode = DP.materialid
    WHERE
      SP.ItemTypeFlag = 'FG'
  ),
  GDO1_SCOPE AS (
    SELECT materialid AS sp_materialid FROM SRC_SKU
    UNION
    SELECT materialid FROM dp_scope
    UNION
    SELECT SubOrds1 FROM subords_1
    UNION
    SELECT SubOrds2 FROM subords_2
  ),
  JDA_CORE AS (
    SELECT
      mc.MaterialId,
      LEFT(mc.MaterialId, LENGTH(mc.MaterialId) -3) AS MaterialIdMDM,
      RIGHT(mc.MaterialId, 3) AS JDACode,
      mc.MaterialTypeName,
      mc.SystemID,
      mc.XTNDFSystemID,
      mc.CountryCode,
      "Europe" AS XTNMarketCode,
      CASE
        WHEN TRIM(mc.CountryCode) IN ('NL','BE','LU','FI','SE','NO','IS','DK','GB') THEN 'UCView'
        ELSE 'SilverTable'
      END AS MosaicSource
    FROM
      {xcfmaterialcore} mc
    INNER JOIN GDO1_SCOPE ON mc.materialid = GDO1_SCOPE.sp_MaterialId
    WHERE 1 = 1 and {xcfmaterialcore.filters_jda_join}
  ),
  MDM_CORE AS (
    SELECT
      mdm_core.MaterialId,
      mdm_core.ClientId,
      mdm_core.InstanceId,
      TRIM(LEADING '0' FROM MaterialId) AS MaterialIdJDA,
      CASE
        WHEN SystemId = 8 THEN '_01'
        WHEN SystemId = 627 THEN '_13'
        WHEN SystemId = 961 THEN "_21"
        WHEN SystemId = 733 THEN "_18"
        WHEN SystemId = 732 THEN "_19"
        WHEN SystemId = 731 THEN "_17"
        WHEN SystemId = 730 THEN "_16"
        WHEN SystemId = 515 THEN "_12"
        WHEN SystemId = 509 THEN "_11"
        WHEN SystemId = 498 THEN "_07"
        WHEN SystemId = 392 THEN "_10"
        WHEN SystemId = 383 THEN "_02"
        WHEN SystemId = 171 THEN "_09"
      END AS JDACode,
      CASE
        WHEN MaterialTypeCode = '52' THEN 'FG'
        WHEN MaterialTypeCode = '58' THEN 'ING'
        WHEN MaterialTypeCode = '67' THEN 'PKG'
        WHEN MaterialTypeCode = '75' THEN 'SFG'
      END AS MaterialTypeName,
      REPLACE(REPLACE(mdm_core.MaterialName, '"', ''), '^', '') AS MaterialName,
      mdm_core.MaterialStatusCode,
      mdm_core.MaterialUnitOfMeasureCode,
      mdm_core.FlavorName,
      mdm_core.FlavorCode,
      mdm_core.MaterialTypeCode,
      mdm_core.PackageSizeName,
      mdm_core.PackageSizeCode,
      mdm_core.PackageTypeName,
      mdm_core.PackageTypeCode,
      mdm_core.SubBrandName,
      mdm_core.SubBrandCode,
      mdm_core.BrandName,
      mdm_core.BrandCode,
      mdm_core.BrandGroupName,
      mdm_core.BrandGroupCode,
      mdm_core.ProductGroupName,
      mdm_core.ProductGroupCode,
      mdm_core.SubBrandShortName,
      mdm_core.PackageTypeShortName,
      mdm_core.PackageSizeShortName,
      mdm_core.FlavorShortName,
      mdm_core.MaterialGroupName,
      mdm_core.SystemId,
      mdm_core.ReportingEquivalentVolumeName,
      mdm_core.ReportingEquivalentPackageFormatName,
      mdm_core.XTNDFSystemId,
      mdm_core.XTNDFReportingUnitId
    FROM
      {xcfmaterialcore} AS mdm_core
    WHERE
      1 = 1
      AND {xcfmaterialcore.filters_mdm}
  ),
  MDM_EXT_ATTRB AS (
    SELECT
      mdm_ext_attrb.SCPProductFlag,
      mdm_ext_attrb.SCPProductCategoryName,
      mdm_ext_attrb.SCPProductCategoryCode,
      mdm_ext_attrb.SCPProductionTechnologyName,
      mdm_ext_attrb.SystemID,
      mdm_ext_attrb.XTNDFSystemID,
      mdm_ext_attrb.MaterialID
    FROM
      {xcfmaterialscpextendedattribute} AS mdm_ext_attrb
    WHERE
      1 = 1
      AND {common_filters.mdm_mosaic_europe}
  ),
  JDA_EXT_ATTRB AS (
    SELECT
      SupplyChainPlanningConsumerFormatName,
      SupplyChainPlanningSegmentationText,
      SupplyChainPlanningProductionTechnologyName,
      SupplyChainPlanningProductionSubTechnologyName,
      SupplyChainPlanningContainerLevel2Code,
      SupplyChainPlanningHarmonizedContainerCode,
      SupplyChainPlanningPackContainerTechnologyCode,
      MaterialId,
      SystemID,
      XTNDFSystemID,
      CustomBrandName,
      SupplyChainPlanningProductCategoryName,
      CustomPackContainerName,
      CustomFlavourName,
      CustomBrandGroupName,
      CustomProductLineName,
      CustomProductionTechnologyName,
      CustomPackSizeName,
      CustomSubBrandName
    FROM
      {xcfmaterialsupplychainplanningextendattribute}
    WHERE
      1 = 1
      AND {common_filters.jda_config}
      AND {xcfmaterialsupplychainplanningextendattribute.filters}
  ),
  Mosaic_silver_view AS (
    SELECT
      DISTINCT CASE
        WHEN SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9) LIKE '%NPD_%' THEN CONCAT(
          SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9), "_21")
        WHEN LTRIM('0', SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9)) = '' THEN NULL
        WHEN SourceSystemid = 627 THEN CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),"_13") 
        WHEN SourceSystemid = 392 THEN CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),"_10") 
        WHEN SourceSystemid = 733 THEN CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),"_18") 
        WHEN SourceSystemid = 732 THEN CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),"_19") 
        WHEN SourceSystemid = 731 THEN CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),"_17") 
        WHEN SourceSystemid = 730 THEN CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),"_16") 
        WHEN SourceSystemid = 515 THEN CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),"_12") 
        WHEN SourceSystemid = 509 THEN CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),"_11") 
        WHEN SourceSystemid = 498 THEN CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),"_07") 
        WHEN SourceSystemid = 383 THEN CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),"_02") 
        WHEN SourceSystemid = 171 THEN CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),"_09") 
        ELSE CONCAT(SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9), "_01")
      END AS PlanningItem,
      MasterMaterialId AS MOSAIC_SKU_CDV,
      CASE
        WHEN LEFT(MatchColumnValue, 9) = '000000000' THEN REPLACE(MatchColumnValue, '000000000', '')
        ELSE MatchColumnValue
      END AS MDMid
    FROM
      {xcfmaterialcrossreference}
    WHERE
      1=1
      AND {xcfmaterialcrossreference.filters}
  ),
  MOSAIC_O9_MAP AS (
    SELECT
      DISTINCT CASE
        WHEN SellingSKUCode LIKE "NPD_%" THEN CONCAT(SellingSKUCode, "_21")
        ELSE CONCAT(SellingSKUCode, "_01")
      END AS PlanningItem,
      HarmonizedPackTypeName AS PACKTYPE,
      GPRAccoladeId AS PROJECTID,
      "UCView" AS MosaicSource
    FROM
      {mosaicproductderivedview}
    WHERE
      {mosaicproductderivedview.filters}
    UNION ALL
    SELECT
      DISTINCT a.PlanningItem,
      b.HarmonizedPackTypeName AS PACKTYPE,
      b.MaterialInnovationID AS PROJECTID,
      "SilverTable" AS MosaicSource
    FROM
      Mosaic_silver_view AS a
      INNER JOIN {xtnplanningmaterialunit} AS b 
      ON a.MOSAIC_SKU_CDV = b.PlanningMaterialGroupID
    WHERE
       NOT EXISTS (
        SELECT
          1
        FROM
          {mosaicproductderivedview} u
        WHERE
          u.SellingSKUCode = a.MDMid
          AND {mosaicproductderivedview.filters}
      )
      AND {xtnplanningmaterialunit.filters}
    
    
  ),
  MDM_CLSSFN AS (
    SELECT
      mdm_clssfn.MaterialClassificationValue,
      mdm_clssfn.SystemId,
      mdm_clssfn.MaterialId
    FROM
      {xcfmaterialclassification} AS mdm_clssfn
    WHERE
      1 = 1
      AND {xcfmaterialclassification.filters}
  ),
  All_JDA_MDM_FG_Items AS (
    SELECT DISTINCT jda_core.MaterialId AS PlanningItem
    FROM JDA_CORE AS jda_core
      INNER JOIN MDM_CORE AS mdm_core ON jda_core.MaterialIdMDM = mdm_core.MaterialIdJDA
      AND jda_core.JDACode = mdm_core.JDACode
      AND jda_core.MaterialTypeName = mdm_core.MaterialTypeName
      AND jda_core.MaterialTypeName = 'FG'
  ),
  gdo_56 AS (
    SELECT
      item AS planningitem,
      CASE
        WHEN IBPDmdgroup IN ('NL_EX_NORWAY','NL_EX_SWEDEN','NL_EX_DENMARK','NL_EX_ICELAND','NL_EX_FINLAND',
                           'NO_DIST_NORWAY_D','SE_DIST_SWEDEN_D','FI_DIST_FINLAND_D','IS_DIST_ICELAND_D','DK_DIST_DENMARK_D') THEN 'NOR'
        WHEN LEFT(IBPDmdgroup, 6) = 'NL_NOR' THEN 'NOR'
        WHEN LEFT(IBPDmdgroup, 2) = 'IE' THEN 'GB'
        ELSE LEFT(IBPDmdgroup, 2)
      END AS IBPDemandGroup
    FROM {europeedwforecastvw}
  ),
  unique_gdo56_items AS (
    SELECT DISTINCT planningitem FROM gdo_56
  ),
  gdo_101 AS (
    SELECT
      a.MaterialId AS planningitem,
      CASE
        WHEN a.IBPDemandGroup IN ('NL_EX_NORWAY','NL_EX_SWEDEN','NL_EX_DENMARK','NL_EX_ICELAND','NL_EX_FINLAND',
                                'NO_DIST_NORWAY_D','SE_DIST_SWEDEN_D','FI_DIST_FINLAND_D','IS_DIST_ICELAND_D','DK_DIST_DENMARK_D') THEN 'NOR'
        WHEN LEFT(a.IBPDemandGroup, 6) = 'NL_NOR' THEN 'NOR'
        WHEN a.IBPDemandGroup LIKE 'PT_EX%' THEN 'PT#EX'
        ELSE LEFT(a.IBPDemandGroup, 2)
      END AS IBPDemandGroup
    FROM (select MaterialId,IBPDemandGroup from {supplychainplanmaterialdfudemandforecastsummary} where {supplychainplanmaterialdfudemandforecastsummary.filters1}) a
      LEFT JOIN unique_gdo56_items b ON a.MaterialId = b.planningitem
    WHERE b.planningitem IS NULL
  ),
  gdo_56_101 AS (
    SELECT planningitem, IBPDemandGroup FROM gdo_56
    UNION ALL
    SELECT planningitem, IBPDemandGroup FROM gdo_101
  ),
  unique_gdo56_101_items AS (
    SELECT DISTINCT planningitem FROM gdo_56_101
  ),
  gdo_94 AS (
    SELECT DISTINCT a.PlanningItem,
      CASE
        WHEN a.IBPDemandGroup IN ('NL_EX_NORWAY','NL_EX_SWEDEN','NL_EX_DENMARK','NL_EX_ICELAND','NL_EX_FINLAND',
                                'NO_DIST_NORWAY_D','SE_DIST_SWEDEN_D','FI_DIST_FINLAND_D','IS_DIST_ICELAND_D','DK_DIST_DENMARK_D') THEN 'NOR'
        WHEN LEFT(a.IBPDemandGroup, 6) = 'NL_NOR' THEN 'NOR'
        WHEN LEFT(a.IBPDemandGroup, 2) = 'IE' THEN 'GB' 
        ELSE LEFT(a.IBPDemandGroup, 2)
      END AS IBPDemandGroup
    FROM {europedfulowestlevelo9vw} a
      LEFT JOIN unique_gdo56_101_items b ON a.PlanningItem = b.planningitem
    WHERE {supplychainplanmaterialdfudemandforecastsummary.filters}
  ),
  gdo_56_101_94 AS (
    SELECT planningitem, IBPDemandGroup FROM gdo_56_101
    UNION ALL
    SELECT planningitem, IBPDemandGroup FROM gdo_94
  ),
  unique_gdo56_101_94_items AS (
    SELECT DISTINCT planningitem FROM gdo_56_101_94
  ),
  BY_DFU_filtered as (
    select distinct 
    MaterialId as planningitem, 
    left(DemandGroupCode,2) as IBPDemandGroup
    from {xtnsupplychaindemandforecastunit}
    where {xtnsupplychaindemandforecastunit.filters}
    and XTNUpdatedTime = (select max(XTNUpdatedTime) from {xtnsupplychaindemandforecastunit} where {xtnsupplychaindemandforecastunit.filters})
  ),
  BY_DFU as (
    select distinct a.planningitem, a.IBPDemandGroup
    from BY_DFU_filtered a
    left join unique_gdo56_101_94_items b
    on a.planningitem = b.planningitem
    where b.planningitem is null
  ),
  gdo_56_101_94_BY_DFU AS (
    SELECT planningitem, IBPDemandGroup FROM gdo_56_101_94
    UNION ALL
    SELECT planningitem, IBPDemandGroup FROM BY_DFU
  ),
  unique_gdo56_101_94_BY_DFU_items AS (
    SELECT DISTINCT planningitem FROM gdo_56_101_94_BY_DFU
  ),
  gdo_56_101_94_BY_DFU_selling_country AS (
    SELECT planningitem, ARRAY_JOIN(COLLECT_SET(IBPDemandGroup), '_') AS skucountry
    FROM gdo_56_101_94_BY_DFU
    GROUP BY planningitem
  ),
  items_components_bom AS (
    SELECT DISTINCT a.Component AS planningitem, a.Item AS ParentItem
    FROM {europebomvw} a
      INNER JOIN All_JDA_MDM_FG_Items c ON a.Component = c.planningitem
      LEFT JOIN unique_gdo56_101_94_BY_DFU_items b ON a.Component = b.planningitem
    WHERE {supplychainplanmaterialdfudemandforecastsummary.filters}
  ),
  bomsubordbase AS (
    SELECT bom.planningitem, bom.ParentItem, fssc.skucountry
    FROM items_components_bom bom
      LEFT JOIN gdo_56_101_94_BY_DFU_selling_country fssc ON bom.ParentItem = fssc.planningitem
  ),
  bom_selling_country AS (
    SELECT planningitem,
      CASE
        WHEN ARRAY_JOIN(COLLECT_SET(skucountry), '_') = '' THEN NULL
        ELSE ARRAY_JOIN(COLLECT_SET(skucountry), '_')
      END AS skucountry
    FROM bomsubordbase
    GROUP BY planningitem
  ),
  gdo_56_101_94_BY_DFU_selling_country_bom AS (
    SELECT planningitem AS MaterialId, skucountry AS sellingcountry FROM gdo_56_101_94_BY_DFU_selling_country
    UNION ALL
    SELECT planningitem AS MaterialId, skucountry AS sellingcountry FROM bom_selling_country where skucountry is not null --##BUG26630499
  ),
  gdo_56_101_94_BY_DFU_selling_country_bom_items as (    --##CR
    select distinct MaterialId
    from gdo_56_101_94_BY_DFU_selling_country_bom
  ),
  101_net as(    --##CR
    SELECT 101A.Item,
    101A.PlanningLocation
    from {EuropeNetDemandVW} 101A --SupplyChainPlanNetDemandOperationExecutionAndPlan
    left join gdo_56_101_94_BY_DFU_selling_country_bom_items 56_101_94_84_items
    on 101A.Item=56_101_94_84_items.materialid
    where 56_101_94_84_items.materialid is null
  ),
  101_net_loc as(    --##CR
    select 101_net.Item,gdo2.CountryCode from 101_net
    left join (select LocationId, CountryCode from 
    {location_gold} 
    where {location_gold.filters}) gdo2
    on 101_net.PlanningLocation=gdo2.Locationid
  ),
101_net_loc_sc as(    --##CR
  SELECT
      Item,
      ARRAY_JOIN(COLLECT_SET(CountryCode), '_') as skucountry
    FROM
      101_net_loc
    GROUP BY
      Item
      ),
  selling_country_logic AS (     --##CR
    SELECT
      MaterialId,
      sellingcountry
    FROM
      gdo_56_101_94_BY_DFU_selling_country_bom
    UNION ALL
    SELECT
      item AS MaterialId,
      skucountry AS sellingcountry
    FROM
      101_net_loc_sc
  ),
  GDO_001_BASE AS (
    SELECT
      mdm_core.ClientId, 
      mdm_core.InstanceId, 
      jda_core.MaterialId, 
      mdm_core.MaterialName, 
      mdm_core.MaterialStatusCode,
      mdm_ext_attrb.SCPProductFlag, 
      mdm_core.MaterialUnitOfMeasureCode, 
      CASE 
        WHEN jda_core.MaterialTypeName = 'SFG' 
          THEN COALESCE(mdm_core.FlavorName, NULLIF(TRIM(jda_ext_attrb.CustomFlavourName),''), 'NA')
        ELSE mdm_core.FlavorName 
      END AS FlavorName,  
      mdm_core.FlavorCode,
      mdm_core.MaterialTypeCode, 
      UOM_PAK.DenominatorBaseUnitofMeasureConversion, 
      UOM_PAK.NumeratorBaseUnitofMeasureConversion,
      UOM_PAL.PalletHeight, 
      CASE 
        WHEN jda_core.MaterialTypeName = 'SFG' 
          THEN COALESCE(mdm_core.PackageSizeName, NULLIF(TRIM(jda_ext_attrb.CustomPackSizeName),''), 'NA')
        ELSE mdm_core.PackageSizeName 
      END AS PackageSizeName, 
      mdm_core.PackageSizeCode, 
      CASE 
        WHEN jda_core.MaterialTypeName = 'SFG' 
          THEN COALESCE(mdm_core.PackageTypeName, NULLIF(TRIM(jda_ext_attrb.CustomPackContainerName),''), 'NA')
        ELSE mdm_core.PackageTypeName 
      END AS PackageTypeName,
      mdm_core.PackageTypeCode,
      CASE 
        WHEN jda_core.MaterialTypeName = 'SFG' 
          THEN COALESCE(mdm_core.SubBrandName, NULLIF(TRIM(jda_ext_attrb.CustomSubBrandName),''), 'NA')
        ELSE mdm_core.SubBrandName 
      END AS SubBrandName, 
      mdm_core.SubBrandCode, 
      CASE 
        WHEN jda_core.MaterialTypeName = 'SFG' 
          THEN COALESCE(mdm_core.BrandName, NULLIF(TRIM(jda_ext_attrb.CustomBrandName),''), 'NA')
        ELSE mdm_core.BrandName 
      END AS BrandName,  
      mdm_core.BrandCode, 
      CASE 
        WHEN jda_core.MaterialTypeName = 'SFG' 
          THEN COALESCE(mdm_core.BrandGroupName, NULLIF(TRIM(jda_ext_attrb.CustomBrandGroupName),''), 'NA')
        ELSE mdm_core.BrandGroupName 
      END AS BrandGroupName, 
      mdm_core.BrandGroupCode, 
      CASE 
        WHEN jda_core.MaterialTypeName = 'SFG' 
          THEN COALESCE(mdm_core.ProductGroupName, NULLIF(TRIM(jda_ext_attrb.CustomProductLineName),''), 'NA')
        ELSE mdm_core.ProductGroupName 
      END AS ProductGroupName, 
      mdm_core.ProductGroupCode, 
      CASE 
        WHEN jda_core.MaterialTypeName = 'SFG' 
          THEN COALESCE(mdm_ext_attrb.SCPProductCategoryName, NULLIF(TRIM(jda_ext_attrb.SupplyChainPlanningProductCategoryName),''), 'NA')
        ELSE mdm_ext_attrb.SCPProductCategoryName 
      END AS SCPProductCategoryName,
      mdm_ext_attrb.SCPProductCategoryCode, 
      jda_core.CountryCode, 
      mdm_core.SubBrandShortName, 
      mdm_core.PackageTypeShortName,
      mdm_core.PackageSizeShortName, 
      mdm_core.FlavorShortName, 
      jda_ext_attrb.SupplyChainPlanningConsumerFormatName,
      mdm_core.MaterialGroupName, 
      mdm_loc_attrb.PurchasingGroupName, 
      jda_ext_attrb.SupplyChainPlanningSegmentationText,
      jda_ext_attrb.SupplyChainPlanningProductionTechnologyName, 
      mom.PROJECTID, 
      mom.PACKTYPE, 
      CASE 
        WHEN jda_core.MaterialTypeName = 'SFG' 
          THEN COALESCE(mdm_ext_attrb.SCPProductionTechnologyName, NULLIF(TRIM(jda_ext_attrb.CustomProductionTechnologyName),''), 'NA')
        ELSE mdm_ext_attrb.SCPProductionTechnologyName 
      END AS SCPProductionTechnologyName,
      jda_ext_attrb.SupplyChainPlanningProductionSubTechnologyName, 
      mdm_core.SystemId,
      --##chg
      coalesce(UOM_PAK.DenominatorBaseUnitofMeasureConversion,1) as defaulted_PAK_denominator,   
      UOM_DS.DenominatorBaseUnitofMeasureConversion AS DS_DenominatorBaseUnitofMeasureConversion,  
      UOM_DS.NumeratorBaseUnitofMeasureConversion AS DS_NumeratorBaseUnitofMeasureConversion,   
      UOM_ZCP.DenominatorBaseUnitofMeasureConversion AS ZCP_DenominatorBaseUnitofMeasureConversion,   
      coalesce(UOM_ZCP.DenominatorBaseUnitofMeasureConversion,1) as defaulted_ZCP_denominator,   
      UOM_ZCP.NumeratorBaseUnitofMeasureConversion AS ZCP_NumeratorBaseUnitofMeasureConversion,   
      UOM_ST.DenominatorBaseUnitofMeasureConversion AS ST_DenominatorBaseUnitofMeasureConversion,   
      coalesce(UOM_ST.DenominatorBaseUnitofMeasureConversion,1) as defaulted_ST_denominator,   
      UOM_ST.NumeratorBaseUnitofMeasureConversion AS ST_NumeratorBaseUnitofMeasureConversion,   
      --##chg
      ---newmulti
      (UOM_ZCP.NumeratorBaseUnitofMeasureConversion/UOM_ZCP.DenominatorBaseUnitofMeasureConversion) AS ZCP_Factor,
      (UOM_PAK.NumeratorBaseUnitofMeasureConversion/UOM_PAK.DenominatorBaseUnitofMeasureConversion) AS PAK_Factor,
      (UOM_ZCP.DenominatorBaseUnitofMeasureConversion/UOM_ZCP.NumeratorBaseUnitofMeasureConversion) AS Inv_ZCP_Factor,
      (UOM_PAK.DenominatorBaseUnitofMeasureConversion/UOM_PAK.NumeratorBaseUnitofMeasureConversion) AS Inv_PAK_Factor,
    ---newmulti
      UOM_CS.DenominatorBaseUnitofMeasureConversion AS PlanningUOMDenominatorBaseUnitofMeasureConversion,
      UOM_CS.NumeratorBaseUnitofMeasureConversion AS PlanningUOMNumeratorBaseUnitofMeasureConversion,
      mdm_core.ReportingEquivalentVolumeName, mdm_core.ReportingEquivalentPackageFormatName,
      UOM_L.NumeratorBaseUnitofMeasureConversion AS NumeratorBaseUnitofMeasureConversionInLiters,
      UOM_L.DenominatorBaseUnitofMeasureConversion AS DenominatorBaseUnitofMeasureConversionInLiters,
      UOM_KG.DenominatorBaseUnitofMeasureConversion AS DenominatorBaseUnitofMeasureConversionInKg,
      UOM_KG.NumeratorBaseUnitofMeasureConversion AS NumeratorBaseUnitofMeasureConversionInKg,
      CASE
        WHEN UOM.NumeratorBaseUnitofMeasureConversion = 0 THEN 0
        ELSE CAST(UOM.DenominatorBaseUnitofMeasureConversion AS DECIMAL(38, 8)) / CAST(UOM.NumeratorBaseUnitofMeasureConversion AS DECIMAL(38, 8))
      END AS FACTOR,
      (case when DS_DenominatorBaseUnitofMeasureConversion is null THEN "NON_DISPLAY"
      when DS_DenominatorBaseUnitofMeasureConversion=1 THEN "DISPLAY"
      end) as display_indicator,     --##chg
      mdm_clssfn.MaterialClassificationValue,
      jda_ext_attrb.SupplyChainPlanningContainerLevel2Code, jda_ext_attrb.SupplyChainPlanningHarmonizedContainerCode,
      jda_ext_attrb.SupplyChainPlanningPackContainerTechnologyCode, mdm_core.XTNDFSystemId,
      mdm_core.XTNDFReportingUnitId, jda_core.XTNMarketCode,
      jda_core.MaterialTypeName
    FROM JDA_CORE AS jda_core
      INNER JOIN MDM_CORE AS mdm_core ON jda_core.MaterialIdMDM = mdm_core.MaterialIdJDA
        AND jda_core.JDACode = mdm_core.JDACode AND jda_core.MaterialTypeName = mdm_core.MaterialTypeName
      LEFT OUTER JOIN MDM_EXT_ATTRB AS mdm_ext_attrb ON mdm_ext_attrb.SystemID = mdm_core.SystemId AND mdm_ext_attrb.MaterialID = mdm_core.MaterialId
      LEFT OUTER JOIN MDM_LOC_ATTRB AS mdm_loc_attrb ON mdm_loc_attrb.SystemId = mdm_core.SystemId AND mdm_loc_attrb.MaterialId = mdm_core.MaterialId
      LEFT OUTER JOIN JDA_EXT_ATTRB AS jda_ext_attrb ON jda_ext_attrb.XTNDFSystemID = jda_core.XTNDFSystemID AND jda_ext_attrb.SystemID = jda_core.SystemID AND jda_ext_attrb.MaterialId = jda_core.MaterialId
      LEFT OUTER JOIN MOSAIC_O9_MAP AS mom ON mom.PlanningItem = jda_core.MaterialId
      LEFT OUTER JOIN {xcfmaterialcrossreference} AS mosaic_xref ON mosaic_xref.MatchColumnValue = mdm_core.MaterialID
      AND mosaic_xref.SourceSystemId = mdm_core.SystemID AND mosaic_xref.SystemID IN (585) AND mosaic_xref.xtndfSystemID IN (1585) AND mosaic_xref.XTNDFReportingUnitId IN (100009)
      LEFT OUTER JOIN UOM_ALL AS UOM_PAK ON UOM_PAK.SystemID = mdm_core.SystemId AND UOM_PAK.MaterialID = mdm_core.MaterialId AND UOM_PAK.MaterialUnitofMeasureCode = 'PAK'
      --#chg
      LEFT OUTER JOIN UOM_ALL AS UOM_DS ON UOM_DS.SystemID = mdm_core.SystemId   
      AND UOM_DS.MaterialID = mdm_core.MaterialId        
      AND UOM_DS.MaterialUnitofMeasureCode = 'DS'        
      LEFT OUTER JOIN UOM_ALL AS UOM_ZCP ON UOM_ZCP.SystemID = mdm_core.SystemId   
      AND UOM_ZCP.MaterialID = mdm_core.MaterialId    
      AND UOM_ZCP.MaterialUnitofMeasureCode = 'ZCP'       
      LEFT OUTER JOIN UOM_ALL AS UOM_ST ON UOM_ST.SystemID = mdm_core.SystemId 
      AND UOM_ST.MaterialID = mdm_core.MaterialId       
      AND UOM_ST.MaterialUnitofMeasureCode = 'ST'  
      --#chg       
      LEFT OUTER JOIN UOM_ALL AS UOM_CS ON UOM_CS.SystemID = mdm_core.SystemId AND UOM_CS.MaterialID = mdm_core.MaterialId AND UOM_CS.MaterialUnitofMeasureCode = 'CS'
      LEFT OUTER JOIN UOM_ALL AS UOM_L ON UOM_L.SystemID = mdm_core.SystemId AND UOM_L.MaterialID = mdm_core.MaterialId AND UOM_L.MaterialUnitofMeasureCode = 'L'
      LEFT OUTER JOIN UOM_ALL AS UOM_KG ON UOM_KG.SystemID = mdm_core.SystemId AND UOM_KG.MaterialID = mdm_core.MaterialId AND UOM_KG.MaterialUnitofMeasureCode = 'KG'
      LEFT OUTER JOIN UOM_ALL AS UOM ON UOM.SystemID = mdm_core.SystemId AND UOM.MaterialID = mdm_core.MaterialId AND UOM.MaterialUnitofMeasureCode = 'EA'
      LEFT OUTER JOIN UOM_ALL AS UOM_PAL ON UOM_PAL.SystemID = mdm_core.SystemId AND UOM_PAL.MaterialID = mdm_core.MaterialId AND UOM_PAL.MaterialUnitofMeasureCode = 'PAL'
      LEFT OUTER JOIN MDM_CLSSFN AS mdm_clssfn ON mdm_clssfn.SystemId = mdm_core.SystemId AND mdm_clssfn.MaterialId = mdm_core.MaterialId
    WHERE 1 = 1
  ),
  -- Lookup tables for code columns
  FlavorCode_lookup AS (
    SELECT 
      FlavorName,
      MAX(FlavorCode) AS FlavorCode
    FROM GDO_001_BASE
    WHERE FlavorCode IS NOT NULL
    GROUP BY FlavorName
  ),
  PackageSizeCode_lookup AS (
    SELECT 
      PackageSizeName,
      MAX(PackageSizeCode) AS PackageSizeCode
    FROM GDO_001_BASE
    WHERE PackageSizeCode IS NOT NULL
    GROUP BY PackageSizeName
  ),
  PackageTypeCode_lookup AS (
    SELECT 
      PackageTypeName,
      MAX(PackageTypeCode) AS PackageTypeCode
    FROM GDO_001_BASE
    WHERE PackageTypeCode IS NOT NULL
    GROUP BY PackageTypeName
  ),
  SubBrandCode_lookup AS (
    SELECT 
      SubBrandName,
      MAX(SubBrandCode) AS SubBrandCode
    FROM GDO_001_BASE
    WHERE SubBrandCode IS NOT NULL
    GROUP BY SubBrandName
  ),
  BrandCode_lookup AS (
    SELECT 
      BrandName,
      MAX(BrandCode) AS BrandCode
    FROM GDO_001_BASE
    WHERE BrandCode IS NOT NULL
    GROUP BY BrandName
  ),
  BrandGroupCode_lookup AS (
    SELECT 
      BrandGroupName,
      MAX(BrandGroupCode) AS BrandGroupCode
    FROM GDO_001_BASE
    WHERE BrandGroupCode IS NOT NULL
    GROUP BY BrandGroupName
  ),
  ProductGroupCode_lookup AS (
    SELECT 
      ProductGroupName,
      MAX(ProductGroupCode) AS ProductGroupCode
    FROM GDO_001_BASE
    WHERE ProductGroupCode IS NOT NULL
    GROUP BY ProductGroupName
  ),
  CategoryCode_lookup AS (
    SELECT 
      SCPProductCategoryName,
      MAX(SCPProductCategoryCode) AS SCPProductCategoryCode
    FROM GDO_001_BASE
    WHERE SCPProductCategoryCode IS NOT NULL
    GROUP BY SCPProductCategoryName
  ),
  GDO_001_BASE_New  AS (
    Select 
      ClientId, 
      InstanceId, 
      MaterialId, 
      MaterialName, 
      MaterialStatusCode, 
      SCPProductFlag, 
      MaterialUnitOfMeasureCode, 
      G1.FlavorName, 
      CASE WHEN MaterialTypeName = 'SFG' THEN COALESCE(G1.FlavorCode, f.FlavorCode, 0) ELSE G1.FlavorCode END AS FlavorCode, 
      MaterialTypeCode, 
      DenominatorBaseUnitofMeasureConversion, 
      NumeratorBaseUnitofMeasureConversion, 
      PalletHeight, 
      G1.PackageSizeName, 
      CASE WHEN MaterialTypeName = 'SFG' THEN COALESCE(G1.PackageSizeCode, p.PackageSizeCode, 0) ELSE G1.PackageSizeCode END AS PackageSizeCode, 
      G1.PackageTypeName, 
      CASE WHEN MaterialTypeName = 'SFG' THEN COALESCE(G1.PackageTypeCode, PT.PackageTypeCode, 0) ELSE G1.PackageTypeCode END AS PackageTypeCode, 
      G1.SubBrandName, 
      CASE WHEN MaterialTypeName = 'SFG' THEN COALESCE(G1.SubBrandCode, sb.SubBrandCode, 0) ELSE G1.SubBrandCode END AS SubBrandCode, 
      G1.BrandName, 
      CASE WHEN MaterialTypeName = 'SFG' THEN COALESCE(G1.BrandCode, b.BrandCode, 0) ELSE G1.BrandCode END AS BrandCode, 
      G1.BrandGroupName, 
      CASE WHEN MaterialTypeName = 'SFG' THEN COALESCE(G1.BrandGroupCode, bg.BrandGroupCode, 0) ELSE G1.BrandGroupCode END AS BrandGroupCode, 
      G1.ProductGroupName, 
      CASE WHEN MaterialTypeName = 'SFG' THEN COALESCE(G1.ProductGroupCode, pg.ProductGroupCode, 0) ELSE G1.ProductGroupCode END AS ProductGroupCode, 
      G1.SCPProductCategoryName, 
      CASE WHEN MaterialTypeName = 'SFG' THEN COALESCE(G1.SCPProductCategoryCode, c.SCPProductCategoryCode, 0) ELSE G1.SCPProductCategoryCode END AS SCPProductCategoryCode, 
      CountryCode, 
      SubBrandShortName, 
      PackageTypeShortName, 
      PackageSizeShortName, 
      FlavorShortName, 
      SupplyChainPlanningConsumerFormatName, 
      MaterialGroupName, 
      PurchasingGroupName, 
      SupplyChainPlanningSegmentationText, 
      SupplyChainPlanningProductionTechnologyName, 
      PROJECTID, 
      PACKTYPE, 
      G1.SCPProductionTechnologyName, 
      SupplyChainPlanningProductionSubTechnologyName, 
      SystemId, 
      defaulted_PAK_denominator, 
      DS_DenominatorBaseUnitofMeasureConversion, 
      DS_NumeratorBaseUnitofMeasureConversion, 
      ZCP_DenominatorBaseUnitofMeasureConversion, 
      defaulted_ZCP_denominator, 
      ZCP_NumeratorBaseUnitofMeasureConversion, 
      ST_DenominatorBaseUnitofMeasureConversion, 
      defaulted_ST_denominator, 
      ST_NumeratorBaseUnitofMeasureConversion, 
      display_indicator, 
      MaterialTypeName, 
      PAK_Factor,  --newmulti
      ZCP_Factor,  --newmulti
      Inv_PAK_Factor,  --newmulti
      Inv_ZCP_Factor,  --newmulti
      PlanningUOMDenominatorBaseUnitofMeasureConversion, 
      PlanningUOMNumeratorBaseUnitofMeasureConversion, 
      ReportingEquivalentVolumeName, 
      ReportingEquivalentPackageFormatName, 
      NumeratorBaseUnitofMeasureConversionInLiters, 
      DenominatorBaseUnitofMeasureConversionInLiters, 
      DenominatorBaseUnitofMeasureConversionInKg, 
      NumeratorBaseUnitofMeasureConversionInKg, 
      FACTOR, 
      MaterialClassificationValue,
      SupplyChainPlanningContainerLevel2Code, 
      SupplyChainPlanningHarmonizedContainerCode, 
      SupplyChainPlanningPackContainerTechnologyCode, 
      XTNDFSystemId, 
      XTNDFReportingUnitId, 
      XTNMarketCode 
    FROM 
      GDO_001_BASE G1 
      LEFT JOIN FlavorCode_lookup f ON f.FlavorName = G1.FlavorName 
      LEFT JOIN PackageSizeCode_Lookup p ON p.PackageSizeName = G1.PackageSizeName 
      LEFT JOIN PackageTypeCode_Lookup PT ON PT.PackageTypeName = G1.PackageTypeName 
      LEFT JOIN SubBrandCode_Lookup sb ON sb.SubBrandName = G1.SubBrandName 
      LEFT JOIN BrandCode_Lookup b ON b.BrandName = G1.BrandName 
      LEFT JOIN BrandGroupCode_lookup bg ON bg.BrandGroupName = G1.BrandGroupName 
      LEFT JOIN ProductGroupCode_lookup pg ON pg.ProductGroupName = G1.ProductGroupName 
      LEFT JOIN CategoryCode_lookup c ON c.SCPProductCategoryName = G1.SCPProductCategoryName
  ),
  single_pack as(     --#chg
    select Country,	Category,	L3_Product_Group,	PlanningItem,
    cast ((case when upper(Exact_Size_From) ="ASSORTED" THEN -9999999
    else Exact_Size_From
    end) AS DOUBLE) as Exact_Size_From,
    cast((case when upper(Exact_Size_To) ="ASSORTED" THEN -9999999
    else Exact_Size_To
    end) AS DOUBLE) as Exact_Size_To,	
    Size_Category
    from
    {single_pack_size_uk_pl}
  ),
  GDO_001_INT1 AS (
    SELECT
      ClientId, InstanceId, MaterialId, MaterialName, MaterialStatusCode,
      CASE
        WHEN SystemID IN (8) AND MaterialStatusCode IN ('Z2', 'Z3', 'Z7', 'Z8') AND SCPProductFlag = 'Y' THEN 'Active'
        WHEN SystemID IN (516, 518, 961) AND UPPER(MaterialStatusCode) = 'ACTIVE' AND SCPProductFlag = 'Y' THEN 'Active'
        WHEN SystemID IN (255) AND (MaterialStatusCode IS NULL OR MaterialStatusCode = '') AND SCPProductFlag = 'Y' THEN 'Active'
        WHEN SystemID IN (627) AND MaterialStatusCode = 'MA' AND SCPProductFlag = 'Y' THEN 'Active'
        ELSE 'Inactive'
      END AS ItemStatus,
      MaterialUnitOfMeasureCode, FlavorName, FlavorCode, MaterialTypeCode,
      CASE                 
        WHEN MaterialTypeCode = '52' and systemid=627 THEN CASE
            WHEN ZCP_DenominatorBaseUnitofMeasureConversion = 0
            OR ZCP_DenominatorBaseUnitofMeasureConversion IS NULL
            OR ZCP_NumeratorBaseUnitofMeasureConversion = 0
            OR ZCP_NumeratorBaseUnitofMeasureConversion IS NULL THEN CASE
              WHEN PlanningUOMDenominatorBaseUnitofMeasureConversion = 0
              OR PlanningUOMDenominatorBaseUnitofMeasureConversion IS NULL THEN '1 PAK * 1 CASE'
              ELSE '1 PAK * ' || CAST(
                IF (CAST(
                  PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion AS INTEGER
                )=0 , 1,  CAST(
                  PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion AS INTEGER
                )) AS VARCHAR(100)
              ) || ' CASE'
            END
            ELSE NVL(
              CAST(
                IF(CAST(
                  ZCP_NumeratorBaseUnitofMeasureConversion / ZCP_DenominatorBaseUnitofMeasureConversion AS INTEGER
                )=0,1,CAST(
                  ZCP_NumeratorBaseUnitofMeasureConversion / ZCP_DenominatorBaseUnitofMeasureConversion AS INTEGER
                )) AS VARCHAR(100)
              ),
              ''
            ) || ' PAK * ' || NVL(
              CAST(
                IF (CAST(
                  (
                    PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion
                  ) / (
                    ZCP_NumeratorBaseUnitofMeasureConversion / ZCP_DenominatorBaseUnitofMeasureConversion
                  ) AS INTEGER
                )=0,1, CAST(
                  (
                    PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion
                  ) / (
                    ZCP_NumeratorBaseUnitofMeasureConversion / ZCP_DenominatorBaseUnitofMeasureConversion
                  ) AS INTEGER
                )
                ) AS VARCHAR(100)
              ),
              ''
            ) || ' CASE'
          END
      ELSE     
        CASE
          WHEN MaterialTypeCode = '52' THEN CASE
            WHEN DenominatorBaseUnitofMeasureConversion = 0
            OR DenominatorBaseUnitofMeasureConversion IS NULL
            OR NumeratorBaseUnitofMeasureConversion = 0
            OR NumeratorBaseUnitofMeasureConversion IS NULL THEN CASE
              WHEN PlanningUOMDenominatorBaseUnitofMeasureConversion = 0
              OR PlanningUOMDenominatorBaseUnitofMeasureConversion IS NULL THEN '1 PAK * 1 CASE'
              ELSE '1 PAK * ' || CAST(
                if (CAST(
                  PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion AS INTEGER
                )=0, 1, CAST(
                  PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion AS INTEGER
                )
                ) AS VARCHAR(100)
              ) || ' CASE'
            END
            ELSE NVL(
              CAST(
                if(CAST(
                  NumeratorBaseUnitofMeasureConversion / DenominatorBaseUnitofMeasureConversion AS INTEGER
                )=0,1,CAST(
                  NumeratorBaseUnitofMeasureConversion / DenominatorBaseUnitofMeasureConversion AS INTEGER
                )
                ) AS VARCHAR(100)
              ),
              ''
            ) || ' PAK * ' || NVL(
              CAST(
                if (CAST(
                  (
                    PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion
                  ) / (
                    NumeratorBaseUnitofMeasureConversion / DenominatorBaseUnitofMeasureConversion
                  ) AS INTEGER
                )=0,1,CAST(
                  (
                    PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion
                  ) / (
                    NumeratorBaseUnitofMeasureConversion / DenominatorBaseUnitofMeasureConversion
                  ) AS INTEGER
                )
                ) AS VARCHAR(100)
              ),
              ''
            ) || ' CASE'
          END
        END 
      END  AS PackageName,    --#chg
      CASE
        WHEN MaterialTypeCode = '52' THEN CASE
          WHEN DenominatorBaseUnitofMeasureConversion = 0 OR DenominatorBaseUnitofMeasureConversion IS NULL
            OR NumeratorBaseUnitofMeasureConversion = 0 OR NumeratorBaseUnitofMeasureConversion IS NULL THEN 
            CASE
              WHEN PlanningUOMDenominatorBaseUnitofMeasureConversion = 0 OR PlanningUOMDenominatorBaseUnitofMeasureConversion IS NULL THEN '1 PAK * 1 CASE'
              ELSE '1PAK_' || CAST(CAST(PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion AS INTEGER) AS VARCHAR(100)) || 'CASE'
            END
          ELSE NVL(CAST(CAST(NumeratorBaseUnitofMeasureConversion / DenominatorBaseUnitofMeasureConversion AS INTEGER) AS VARCHAR(100)), '') 
            || 'PAK_' || NVL(CAST(CAST((PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion) / 
            (NumeratorBaseUnitofMeasureConversion / DenominatorBaseUnitofMeasureConversion) AS INTEGER) AS VARCHAR(100)), '') || 'CASE'
        END
      END AS PackageCountCode,
      CAST(
        (CASE WHEN PackageSizeName="ASSORTED" THEN -9999999
        ELSE SPLIT(PackageSizeName," ")[0]
        END) AS DOUBLE 
      ) AS pgt_PackageSizeName,    --##chg
      (CASE WHEN PackageSizeName="ASSORTED" THEN "ASSORTED" 
      ELSE SPLIT(PackageSizeName," ")[1]
      END) AS Unit_PackageSizeName,     --##chg
      CAST(
      (CASE WHEN PackageSizeName="ASSORTED" THEN -9999999
      WHEN UPPER(SPLIT(PackageSizeName," ")[1]) in ("KG","L") THEN SPLIT(PackageSizeName," ")[0]*1000
      WHEN UPPER(SPLIT(PackageSizeName," ")[1]) in ("G","ML") THEN SPLIT(PackageSizeName," ")[0]
      END) AS DOUBLE) AS conv_pgt_PackageSizeName,    --##chg
      PackageSizeName AS l_Orginal_PackageSizeName,   --##chg
      PackageSizeCode as l_Orginal_PackageSizeCode,   --##chg
      (
        CASE
          WHEN countrycode IN ("GB", "PL", "IE") THEN defaulted_ZCP_denominator  --multi
          ELSE GREATEST(
            IF(CAST(ZCP_Factor AS integer)=0,1,CAST(ZCP_Factor AS integer)), 
            IF(CAST(PAK_Factor AS integer)=0,1,CAST(PAK_Factor AS integer)), 
            IF(CAST(Inv_ZCP_Factor AS integer)=0,1,CAST(Inv_ZCP_Factor AS integer)), 
            IF(CAST(Inv_PAK_Factor AS integer)=0,1,CAST(Inv_PAK_Factor AS integer))
          )
        END
      ) AS Inners,   --newmulti
      PackageTypeName, PackageTypeCode, SubBrandName, SubBrandCode, BrandName, BrandCode,
      BrandGroupName, BrandGroupCode, ProductGroupName, ProductGroupCode, SCPProductCategoryName, SCPProductCategoryCode,
      CASE
        WHEN MaterialTypeCode = '52' THEN 'FG'
        WHEN MaterialTypeCode = '75' THEN 'SFG'
        WHEN MaterialTypeCode = '58' THEN 'ING'
        WHEN MaterialTypeCode = '67' THEN 'PKG'
      END AS ItemType,
      CASE
        WHEN
          (
            MaterialTypeCode = 52 AND countrycode IN ("GB", "PL", "IE")
          )
        THEN
          (
            CASE
              WHEN
                display_indicator = "NON_DISPLAY"
                and defaulted_ZCP_denominator = 1
              THEN
                "Single Pack"
              WHEN
                display_indicator = "NON_DISPLAY"
                and defaulted_ZCP_denominator > 1
              THEN
                "Multipack Pack"
              WHEN
                display_indicator = "DISPLAY"
                and ceiling(defaulted_ZCP_denominator / defaulted_ST_denominator) = 1
              THEN
                "Single Pack"
              WHEN
                display_indicator = "DISPLAY"
                and ceiling(defaulted_ZCP_denominator / defaulted_ST_denominator) > 1
              THEN
                "Multipack Pack"
            END
          )
        WHEN
          MaterialTypeCode = 52
        THEN
          (
            CASE
                WHEN COALESCE(PAK_Factor,1)<>1 or COALESCE(ZCP_Factor,1)<>1 THEN "Multipack Pack"
                ELSE "Single Pack"
            END
          )
        ELSE 'Single Pack'
      END AS Multipack,   --newmulti
      CASE
        WHEN MaterialTypeCode = 52 THEN (NVL(BrandName, 'null 1') || '-' || NVL(SubBrandShortName, 'null 2') || '-' || 
          NVL(ReportingEquivalentVolumeName, 'null 3') || '-' || NVL(ReportingEquivalentPackageFormatName, 'null 4') || '-' || 
          NVL(FlavorName, 'null 5'))
        ELSE NULL
      END AS ConsumerRetailUnit,
      SupplyChainPlanningProductionTechnologyName,
      CASE
        WHEN MaterialTypeCode = 52 THEN (NVL(BrandName, 'null 1') || '-' || NVL(SubBrandShortName, 'null 2') || '-' || 
          NVL(PackageTypeShortName, 'null 3') || '-' || TRIM(ROUND(CASE
            WHEN SCPProductCategoryCode IN ('2', '3') THEN (DenominatorBaseUnitofMeasureConversionInLiters / 
              NumeratorBaseUnitofMeasureConversionInLiters / NVL(FACTOR, 1))
            WHEN SCPProductCategoryCode IN ('1', '4', '6') THEN (DenominatorBaseUnitofMeasureConversionInKg / 
              NumeratorBaseUnitofMeasureConversionInKg / NVL(FACTOR, 1))
            ELSE (PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion * NVL(FACTOR, 1))
          END * 1000, 0)) || '-' || NVL(FlavorName, '') || '-' || TRIM(ROUND(PlanningUOMNumeratorBaseUnitofMeasureConversion / 
          PlanningUOMDenominatorBaseUnitofMeasureConversion * NVL(FACTOR, 1), 0)))
        ELSE NULL
      END AS CaseCount,
      SubBrandShortName, PackageTypeShortName, PackageSizeShortName, FlavorShortName,
      SupplyChainPlanningConsumerFormatName, MaterialGroupName, PurchasingGroupName, SupplyChainPlanningSegmentationText,
      PalletHeight, PROJECTID, PACKTYPE, SCPProductionTechnologyName, SupplyChainPlanningProductionSubTechnologyName,
      SystemId, CountryCode,
      CASE
        WHEN BrandGroupCode IN ('34','51','57','75','78','82','159','160','162','193','198','201','205','208','214') THEN 'Y'
        ELSE 'N'
      END AS MixedPacksIndicator,
      CASE WHEN MaterialClassificationValue = 'Y' THEN 1 ELSE 0 END AS MaterialClassificationValue,
      SupplyChainPlanningContainerLevel2Code, SupplyChainPlanningHarmonizedContainerCode, SupplyChainPlanningPackContainerTechnologyCode,
      XTNDFSystemId, XTNDFReportingUnitId, XTNMarketCode
    FROM GDO_001_BASE_New
  ),
  SHIPMENTS AS (
    SELECT DISTINCT IBPDemandGroup, PlanningItem FROM {europeshipmenthistoryvw}
  ),
  SELLING_COUNTRY_CTE AS (
    SELECT DISTINCT p.MaterialId, -- sc.sellingcountry
    replace(ARRAY_JOIN(SORT_ARRAY(ARRAY_DISTINCT(SPLIT(sc.sellingcountry, '_'))), '_'), "#", "_") as sellingcountry
    FROM GDO_001_INT1 p
      LEFT JOIN selling_country_logic sc ON p.materialid = sc.MaterialId
    WHERE p.ItemType IN ('SFG', 'FG')
  ),
  GDO_001_INT2 AS (
    SELECT DISTINCT
      gdo1.ClientId, gdo1.InstanceId, gdo1.MaterialId, gdo1.MaterialName, gdo1.ItemStatus, gdo1.MaterialUnitOfMeasureCode,
      gdo1.FlavorName, gdo1.FlavorCode,
      CASE
        WHEN gdo1.ItemType='SFG' and gdo1.PackageName is Null
          THEN 'NA'
        ELSE gdo1.PackageName
      END AS PackageName,
      CASE
        WHEN gdo1.ItemType='SFG' and gdo1.PackageName is Null
          THEN 0
        ELSE replace(replace(gdo1.PackageName, ' ', ''), '*', '_')
      END  AS PackageCountCode,
      REPLACE(gdo1.PackageTypeName,'BAG-IN-BOX','BIB') AS PackageTypeName, gdo1.PackageTypeCode, gdo1.SubBrandName, gdo1.SubBrandCode,
      gdo1.BrandName, gdo1.BrandCode, gdo1.BrandGroupName, gdo1.BrandGroupCode, gdo1.ProductGroupName, gdo1.ProductGroupCode,
      gdo1.SCPProductCategoryName, gdo1.SCPProductCategoryCode, gdo1.MaterialTypeCode, gdo1.ItemType, gdo1.Multipack,
      gdo1.ConsumerRetailUnit, gdo1.SupplyChainPlanningProductionTechnologyName,
      CASE
        WHEN gdo1.ItemType='SFG' and gdo1.CaseCount is null
         THEN 'NA'
        ELSE gdo1.CaseCount  
      END as CaseCount,
      gdo1.CountryCode,
      gdo1.SubBrandShortName, gdo1.PackageTypeShortName, gdo1.PackageSizeShortName, gdo1.FlavorShortName,
      gdo1.SupplyChainPlanningConsumerFormatName, gdo1.MaterialGroupName, gdo1.PurchasingGroupName,
      gdo1.SupplyChainPlanningSegmentationText, gdo1.PalletHeight, gdo1.PROJECTID, gdo1.PACKTYPE, gdo1.SCPProductionTechnologyName,
      gdo1.SupplyChainPlanningProductionSubTechnologyName, gdo1.SystemId, CAST(gdo1.MixedPacksIndicator AS String) AS MixedPacksIndicator,
      CAST(gdo1.MaterialClassificationValue AS String) AS MaterialClassificationValue, gdo1.XTNDFSystemId, gdo1.XTNDFReportingUnitId,
      gdo1.XTNMarketCode, 
      (case when sc.sellingcountry = '' THEN NULL else sc.sellingcountry end) AS SellingCountry,
      CASE WHEN gdo1.MaterialId LIKE '%NPD%' AND gdo1.ItemType = 'FG' THEN 1 ELSE 0 END AS DummyFlag,
      CASE WHEN shipments_domesticexport.PlanningItem IS NOT NULL THEN 'EXPORT' ELSE 'DOMESTIC' END AS DomesticExport,
      gdo1.SupplyChainPlanningContainerLevel2Code, gdo1.SupplyChainPlanningHarmonizedContainerCode, gdo1.SupplyChainPlanningPackContainerTechnologyCode,
      (
        CASE 
        WHEN gdo1.Countrycode IN (SELECT DISTINCT country FROM single_pack) AND upper(gdo1.SCPProductCategoryName) IN ("GRAINS","SNACKS") AND gdo1.Multipack='Single Pack' THEN COALESCE(sng_mat.Size_Category,sng.Size_Category)
        WHEN gdo1.Countrycode IN (SELECT DISTINCT country FROM {multipack_size_uk_pl}) AND upper(gdo1.SCPProductCategoryName) IN ("GRAINS","SNACKS") AND gdo1.Multipack='Multipack Pack' THEN COALESCE(multi_mat.Size_Category,multi.Size_Category)
        ELSE l_Orginal_PackageSizeName 
      END
      ) AS PackagesizeName,   --newmulti
      (
        CASE
        WHEN gdo1.Countrycode IN (SELECT DISTINCT country FROM single_pack) AND upper(gdo1.SCPProductCategoryName) IN ("GRAINS","SNACKS") AND gdo1.Multipack='Single Pack' THEN COALESCE(sng_mat.Size_Category,sng.Size_Category)
        WHEN gdo1.Countrycode IN (SELECT DISTINCT country FROM {multipack_size_uk_pl}) AND upper(gdo1.SCPProductCategoryName) IN ("GRAINS","SNACKS") AND gdo1.Multipack='Multipack Pack' THEN COALESCE(multi_mat.Size_Category,multi.Size_Category)
        ELSE l_Orginal_PackageSizeCode
      END
      ) AS PackagesizeCode,    --newmulti
      l_Orginal_PackageSizeName,
      conv_pgt_PackageSizeName,
      Unit_PackageSizeName,
      pgt_PackageSizeName,
      Inners,
      (case
        when upper(Unit_PackageSizeName) in("G","ML") then cast((pgt_PackageSizeName/1000) as decimal(18,4))
        when upper(Unit_PackageSizeName) in("KG","L") then cast(pgt_PackageSizeName as decimal(18,4))
        when upper(Unit_PackageSizeName) = "ASSORTED" then Unit_PackageSizeName
      end)as PackageSizeValue,    --#chg
      (case
        when upper(Unit_PackageSizeName) in("G","KG") then "KG"
        when upper(Unit_PackageSizeName) in("ML","L") then "L"
        when upper(Unit_PackageSizeName) = "ASSORTED" then Unit_PackageSizeName
      end)as PackageSizeUnitOfMeasureCode    --#chg
    FROM GDO_001_INT1 AS gdo1
      LEFT JOIN selling_country_cte AS sc ON gdo1.MaterialId = sc.MaterialId
      LEFT JOIN SHIPMENTS shipments_domesticexport ON shipments_domesticexport.IBPDemandGroup LIKE '%FOT%' 
      AND shipments_domesticexport.PlanningItem = gdo1.MaterialId
      --#chg (item-level join - takes priority)
      LEFT JOIN (SELECT * FROM single_pack WHERE PlanningItem is not null) sng_mat        --##chg
        ON gdo1.countrycode=sng_mat.Country
        AND gdo1.MaterialId=sng_mat.PlanningItem
        AND lower(gdo1.SCPProductCategoryName)=lower(sng_mat.Category)
        AND lower(gdo1.BrandGroupName)=lower(sng_mat.L3_Product_Group)
        AND gdo1.Multipack='Single Pack'  
        LEFT JOIN (SELECT * FROM {multipack_size_uk_pl} WHERE PlanningItem is not null) multi_mat        --##chg
        ON gdo1.countrycode=multi_mat.Country
        AND gdo1.MaterialId=multi_mat.PlanningItem
        AND lower(gdo1.SCPProductCategoryName)=lower(multi_mat.Category)
        AND lower(gdo1.BrandGroupName)=lower(multi_mat.L3_Product_Group)
        AND gdo1.Multipack='Multipack Pack'  
        LEFT JOIN (SELECT * FROM single_pack WHERE PlanningItem is null) sng        --##chg
        ON gdo1.countrycode=sng.Country
        AND lower(gdo1.SCPProductCategoryName)=lower(sng.Category)
        AND lower(gdo1.BrandGroupName)=lower(sng.L3_Product_Group)
        AND gdo1.Multipack='Single Pack'
        AND (gdo1.conv_pgt_PackageSizeName>=sng.Exact_Size_From	and gdo1.conv_pgt_PackageSizeName<=sng.Exact_Size_To)    
        LEFT JOIN (SELECT * FROM {multipack_size_uk_pl} WHERE PlanningItem is null) multi        --##chg
        ON gdo1.countrycode=multi.Country
        AND lower(gdo1.SCPProductCategoryName)=lower(multi.Category)
        AND lower(gdo1.BrandGroupName)=lower(multi.L3_Product_Group)
        AND gdo1.Multipack='Multipack Pack'
        AND (gdo1.Inners>=multi.Number_of_Inners_From and gdo1.Inners<=multi.Number_of_Inners_To)
  ),
  GROUP_SIZE_INT2_PRIO as (    ---newmulti
    select GDO_001_INT2.ClientId,GDO_001_INT2.InstanceId,GDO_001_INT2.MaterialId,GDO_001_INT2.MaterialName,GDO_001_INT2.ItemStatus,GDO_001_INT2.MaterialUnitOfMeasureCode,
    GDO_001_INT2.FlavorName,GDO_001_INT2.FlavorCode,GDO_001_INT2.PackageName,GDO_001_INT2.PackageCountCode,GDO_001_INT2.PackageTypeName,GDO_001_INT2.PackageTypeCode,
    GDO_001_INT2.SubBrandName,GDO_001_INT2.SubBrandCode,GDO_001_INT2.BrandName,GDO_001_INT2.BrandCode,GDO_001_INT2.BrandGroupName,GDO_001_INT2.BrandGroupCode,
    GDO_001_INT2.ProductGroupName,GDO_001_INT2.ProductGroupCode,GDO_001_INT2.SCPProductCategoryName,GDO_001_INT2.SCPProductCategoryCode,GDO_001_INT2.MaterialTypeCode,
    GDO_001_INT2.ItemType,GDO_001_INT2.Multipack,GDO_001_INT2.ConsumerRetailUnit,GDO_001_INT2.SupplyChainPlanningProductionTechnologyName,GDO_001_INT2.CaseCount,
    GDO_001_INT2.CountryCode,GDO_001_INT2.SubBrandShortName,GDO_001_INT2.PackageTypeShortName,GDO_001_INT2.PackageSizeShortName,
    GDO_001_INT2.FlavorShortName,GDO_001_INT2.SupplyChainPlanningConsumerFormatName,GDO_001_INT2.MaterialGroupName,GDO_001_INT2.PurchasingGroupName,
    GDO_001_INT2.SupplyChainPlanningSegmentationText,GDO_001_INT2.PalletHeight,GDO_001_INT2.PROJECTID,GDO_001_INT2.PACKTYPE,GDO_001_INT2.SCPProductionTechnologyName,
    GDO_001_INT2.SupplyChainPlanningProductionSubTechnologyName,GDO_001_INT2.SystemId,GDO_001_INT2.MixedPacksIndicator,GDO_001_INT2.MaterialClassificationValue,
    GDO_001_INT2.XTNDFSystemId,GDO_001_INT2.XTNDFReportingUnitId,GDO_001_INT2.XTNMarketCode,GDO_001_INT2.SellingCountry,GDO_001_INT2.DummyFlag,
    GDO_001_INT2.DomesticExport,GDO_001_INT2.SupplyChainPlanningContainerLevel2Code,GDO_001_INT2.SupplyChainPlanningHarmonizedContainerCode,
    GDO_001_INT2.SupplyChainPlanningPackContainerTechnologyCode,
    COALESCE(
        MAX(CASE WHEN CountryCode = 'FR' THEN PackageSizeName END)
          OVER (PARTITION BY Materialid),
        MAX(CASE WHEN CountryCode = 'BE' THEN PackageSizeName END)
          OVER (PARTITION BY Materialid),
        MAX(CASE WHEN CountryCode = 'NL' THEN PackageSizeName END)
          OVER (PARTITION BY Materialid),
        MAX(CASE WHEN CountryCode = 'PL' THEN PackageSizeName END)
          OVER (PARTITION BY Materialid),
        MAX(CASE WHEN CountryCode = 'UK' THEN PackageSizeName END)
          OVER (PARTITION BY Materialid),
        MAX(CASE WHEN CountryCode = 'IE' THEN PackageSizeName END)
          OVER (PARTITION BY Materialid),          
      PackageSizeName
    ) AS PackageSizeName,
    COALESCE(
        MAX(CASE WHEN CountryCode = 'FR' THEN PackagesizeCode END)
          OVER (PARTITION BY Materialid),
        MAX(CASE WHEN CountryCode = 'BE' THEN PackagesizeCode END)
          OVER (PARTITION BY Materialid),
        MAX(CASE WHEN CountryCode = 'NL' THEN PackagesizeCode END)
          OVER (PARTITION BY Materialid),
        MAX(CASE WHEN CountryCode = 'PL' THEN PackagesizeCode END)
          OVER (PARTITION BY Materialid),
        MAX(CASE WHEN CountryCode = 'UK' THEN PackagesizeCode END)
          OVER (PARTITION BY Materialid),
        MAX(CASE WHEN CountryCode = 'IE' THEN PackagesizeCode END)
          OVER (PARTITION BY Materialid),               
      PackagesizeCode
    ) AS PackagesizeCode,
    GDO_001_INT2.l_Orginal_PackageSizeName,GDO_001_INT2.conv_pgt_PackageSizeName,GDO_001_INT2.Unit_PackageSizeName,GDO_001_INT2.pgt_PackageSizeName,GDO_001_INT2.Inners,
    GDO_001_INT2.PackageSizeValue,GDO_001_INT2.PackageSizeUnitOfMeasureCode
  FROM GDO_001_INT2

  ),
  GDO_001_INT3 AS (
    SELECT
      ClientId, InstanceId, MaterialId, MaterialName, ItemStatus, MaterialUnitOfMeasureCode, FlavorName, FlavorCode,
      PackageName, PackageCountCode, PackageSizeName, PackageSizeCode, PackageTypeName, PackageTypeCode,
      SubBrandName, SubBrandCode, BrandName, BrandCode, BrandGroupName, BrandGroupCode, ProductGroupName, ProductGroupCode,
      PackageSizeValue,    
      PackageSizeUnitOfMeasureCode,     
      for_att.FORMAT as PackageFormatSizeTypeCode,  
      SCPProductCategoryName, SCPProductCategoryCode,
      CaseCount || '-' || SCPProductCategoryCode || ProductGroupCode || BrandGroupCode || BrandCode || SubBrandCode || PackageTypeCode || PackageSizeCode || PackageCountCode || FlavorCode AS L10Concatenated,
      FlavorName || '-' || SCPProductCategoryCode || ProductGroupCode || BrandGroupCode || BrandCode || SubBrandCode || PackageTypeCode || PackageSizeCode || PackageCountCode AS L1Concatenated,
      PackageName || '-' || SCPProductCategoryCode || ProductGroupCode || BrandGroupCode || BrandCode || SubBrandCode || PackageTypeCode || PackageSizeCode AS L2Concatenated,
      PackageSizeName || '-' || SCPProductCategoryCode || ProductGroupCode || BrandGroupCode || BrandCode || SubBrandCode || PackageTypeCode AS L3Concatenated,
      PackageTypeName || '-' || SCPProductCategoryCode || ProductGroupCode || BrandGroupCode || BrandCode || SubBrandCode AS L4Concatenated,
      SubBrandName || '-' || SCPProductCategoryCode || ProductGroupCode || BrandGroupCode || BrandCode AS L5Concatenated,
      BrandName || '-' || SCPProductCategoryCode || ProductGroupCode || BrandGroupCode AS L6Concatenated,
      BrandGroupName || '-' || SCPProductCategoryCode || ProductGroupCode AS L7Concatenated,
      ProductGroupName || '-' || SCPProductCategoryCode AS L8Concatenated,
      SCPProductCategoryName AS L9Concatenated,
      MaterialTypeCode, ItemType, Multipack, ConsumerRetailUnit, SupplyChainPlanningProductionTechnologyName, CaseCount,
      CountryCode, SubBrandShortName, PackageTypeShortName, PackageSizeShortName, FlavorShortName,
      SupplyChainPlanningConsumerFormatName, MaterialGroupName, PurchasingGroupName, SupplyChainPlanningSegmentationText,
      PalletHeight, PROJECTID, PACKTYPE, SCPProductionTechnologyName, SupplyChainPlanningProductionSubTechnologyName,
      SystemId, MixedPacksIndicator, MaterialClassificationValue, XTNDFSystemId, XTNDFReportingUnitId, XTNMarketCode,
      SellingCountry, DummyFlag, DomesticExport, SupplyChainPlanningContainerLevel2Code, 
      SupplyChainPlanningHarmonizedContainerCode, SupplyChainPlanningPackContainerTechnologyCode
    FROM GROUP_SIZE_INT2_PRIO
      left join {format_uk_pl} for_att     --#chg
      on Upper(GROUP_SIZE_INT2_PRIO.countrycode)=Upper(for_att.MU)
      and Upper(GROUP_SIZE_INT2_PRIO.SCPProductCategoryName)=Upper(for_att.CATEGORY)
      and Upper(GROUP_SIZE_INT2_PRIO.Multipack)=Upper(for_att.MULTIPACK_INDICATOR)
      and Upper(GROUP_SIZE_INT2_PRIO.PackageSizeName)=Upper(for_att.SIZE)
  ),
  GDO_001_FINAL AS (
    SELECT
      ClientId, SystemId, CountryCode, MaterialId,
      CAST(NULL AS STRING) AS MaterialGlobalTradeItemNumber,
      MaterialName AS MaterialDescription,
      ItemStatus AS MaterialStatusCode,
      MaterialUnitOfMeasureCode AS UnitOfMeasureCode,
      FlavorName, FlavorCode,
      CAST(NULL AS STRING) AS PortfolioGroupName,
      CAST(NULL AS STRING) AS PortfolioGroupCode,
      CAST(NULL AS STRING) AS SalesOrganizationName,
      CAST(NULL AS STRING) AS SalesOrganizationCode,
      CAST(NULL AS STRING) AS ProductSubFamilyCode,
      CAST(NULL AS STRING) AS SourceSystemCountryCode,
      PackageName, PackageCountCode, PackageSizeName, PackageSizeCode, 
      PackageTypeName, PackageTypeCode,
      SubBrandName, SubBrandCode, BrandName, BrandCode,
      BrandGroupName AS ProductGroupName,
      BrandGroupCode AS ProductGroupCode,
      ProductGroupName AS ProductLineName,
      ProductGroupCode AS ProductLineCode,
      PackageSizeValue,    --#chg
      PackageSizeUnitOfMeasureCode,     --#chg
      PackageFormatSizeTypeCode,  --#chg
      SCPProductCategoryName AS ProductCategoryName,
      SCPProductCategoryCode AS ProductCategoryCode,
      L10Concatenated AS ProductHierarchyLevel10Id,
      L1Concatenated AS ProductHierarchyLevel9Id,
      L2Concatenated AS ProductHierarchyLevel8Id,
      L3Concatenated AS ProductHierarchyLevel7Id,
      L4Concatenated AS ProductHierarchyLevel6Id,
      L5Concatenated AS ProductHierarchyLevel5Id,
      L6Concatenated AS ProductHierarchyLevel4Id,
      L7Concatenated AS ProductHierarchyLevel3Id,
      L8Concatenated AS ProductHierarchyLevel2Id,
      CAST(MaterialId AS STRING) AS ShortTermProductHierarchyLevelId,
      CAST(L3Concatenated AS STRING) AS MidTermProductHierarchyLevelId,
      SCPProductCategoryName AS ProductHierarchyLevel1Id,
      ItemType AS MaterialTypeCode,
      MixedPacksIndicator,
      Multipack AS MultipackIndicatorCode,
      PackageSizeCode AS PackageSizeClassName,
      ConsumerRetailUnit AS ConsumerRetailUnitGroupCode,
      SupplyChainPlanningProductionTechnologyName AS SupplyChainPlanningResourceTechnologyName,
      CaseCount AS CaseCountValue,
      CAST(DummyFlag AS BOOLEAN) AS DummyFlag,
      SellingCountry AS SellingCountryCodeListValue,
      PACKTYPE AS PackTypeName,
      CAST(NULL AS STRING) AS MaterialSourcingEntityName,
      SubBrandShortName, PackageTypeShortName, PackageSizeShortName, FlavorShortName,
      CAST(PalletHeight AS Decimal(18, 6)) AS PalletHeightNumber,
      PROJECTID AS MaterialInnovationProjectId,
      SupplyChainPlanningConsumerFormatName, MaterialGroupName, PurchasingGroupName, SupplyChainPlanningSegmentationText,
      SCPProductionTechnologyName AS SupplyChainPlanningProductionTechnologyName,
      InstanceId, MaterialClassificationValue,
      CASE
        WHEN SCPProductCategoryName IN ('SNACKS','GRAINS') AND UPPER(regexp_replace(PackageSizeName, '^(SP|MP)', '')) = 'XSMALL'   THEN '7.XS'
        WHEN SCPProductCategoryName IN ('SNACKS','GRAINS') AND UPPER(regexp_replace(PackageSizeName, '^(SP|MP)', '')) = 'SMALL'    THEN '6.S'
        WHEN SCPProductCategoryName IN ('SNACKS','GRAINS') AND UPPER(regexp_replace(PackageSizeName, '^(SP|MP)', '')) = 'MEDIUM'   THEN '5.M'
        WHEN SCPProductCategoryName IN ('SNACKS','GRAINS') AND UPPER(regexp_replace(PackageSizeName, '^(SP|MP)', '')) = 'LARGE'    THEN '4.L'
        WHEN SCPProductCategoryName IN ('SNACKS','GRAINS') AND UPPER(regexp_replace(PackageSizeName, '^(SP|MP)', '')) = 'XLARGE'   THEN '3.XL'
        WHEN SCPProductCategoryName IN ('SNACKS','GRAINS') AND UPPER(regexp_replace(PackageSizeName, '^(SP|MP)', '')) = 'XXLARGE'  THEN '2.XXL'
        WHEN SCPProductCategoryName IN ('SNACKS','GRAINS') AND UPPER(regexp_replace(PackageSizeName, '^(SP|MP)', '')) = 'ASSORTED' THEN '1.ASSORTED'
      ELSE PackageSizeCode
      END AS PackageSizeProfileCode,
      DomesticExport AS ProductDomesticExportCode,
      SupplyChainPlanningContainerLevel2Code, SupplyChainPlanningHarmonizedContainerCode, SupplyChainPlanningPackContainerTechnologyCode,
      XTNMarketCode, XTNDFSystemId, XTNDFReportingUnitId
    FROM GDO_001_INT3
  )
  SELECT
    ClientId, SystemId, CountryCode, MaterialId, MaterialGlobalTradeItemNumber, MaterialDescription, MaterialStatusCode,
    UnitOfMeasureCode, FlavorName, FlavorCode, PortfolioGroupName, PortfolioGroupCode, SalesOrganizationName,
    SalesOrganizationCode, ProductSubFamilyCode, PackageName, PackageCountCode, PackageSizeName, PackageSizeCode,
    PackageTypeName, PackageTypeCode, SubBrandName, SubBrandCode, BrandName, BrandCode, ProductGroupName, ProductGroupCode,
    ProductLineName, ProductLineCode, 
    PackageSizeValue,    
    PackageSizeUnitOfMeasureCode,     
    PackageFormatSizeTypeCode, 
    ProductCategoryName, ProductCategoryCode, ProductHierarchyLevel10Id,
    ProductHierarchyLevel9Id, ProductHierarchyLevel8Id, ProductHierarchyLevel7Id, ProductHierarchyLevel6Id,
    ProductHierarchyLevel5Id, ProductHierarchyLevel4Id, ProductHierarchyLevel3Id, ProductHierarchyLevel2Id,
    ShortTermProductHierarchyLevelId, MidTermProductHierarchyLevelId,
    CASE
      WHEN ShortTermProductHierarchyLevelId = MaterialId THEN MaterialDescription
      WHEN ShortTermProductHierarchyLevelId = ProductHierarchyLevel2Id THEN ProductLineName
      WHEN ShortTermProductHierarchyLevelId = ProductHierarchyLevel3Id THEN ProductGroupName
      WHEN ShortTermProductHierarchyLevelId = ProductHierarchyLevel4Id THEN BrandName
      WHEN ShortTermProductHierarchyLevelId = ProductHierarchyLevel5Id THEN Concat(BrandName, "-", SubBrandName)
      WHEN ShortTermProductHierarchyLevelId = ProductHierarchyLevel6Id THEN Concat(BrandName, "-", SubBrandName, "-", PackageTypeName)
      WHEN ShortTermProductHierarchyLevelId = ProductHierarchyLevel7Id THEN Concat(BrandName, "-", SubBrandName, "-", PackageTypeName, "-", PackageSizeName)
      WHEN ShortTermProductHierarchyLevelId = ProductHierarchyLevel8Id THEN Concat(BrandName, "-", SubBrandName, "-", PackageTypeName, "-", PackageSizeName, "-", PackageName)
      WHEN ShortTermProductHierarchyLevelId = ProductHierarchyLevel9Id THEN Concat(BrandName, "-", SubBrandName, "-", PackageTypeName, "-", PackageSizeName, "-", PackageName, "-", FlavorName)
      WHEN ShortTermProductHierarchyLevelId = ProductHierarchyLevel10Id THEN Concat(BrandName, "-", SubBrandName, "-", PackageTypeName, "-", PackageSizeName, "-", PackageName, "-", FlavorName, "-", CaseCountValue)
    END AS ShortTermProductHierarchyLevelDescription,
    CASE
      WHEN MidTermProductHierarchyLevelId = MaterialId THEN MaterialDescription
      WHEN MidTermProductHierarchyLevelId = ProductHierarchyLevel2Id THEN ProductLineName
      WHEN MidTermProductHierarchyLevelId = ProductHierarchyLevel3Id THEN ProductGroupName
      WHEN MidTermProductHierarchyLevelId = ProductHierarchyLevel4Id THEN BrandName
      WHEN MidTermProductHierarchyLevelId = ProductHierarchyLevel5Id THEN Concat(BrandName, "-", SubBrandName)
      WHEN MidTermProductHierarchyLevelId = ProductHierarchyLevel6Id THEN Concat(BrandName, "-", SubBrandName, "-", PackageTypeName)
      WHEN MidTermProductHierarchyLevelId = ProductHierarchyLevel7Id THEN Concat(BrandName, "-", SubBrandName, "-", PackageTypeName, "-", PackageSizeName)
      WHEN MidTermProductHierarchyLevelId = ProductHierarchyLevel8Id THEN Concat(BrandName, "-", SubBrandName, "-", PackageTypeName, "-", PackageSizeName, "-", PackageName)
      WHEN MidTermProductHierarchyLevelId = ProductHierarchyLevel9Id THEN Concat(BrandName, "-", SubBrandName, "-", PackageTypeName, "-", PackageSizeName, "-", PackageName, "-", FlavorName)
      WHEN MidTermProductHierarchyLevelId = ProductHierarchyLevel10Id THEN Concat(BrandName, "-", SubBrandName, "-", PackageTypeName, "-", PackageSizeName, "-", PackageName, "-", FlavorName, "-", CaseCountValue)
    END AS MidTermProductHierarchyLevelDescription,
    ProductHierarchyLevel1Id, MaterialTypeCode, MixedPacksIndicator,
    CAST(NULL AS STRING) AS ProductCustomerExclusiveCode,
    MultipackIndicatorCode, PackageSizeClassName, ConsumerRetailUnitGroupCode, SupplyChainPlanningResourceTechnologyName,
    CaseCountValue, DummyFlag, SellingCountryCodeListValue, PackTypeName, MaterialSourcingEntityName,
    SubBrandShortName, PackageTypeShortName, PackageSizeShortName, FlavorShortName, PalletHeightNumber,
    MaterialInnovationProjectId, SupplyChainPlanningConsumerFormatName, MaterialGroupName, PurchasingGroupName,
    SupplyChainPlanningSegmentationText, SupplyChainPlanningProductionTechnologyName, InstanceId, MaterialClassificationValue,
    PackageSizeProfileCode, ProductDomesticExportCode,
    CAST(NULL AS STRING) AS ProductSourcingCode,
    SupplyChainPlanningContainerLevel2Code, SupplyChainPlanningHarmonizedContainerCode, SupplyChainPlanningPackContainerTechnologyCode,
    SourceSystemCountryCode, XTNMarketCode, XTNDFSystemId, XTNDFReportingUnitId
  FROM GDO_001_FINAL
)
"""

# Apply parameter replacement using IBP utilities
sql_f = get_replaced_sql_string(param1, query)
sql_f = get_replaced_sql_string(param2, sql_f)
sql_f = get_replaced_sql_string(cmn_cfg, sql_f)

# Debug output for validation
print("Executing main transformation query...")
print(sql_f)

# Execute the transformation
spark.sql(sql_f)

# COMMAND ----------
# Create the final output view
query = """
CREATE OR REPLACE GLOBAL TEMP VIEW {gdo_common_utilites.viewname}
AS
( 
    SELECT
    ClientId, SystemId, CountryCode, MaterialId, MaterialGlobalTradeItemNumber, MaterialDescription, MaterialStatusCode,
    UnitOfMeasureCode, FlavorName, FlavorCode, PortfolioGroupName, PortfolioGroupCode, SalesOrganizationName,
    SalesOrganizationCode, ProductSubFamilyCode, PackageName, PackageCountCode, PackageSizeName, PackageSizeCode,
    PackageTypeName, PackageTypeCode, SubBrandName, SubBrandCode, BrandName, BrandCode, ProductGroupName, ProductGroupCode,
    ProductLineName, ProductLineCode, PackageSizeValue, PackageSizeUnitOfMeasureCode,     
    PackageFormatSizeTypeCode,  ProductCategoryName, ProductCategoryCode, ProductHierarchyLevel10Id,
    ProductHierarchyLevel9Id, ProductHierarchyLevel8Id, ProductHierarchyLevel7Id, ProductHierarchyLevel6Id,
    ProductHierarchyLevel5Id, ProductHierarchyLevel4Id, ProductHierarchyLevel3Id, ProductHierarchyLevel2Id,
    ShortTermProductHierarchyLevelId, MidTermProductHierarchyLevelId,
    ShortTermProductHierarchyLevelDescription, MidTermProductHierarchyLevelDescription,
    ProductHierarchyLevel1Id, MaterialTypeCode, MixedPacksIndicator, ProductCustomerExclusiveCode,
    MultipackIndicatorCode, PackageSizeClassName, ConsumerRetailUnitGroupCode, SupplyChainPlanningResourceTechnologyName,
    CaseCountValue, DummyFlag, SellingCountryCodeListValue, PackTypeName, MaterialSourcingEntityName,
    SubBrandShortName, PackageTypeShortName, PackageSizeShortName, FlavorShortName, PalletHeightNumber,
    MaterialInnovationProjectId, SupplyChainPlanningConsumerFormatName, MaterialGroupName, PurchasingGroupName,
    SupplyChainPlanningSegmentationText, SupplyChainPlanningProductionTechnologyName, InstanceId, MaterialClassificationValue,
    PackageSizeProfileCode, ProductDomesticExportCode, ProductSourcingCode,
    SupplyChainPlanningContainerLevel2Code, SupplyChainPlanningHarmonizedContainerCode, SupplyChainPlanningPackContainerTechnologyCode,
    SourceSystemCountryCode, XTNMarketCode, XTNDFSystemId, XTNDFReportingUnitId
    FROM
        {product_staging}
)
"""

# Apply parameter replacement
sql_f = get_replaced_sql_string(param1, query)
sql_f = get_replaced_sql_string(param2, sql_f)
print("Creating final global temporary view...")
print(sql_f)

# Create the global temporary view
spark.sql(sql_f)