# Databricks notebook source
# MAGIC %md
# MAGIC # Databricks.notebook.source
# MAGIC  
# MAGIC #### Project Name: IBP Global
# MAGIC ##### Datasources: Datasources: fdn_masterdata_internal_p2d.xcfmaterialunitofmeasure, fdn_masterdata_internal_p2d.XCFLocationMaterialAttribute, fdn_masterdata_internal.XCFMaterialCore, fdn_masterdata_internal_p2d.XCFMaterialCore, fdn_masterdata_internal_p2d.xcfmaterialscpextendedattribute, fdn_masterdata_internal_p2d.XCFMaterialSupplyChainPlanningExtendAttribute, fdn_masterdata_internal_p2d.XCFMaterialCrossReference, fdn_masterdata_internal_p2d.XTNPlanningMaterialUnit, fdn_masterdata_internal_p2d.XCFmaterialclassification, ibp_gold_staging_europe.group_size_by_item
# MAGIC
# MAGIC ##### Target: glbl_ibp_gold.Product
# MAGIC ##### GDO Number and Name: GDO1- Product
# MAGIC ##### Country: FR
# MAGIC ##### Version: 2.0.0
# MAGIC  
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
# MAGIC |13/03/2026| Faraz Naqshbandi | Enhancement to accomodate missing item attributes from MDM for SP  | CR17659717  | 7.0.0 | 23513836 |
# MAGIC |28/04/2026| Faraz Naqshbandi | Enhancement to accomodate missing item attributes code from MDM for SP to fix null Product Hierarchies  | CR17659717  | 8.0.0 | 26108882 |
# MAGIC |06/08/2026|Tejashwini G | Enhance Group Size mapping logic  | CR26278625 | 8.0.0 | 26983866 |

# COMMAND ----------

from ibp_core.utilities.common_utilities import *
import json

# COMMAND ----------

# MAGIC %run /IBP_DE/Europe_UC/common_utilities/GDO_Utilities

# COMMAND ----------

# MAGIC %run /IBP_DE/Europe_UC/common_utilities/common_configuration

# COMMAND ----------

dic_field = get_o9_gold_mapping_fields(["ItemSTGenericizeAttribute", "ItemMTGenericizeAttribute"], "ibp_gold_staging_europe.Gold_Field_Mapping", "glbl_ibp_gold.europedfulevelo9vw", {},"Product")

# COMMAND ----------

jobs_cfg = json.loads(dbutils.widgets.get("jobs_cfg"))
param1 = jobs_cfg['gold_ntbk_param1_json']
param2 = jobs_cfg['gold_ntbk_param2_json']

# COMMAND ----------

cmn_cfg = json.loads(common_config)

# COMMAND ----------

query = """
CREATE OR REPLACE TABLE 
	{preGlobalTempViewStagingTable} 
AS (
  WITH UOM_ALL AS (
      SELECT
        mdm_uom.SystemID,
        mdm_uom.MaterialID,
        mdm_uom.NumeratorBaseUnitofMeasureConversion,
        mdm_uom.DenominatorBaseUnitofMeasureConversion,
        mdm_uom.MaterialUnitofMeasureCode,
        CASE 
          WHEN mdm_uom.MaterialDimensionUnitofMeasureCode = 'MM' AND mdm_uom.MaterialHeightQuantity > 0 THEN mdm_uom.MaterialHeightQuantity 
          WHEN mdm_uom.MaterialDimensionUnitofMeasureCode = 'CM' AND mdm_uom.MaterialHeightQuantity > 0 THEN mdm_uom.MaterialHeightQuantity * 10
          WHEN mdm_uom.MaterialDimensionUnitofMeasureCode = 'M' AND mdm_uom.MaterialHeightQuantity > 0 THEN mdm_uom.MaterialHeightQuantity * 1000
          WHEN mdm_uom.MaterialDimensionUnitofMeasureCode = 'IN' AND mdm_uom.MaterialHeightQuantity > 0 THEN mdm_uom.MaterialHeightQuantity * 25.4
        ELSE NULL END AS PalletHeight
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
        {XCFLocationMaterialAttribute} AS mdm_loc_attrb
      WHERE
        1 = 1
        AND {XCFLocationMaterialAttribute.filters}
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
    JDA_CORE AS (
      SELECT
        MaterialId,
        LEFT(MaterialId,LENGTH(MaterialId)-3) as MaterialIdMDM,
        RIGHT(MaterialId,3) as JDACode,
        MaterialTypeName,
        SystemID,
        xtndfSystemID,
        CountryCode,
        {common_filters.XTNMarketCode} AS XTNMarketCode,
        CASE WHEN TRIM(CountryCode) IN ('NL','BE','LU','FI','SE','NO','IS','DK','GB') THEN 'UCView' ELSE 'SilverTable'
        END AS MosaicSource
      FROM
        {XCFMaterialCore_JDA}
      WHERE
        1 = 1
        AND {common_filters.jda_config} AND {XCFMaterialCore_JDA.filters}
    ),
    MDM_CORE AS (
      SELECT
		    mdm_core.MaterialId,
        mdm_core.ClientId,
        mdm_core.InstanceId,
        TRIM(LEADING '0' FROM MaterialId) as MaterialIdJDA,
	    CASE
          WHEN SystemId = 8 THEN '_01'
          WHEN SystemId = 255 THEN '_04'
          WHEN SystemId = 516 THEN '_06'
          WHEN SystemId = 518 THEN '_05'
          WHEN SystemId = 627 THEN '_13'
          WHEN SystemId = 961 THEN "_21"
        END AS JDACode,
        CASE
          WHEN MaterialTypeCode = '52' THEN 'FG'
          WHEN MaterialTypeCode = '58' THEN 'ING'
          WHEN MaterialTypeCode = '67' THEN 'PKG'
          WHEN MaterialTypeCode = '75' THEN 'SFG'
        END AS MaterialTypeName,
        REPLACE(REPLACE(mdm_core.MaterialName,'"',''),'^','') as MaterialName,
        mdm_core.MaterialStatusCode,
        mdm_core.MaterialUnitOfMeasureCode,
        mdm_core.FlavorName,
        mdm_core.FlavorCode,
        mdm_core.MaterialTypeCode,
        -- 52: Finish Goods, 75: SemiFinish Goods, 58: Ingredients, 67: Packaging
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
        {XCFMaterialCore_MDM} AS mdm_core
      WHERE
        1 = 1
        AND {common_filters.mdm_materialcore_europe} AND {XCFMaterialCore_MDM.filters}
    ),
    MDM_EXT_ATTRB AS (
      SELECT
        mdm_ext_attrb.SCPProductFlag,
        mdm_ext_attrb.SCPProductCategoryName,
        mdm_ext_attrb.SCPProductCategoryCode,
        mdm_ext_attrb.SCPProductionTechnologyName,
        mdm_ext_attrb.SystemID,
        mdm_ext_attrb.xtndfSystemID,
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
        xtndfSystemID,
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
        {XCFMaterialSupplyChainPlanningExtendAttribute}
      WHERE
        1 = 1
        AND {common_filters.jda_config}
        AND {XCFMaterialSupplyChainPlanningExtendAttribute.filters}
    ),  
    Mosaic_silver_view AS (
      SELECT
      DISTINCT 
        CASE
        WHEN SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9) like '%NPD_FR_%' THEN CONCAT(
          SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),
          "_21"
        )
        WHEN LTRIM(
          '0',
          SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9)
        ) = '' THEN NULL
        ELSE CONCAT(
          SUBSTRING(MatchColumnValue, 10, LEN(MatchColumnValue) - 9),
          "_01"
        )
        END AS PlanningItem,
        MasterMaterialId AS MOSAIC_SKU_CDV,
        CASE 
          WHEN LEFT(MatchColumnValue,9) = '000000000' THEN REPLACE(MatchColumnValue,'000000000','')
          ELSE MatchColumnValue
        END AS MDMid
      FROM
        {XCFMaterialCrossReference}
      WHERE
        {XCFMaterialCrossReference.filters}
      ),
    MOSAIC_O9_MAP AS (
    {mosaico9mapping.query}
    ),
    MDM_CLSSFN AS (
      SELECT 
        mdm_clssfn.MaterialClassificationValue,
        mdm_clssfn.SystemId,
        mdm_clssfn.MaterialId
      FROM 
        {XCFmaterialclassification} AS mdm_clssfn
      WHERE
        1 = 1
        AND {XCFmaterialclassification.filters}
    ),
    All_JDA_MDM_FG_Items as (  --All FG Materials in JDA & MDM
      SELECT DISTINCT 
        jda_core.MaterialId as PlanningItem
      FROM
        JDA_CORE AS jda_core 
      INNER JOIN MDM_CORE AS mdm_core 
        ON jda_core.MaterialIdMDM = mdm_core.MaterialIdJDA
	      AND jda_core.JDACode = mdm_core.JDACode 
        AND jda_core.MaterialTypeName = mdm_core.MaterialTypeName
        AND jda_core.MaterialTypeName = 'FG'
    ),
    gdo_56 as (  --All Item, DemandGroups in GDO 56
        SELECT
        item AS planningitem,
        CASE
          WHEN IBPDmdgroup IN (
            'NL_EX_NORWAY',
            'NL_EX_SWEDEN',
            'NL_EX_DENMARK',
            'NL_EX_ICELAND',
            'NL_EX_FINLAND',
            'NO_DIST_NORWAY_D',
            'SE_DIST_SWEDEN_D',
            'FI_DIST_FINLAND_D',
            'IS_DIST_ICELAND_D',
            'DK_DIST_DENMARK_D'
            ) THEN 'NOR'
          WHEN LEFT(IBPDmdgroup, 6) = 'NL_NOR' THEN 'NOR'
          ELSE LEFT(IBPDmdgroup, 2)
        END AS IBPDemandGroup
      FROM 
        {franceedwforecastvw}
    ),
    unique_gdo56_items as (
      SELECT DISTINCT planningitem 
      FROM gdo_56
    ),
    gdo_101 AS (  --All Item, DemandGroups in GDO 101 but not in 56
      SELECT
        a.MaterialId AS planningitem,
        CASE
          WHEN a.IBPDemandGroup IN (
            'NL_EX_NORWAY',
            'NL_EX_SWEDEN',
            'NL_EX_DENMARK',
            'NL_EX_ICELAND',
            'NL_EX_FINLAND',
            'NO_DIST_NORWAY_D',
            'SE_DIST_SWEDEN_D',
            'FI_DIST_FINLAND_D',
            'IS_DIST_ICELAND_D',
            'DK_DIST_DENMARK_D'
            ) THEN 'NOR'
          WHEN LEFT(a.IBPDemandGroup, 6) = 'NL_NOR' THEN 'NOR'
          ELSE LEFT(a.IBPDemandGroup, 2)
        END AS IBPDemandGroup
      FROM
        {SupplyChainPlanMaterialDFUDemandForecastSummary} a
      LEFT JOIN unique_gdo56_items b 
        ON a.MaterialId = b.planningitem
    WHERE
      {SupplyChainPlanMaterialDFUDemandForecastSummary.filters}    
    ),
    gdo_56_101 AS (
      SELECT 
        planningitem,
        IBPDemandGroup
      FROM 
        gdo_56
      UNION ALL
      SELECT 
        planningitem,
        IBPDemandGroup
      FROM 
        gdo_101
    ),
    unique_gdo56_101_items as (
      SELECT DISTINCT planningitem 
      FROM gdo_56_101
    ),
    gdo_94 AS (  --All Item, DemandGroups in GDO 94 but not in 101,56
      SELECT DISTINCT
        a.PlanningItem,
        CASE
          WHEN a.IBPDemandGroup IN (
            'NL_EX_NORWAY',
            'NL_EX_SWEDEN',
            'NL_EX_DENMARK',
            'NL_EX_ICELAND',
            'NL_EX_FINLAND',
            'NO_DIST_NORWAY_D',
            'SE_DIST_SWEDEN_D',
            'FI_DIST_FINLAND_D',
            'IS_DIST_ICELAND_D',
            'DK_DIST_DENMARK_D'
          ) THEN 'NOR'
          WHEN LEFT(a.IBPDemandGroup, 6) = 'NL_NOR' THEN 'NOR'
          ELSE LEFT(a.IBPDemandGroup, 2)
        END AS IBPDemandGroup
      FROM
        {FranceDFULowestLevelFEVW} a
      LEFT JOIN unique_gdo56_101_items b 
        ON a.PlanningItem = b.planningitem
      WHERE
        {SupplyChainPlanMaterialDFUDemandForecastSummary.filters}
    ),
    gdo_56_101_94 AS (
      SELECT 
        planningitem,
        IBPDemandGroup
      FROM 
        gdo_56_101
      UNION ALL
      SELECT 
        planningitem,
        IBPDemandGroup
      FROM 
        gdo_94
    ),
    unique_gdo56_101_94_items as (
      SELECT DISTINCT planningitem 
      FROM gdo_56_101_94
    ),
    gdo_56_101_94_selling_country AS (
      SELECT
        planningitem,
        ARRAY_JOIN(COLLECT_SET(IBPDemandGroup), '_') AS skucountry
      FROM
        gdo_56_101_94
      GROUP BY
        planningitem
    ),
    items_components_bom AS ( -- Considering All FG Items that are SubOrds in BOM and not in GDO 56, 101, 94
      SELECT DISTINCT 
        a.Component AS planningitem, 
        a.Item as ParentItem
      FROM {FranceBOMO9VW} a
      INNER JOIN All_JDA_MDM_FG_Items c
        ON a.Component = c.planningitem
      LEFT JOIN unique_gdo56_101_94_items b
        ON a.Component  = b.planningitem  
      WHERE {SupplyChainPlanMaterialDFUDemandForecastSummary.filters}
    ),
    bomsubordbase as ( 
      SELECT 
        bom.planningitem, 
        bom.ParentItem, 
        fssc.skucountry
      FROM items_components_bom bom
      LEFT JOIN gdo_56_101_94_selling_country fssc 
        ON bom.ParentItem = fssc.planningitem
    ),
    bom_selling_country AS (
      SELECT
        planningitem,
        case 
          when ARRAY_JOIN(COLLECT_SET(skucountry), '_') = '' then null
          else ARRAY_JOIN(COLLECT_SET(skucountry), '_') 
        END AS skucountry
      FROM
        bomsubordbase
      GROUP BY
        planningitem
    ),
    selling_country_logic AS (
      SELECT 
        planningitem AS MaterialId,
        skucountry as sellingcountry
      FROM gdo_56_101_94_selling_country
      UNION ALL
      SELECT 
        planningitem AS MaterialId,
        skucountry as sellingcountry
      FROM bom_selling_country
    ),  
    CountryPrioritization_94 AS (
      SELECT
        PlanningItem,
        LEFT(IBPDemandGroup, 2) AS CountryIsoCdv,
        MAX(DiscDate) AS DiscDate
      FROM
        {FranceDFULowestLevelFEVW}
      WHERE
        1 = 1
        AND {FranceDFULowestLevelFEVW.filters}
      GROUP BY
        ALL
    ),
    CountryPrioritization_96 AS (
      SELECT DISTINCT
        PlanningItem,
        LEFT(IBPDemandGroup, 2) AS CountryIsoCdv
      FROM
        {RealignedHistoryView}
      WHERE
         1 = 1
        AND {RealignedHistoryView.filters}
    ),
    CountryPrioritization_main AS (
      SELECT DISTINCT
        cp94.PlanningItem,
        CASE
          WHEN DiscDate >= CURRENT_DATE() THEN cp94.CountryIsoCdv
          ELSE cp96.CountryIsoCdv
        END AS CountryIsoCdv
      FROM
        CountryPrioritization_94 cp94
          LEFT JOIN CountryPrioritization_96 cp96
            ON cp94.PlanningItem = cp96.PlanningItem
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
        END AS SCPProductionTechnologyName, -- mdm prodtech
        jda_ext_attrb.SupplyChainPlanningProductionSubTechnologyName,
        mdm_core.SystemId,
      coalesce(UOM_PAK.DenominatorBaseUnitofMeasureConversion,1) as defaulted_PAK_denominator,   
      UOM_DS.DenominatorBaseUnitofMeasureConversion AS DS_DenominatorBaseUnitofMeasureConversion,  
      UOM_DS.NumeratorBaseUnitofMeasureConversion AS DS_NumeratorBaseUnitofMeasureConversion,   
      UOM_ZCP.DenominatorBaseUnitofMeasureConversion AS ZCP_DenominatorBaseUnitofMeasureConversion,  
      coalesce(UOM_ZCP.DenominatorBaseUnitofMeasureConversion,1) as defaulted_ZCP_denominator,   
      UOM_ZCP.NumeratorBaseUnitofMeasureConversion AS ZCP_NumeratorBaseUnitofMeasureConversion,   
      UOM_ST.DenominatorBaseUnitofMeasureConversion AS ST_DenominatorBaseUnitofMeasureConversion,   
      coalesce(UOM_ST.DenominatorBaseUnitofMeasureConversion,1) as defaulted_ST_denominator,   
      UOM_ST.NumeratorBaseUnitofMeasureConversion AS ST_NumeratorBaseUnitofMeasureConversion,   
        UOM_PAK.DenominatorBaseUnitofMeasureConversion,
        UOM_PAK.NumeratorBaseUnitofMeasureConversion,
        UOM_CS.DenominatorBaseUnitofMeasureConversion AS PlanningUOMDenominatorBaseUnitofMeasureConversion,
        UOM_CS.NumeratorBaseUnitofMeasureConversion AS PlanningUOMNumeratorBaseUnitofMeasureConversion,
        mdm_core.ReportingEquivalentVolumeName,
        mdm_core.ReportingEquivalentPackageFormatName,
        UOM_L.NumeratorBaseUnitofMeasureConversion AS NumeratorBaseUnitofMeasureConversionInLiters,
        UOM_L.DenominatorBaseUnitofMeasureConversion AS DenominatorBaseUnitofMeasureConversionInLiters,
        UOM_KG.DenominatorBaseUnitofMeasureConversion AS DenominatorBaseUnitofMeasureConversionInKg,
        UOM_KG.NumeratorBaseUnitofMeasureConversion AS NumeratorBaseUnitofMeasureConversionInKg,
        CASE
          WHEN UOM.NumeratorBaseUnitofMeasureConversion = 0 THEN 0
          ELSE Cast(
            UOM.DenominatorBaseUnitofMeasureConversion AS DECIMAL(38, 8)
          ) / Cast(
            UOM.NumeratorBaseUnitofMeasureConversion AS DECIMAL(38, 8)
          )
        END AS FACTOR,
        CASE WHEN DS_DenominatorBaseUnitofMeasureConversion is null THEN "NON_DISPLAY"
        when DS_DenominatorBaseUnitofMeasureConversion=1 THEN "DISPLAY"
        END AS display_indicator,
        --mosaic_core.HarmonizedPackTypeName,  --Change Request(Removed)
        mdm_clssfn.MaterialClassificationValue,
        jda_ext_attrb.SupplyChainPlanningContainerLevel2Code,
        jda_ext_attrb.SupplyChainPlanningHarmonizedContainerCode,
        jda_ext_attrb.SupplyChainPlanningPackContainerTechnologyCode,
        mdm_core.XTNDFSystemId,
        mdm_core.XTNDFReportingUnitId,
        jda_core.XTNMarketCode,
        jda_core.MaterialTypeName
      FROM
        JDA_CORE AS jda_core 
        INNER JOIN MDM_CORE AS mdm_core ON jda_core.MaterialIdMDM = mdm_core.MaterialIdJDA
	    AND jda_core.JDACode = mdm_core.JDACode AND jda_core.MaterialTypeName = mdm_core.MaterialTypeName
        LEFT OUTER JOIN MDM_EXT_ATTRB AS mdm_ext_attrb ON mdm_ext_attrb.SystemID = mdm_core.SystemId
        AND mdm_ext_attrb.MaterialID = mdm_core.MaterialId
        LEFT OUTER JOIN MDM_LOC_ATTRB AS mdm_loc_attrb ON mdm_loc_attrb.SystemId = mdm_core.SystemId
        AND mdm_loc_attrb.MaterialId = mdm_core.MaterialId
        LEFT OUTER JOIN JDA_EXT_ATTRB AS jda_ext_attrb ON jda_ext_attrb.xtndfSystemID = jda_core.xtndfSystemID
        AND jda_ext_attrb.SystemID = jda_core.SystemID
        AND jda_ext_attrb.MaterialId = jda_core.MaterialId
        LEFT OUTER JOIN MOSAIC_O9_MAP AS mom ON mom.PlanningItem = jda_core.MaterialId --Change Request
        LEFT OUTER JOIN {XCFMaterialCrossReference} AS mosaic_xref ON mosaic_xref.MatchColumnValue = mdm_core.MaterialID
        AND mosaic_xref.SourceSystemId = mdm_core.SystemID
        AND mosaic_xref.SystemID IN (585)
        AND mosaic_xref.xtndfSystemID IN (1585) AND mosaic_xref.XTNDFReportingUnitId IN (100009)
        --LEFT OUTER JOIN {XTNPlanningMaterialUnit} AS mosaic_core ON mosaic_core.SystemId = mosaic_xref.SystemId   --Change Request(Removed)
        --AND mosaic_core.PlanningMaterialGroupID = mosaic_xref.MasterMaterialId
        --AND mosaic_core.xtndfSystemID = mosaic_xref.xtndfSystemID
        LEFT OUTER JOIN UOM_ALL AS UOM_PAK ON UOM_PAK.SystemID = mdm_core.SystemId
        AND UOM_PAK.MaterialID = mdm_core.MaterialId
        AND UOM_PAK.MaterialUnitofMeasureCode = 'PAK'
        LEFT OUTER JOIN UOM_ALL AS UOM_DS 
        ON UOM_DS.SystemID = mdm_core.SystemId  
        AND UOM_DS.MaterialID = mdm_core.MaterialId        
        AND UOM_DS.MaterialUnitofMeasureCode = 'DS'       
        LEFT OUTER JOIN UOM_ALL AS UOM_ZCP 
        ON UOM_ZCP.SystemID = mdm_core.SystemId   
        AND UOM_ZCP.MaterialID = mdm_core.MaterialId    
        AND UOM_ZCP.MaterialUnitofMeasureCode = 'ZCP'        
        LEFT OUTER JOIN UOM_ALL AS UOM_ST
        ON UOM_ST.SystemID = mdm_core.SystemId 
        AND UOM_ST.MaterialID = mdm_core.MaterialId       
        AND UOM_ST.MaterialUnitofMeasureCode = 'ST'         
        LEFT OUTER JOIN UOM_ALL AS UOM_CS ON UOM_CS.SystemID = mdm_core.SystemId
        AND UOM_CS.MaterialID = mdm_core.MaterialId
        AND UOM_CS.MaterialUnitofMeasureCode = 'CS'
        LEFT OUTER JOIN UOM_ALL AS UOM_L ON UOM_L.SystemID = mdm_core.SystemId
        AND UOM_L.MaterialID = mdm_core.MaterialId
        AND UOM_L.MaterialUnitofMeasureCode = 'L'
        LEFT OUTER JOIN UOM_ALL AS UOM_KG ON UOM_KG.SystemID = mdm_core.SystemId
        AND UOM_KG.MaterialID = mdm_core.MaterialId
        AND UOM_KG.MaterialUnitofMeasureCode = 'KG'
        LEFT OUTER JOIN UOM_ALL AS UOM ON UOM.SystemID = mdm_core.SystemId
        AND UOM.MaterialID = mdm_core.MaterialId
        AND UOM.MaterialUnitofMeasureCode = 'EA'
        LEFT OUTER JOIN UOM_ALL AS UOM_PAL ON UOM_PAL.SystemID = mdm_core.SystemId
        AND UOM_PAL.MaterialID = mdm_core.MaterialId
        AND UOM_PAL.MaterialUnitofMeasureCode = 'PAL'
        LEFT OUTER JOIN MDM_CLSSFN AS mdm_clssfn ON mdm_clssfn.SystemId = mdm_core.SystemId
        AND mdm_clssfn.MaterialId = mdm_core.MaterialId
        --LEFT OUTER JOIN GROUP_SIZE_ITEM grp_sz_item 
       -- ON (jda_core.MaterialId = grp_sz_item.Item OR mdm_core.MaterialId = grp_sz_item.Item )
       -- WHERE 1=1 {xcfmaterialscpextendedattribute.filters}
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
      DenominatorBaseUnitofMeasureConversion, 
      NumeratorBaseUnitofMeasureConversion, 
      PlanningUOMDenominatorBaseUnitofMeasureConversion, 
      PlanningUOMNumeratorBaseUnitofMeasureConversion, 
      ReportingEquivalentVolumeName, 
      ReportingEquivalentPackageFormatName, 
      NumeratorBaseUnitofMeasureConversionInLiters, 
      DenominatorBaseUnitofMeasureConversionInLiters, 
      DenominatorBaseUnitofMeasureConversionInKg, 
      NumeratorBaseUnitofMeasureConversionInKg, 
      FACTOR, 
      display_indicator,
      MaterialClassificationValue, 
      --GroupSize, 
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
    single_pack as(     
    select Country,	Category,	L3_Product_Group, PlanningItem,
    cast ((case when upper(Exact_Size_From) ="ASSORTED" THEN -9999999
    else Exact_Size_From
    end) AS DOUBLE) as Exact_Size_From,
    cast((case when upper(Exact_Size_To) ="ASSORTED" THEN -9999999
    else Exact_Size_To
    end) AS DOUBLE) as Exact_Size_To,	
    Size_Category
    from
    {singlepacksize}
  ),
    GDO_001_INT1 AS (
      SELECT
        ClientId,
        InstanceId,
        MaterialId,
        MaterialName,
        MaterialStatusCode,
        CASE
          WHEN SystemID IN (8) AND MaterialStatusCode IN ('Z2', 'Z3', 'Z7', 'Z8')
          AND SCPProductFlag = 'Y' THEN 'Active'
          WHEN SystemID IN (516, 518, 961) AND UPPER(MaterialStatusCode) = 'ACTIVE'
          AND SCPProductFlag = 'Y' THEN 'Active'
          WHEN SystemID IN (255) and (MaterialStatusCode is NULL or MaterialStatusCode = '') 
          AND SCPProductFlag = 'Y' THEN 'Active'
          WHEN SystemID IN (627) AND MaterialStatusCode = 'MA' 
          AND SCPProductFlag = 'Y' THEN 'Active'
          ELSE 'Inactive'
        END AS ItemStatus,
        MaterialUnitOfMeasureCode,
        FlavorName,
        FlavorCode,
        MaterialTypeCode,
        CASE
          WHEN MaterialTypeCode = '52' THEN CASE
            WHEN DenominatorBaseUnitofMeasureConversion = 0
            OR DenominatorBaseUnitofMeasureConversion IS NULL
            OR NumeratorBaseUnitofMeasureConversion = 0
            OR NumeratorBaseUnitofMeasureConversion IS NULL THEN CASE
              WHEN PlanningUOMDenominatorBaseUnitofMeasureConversion = 0
              OR PlanningUOMDenominatorBaseUnitofMeasureConversion IS NULL THEN '1 PAK * 1 CASE'
              ELSE '1 PAK * ' || CAST(
                CAST(
                  PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion AS INTEGER
                ) AS VARCHAR(100)
              ) || ' CASE'
            END
            ELSE NVL(
              CAST(
                CAST(
                  NumeratorBaseUnitofMeasureConversion / DenominatorBaseUnitofMeasureConversion AS INTEGER
                ) AS VARCHAR(100)
              ),
              ''
            ) || ' PAK * ' || NVL(
              CAST(
                CAST(
                  (
                    PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion
                  ) / (
                    NumeratorBaseUnitofMeasureConversion / DenominatorBaseUnitofMeasureConversion
                  ) AS INTEGER
                ) AS VARCHAR(100)
              ),
              ''
            ) || ' CASE'
          END
        END AS PackageName,
        CASE
          WHEN MaterialTypeCode = '52' THEN CASE
            WHEN DenominatorBaseUnitofMeasureConversion = 0
            OR DenominatorBaseUnitofMeasureConversion IS NULL
            OR NumeratorBaseUnitofMeasureConversion = 0
            OR NumeratorBaseUnitofMeasureConversion IS NULL THEN CASE
              WHEN PlanningUOMDenominatorBaseUnitofMeasureConversion = 0
              OR PlanningUOMDenominatorBaseUnitofMeasureConversion IS NULL THEN '1 PAK * 1 CASE'
              ELSE '1PAK_' || cast(
                CAST(
                  PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion AS INTEGER
                ) AS VARCHAR(100)
              ) || 'CASE'
            END
            ELSE NVL(
              CAST(
                CAST(
                  NumeratorBaseUnitofMeasureConversion / DenominatorBaseUnitofMeasureConversion AS INTEGER
                ) AS VARCHAR(100)
              ),
              ''
            ) || 'PAK_' || NVL(
              CAST(
                CAST(
                  (
                    PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion
                  ) / (
                    NumeratorBaseUnitofMeasureConversion / DenominatorBaseUnitofMeasureConversion
                  ) AS INTEGER
                ) AS VARCHAR(100)
              ),
              ''
            ) || 'CASE'
          END
        END AS PackageCountCode,
      cast(
      (case when UPPER(PackageSizeName)="ASSORTED" then -9999999
      when upper(split(PackageSizeName," ")[1]) in ("KG","L") THEN split(PackageSizeName," ")[0]*1000
      when upper(split(PackageSizeName," ")[1]) in ("G","ML") THEN split(PackageSizeName," ")[0]
      end) as DOUBLE) as conv_pgt_PackageSizeName,    
      PackageSizeName as l_Orginal_PackageSizeName,   
      PackageSizeCode as l_Orginal_PackageSizeCode, 
      (case when countrycode in ("GB","PL") then defaulted_ZCP_denominator
      else defaulted_PAK_denominator 
      end) as Inners,  
        PackageTypeName,
        PackageTypeCode,
        SubBrandName,
        SubBrandCode,
        BrandName,
        BrandCode,
        BrandGroupName,
        BrandGroupCode,
        ProductGroupName,
        ProductGroupCode,
        SCPProductCategoryName,
        SCPProductCategoryCode,
        CASE
          WHEN MaterialTypeCode = '52' THEN 'FG'
          WHEN MaterialTypeCode = '75' THEN 'SFG'
          WHEN MaterialTypeCode = '58' THEN 'ING'
          WHEN MaterialTypeCode = '67' THEN 'PKG'
        END AS ItemType,
     CASE
      when (MaterialTypeCode = 52 and countrycode in ("GB","PL")) THEN 
        (case 
        when display_indicator= "NON_DISPLAY" and defaulted_ZCP_denominator = 1 THEN "Single Pack"
        when display_indicator= "NON_DISPLAY" and defaulted_ZCP_denominator > 1 THEN "Multipack Pack"
        when display_indicator= "DISPLAY" and ceiling(defaulted_ZCP_denominator/defaulted_ST_denominator)=1 THEN "Single Pack"
        when display_indicator= "DISPLAY" and ceiling(defaulted_ZCP_denominator/defaulted_ST_denominator)  > 1 THEN "Multipack Pack"
        end)
      when MaterialTypeCode = 52 then
          (case 
          when display_indicator= "NON_DISPLAY" and defaulted_PAK_denominator = 1 THEN "Single Pack"
          when display_indicator= "NON_DISPLAY" and defaulted_PAK_denominator > 1 THEN "Multipack Pack"
          when display_indicator= "DISPLAY" and ceiling(defaulted_PAK_denominator/defaulted_ST_denominator)=1 THEN "Single Pack"
          when display_indicator= "DISPLAY" and ceiling(defaulted_PAK_denominator/defaulted_ST_denominator)  > 1 THEN "Multipack Pack"
          end)
      ELSE 'Single Pack'
      END AS Multipack,
        CASE
          WHEN MaterialTypeCode = 52 THEN (
            NVL(BrandName, 'null 1') || '-' || NVL(SubBrandShortName, 'null 2') || '-' || NVL(ReportingEquivalentVolumeName, 'null 3') || '-' || NVL(ReportingEquivalentPackageFormatName, 'null 4') || '-' || NVL(FlavorName, 'null 5')
          )
          ELSE NULL
        END AS ConsumerRetailUnit,
        SupplyChainPlanningProductionTechnologyName,
        CASE
          WHEN MaterialTypeCode = 52 THEN (
            NVL(BrandName, 'null 1') || '-' || NVL(SubBrandShortName, 'null 2') || '-' || NVL(PackageTypeShortName, 'null 3') || '-' || TRIM(
              ROUND(
                CASE
                  WHEN SCPProductCategoryCode IN ('2', '3') THEN (
                    DenominatorBaseUnitofMeasureConversionInLiters / NumeratorBaseUnitofMeasureConversionInLiters / NVL(FACTOR, 1)
                  )
                  WHEN SCPProductCategoryCode IN ('1', '4', '6') THEN (
                    DenominatorBaseUnitofMeasureConversionInKg / NumeratorBaseUnitofMeasureConversionInKg / NVL(FACTOR, 1)
                  )
                  ELSE (
                    PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion * NVL(FACTOR, 1)
                  )
                END * 1000,
                0
              )
            ) || '-' || NVL(FlavorName, '') || '-' || TRIM(
              ROUND(
                PlanningUOMNumeratorBaseUnitofMeasureConversion / PlanningUOMDenominatorBaseUnitofMeasureConversion * NVL(FACTOR, 1),
                0
              )
            )
          )
          ELSE NULL
        END AS CaseCount,
        SubBrandShortName,
        PackageTypeShortName,
        PackageSizeShortName,
        FlavorShortName,
        SupplyChainPlanningConsumerFormatName,
        MaterialGroupName,
        PurchasingGroupName,
        SupplyChainPlanningSegmentationText,
        PalletHeight,
        PROJECTID,
        PACKTYPE,
        SCPProductionTechnologyName,
        SupplyChainPlanningProductionSubTechnologyName,
        SystemId,
        CountryCode,
        --HarmonizedPackTypeName,
        CASE
          WHEN BrandGroupCode in ('34', '51', '57', '75', '78', '82', '159', '160', '162', '193', '198', '201', '205', '208', '214') THEN 'Y'
          ELSE 'N'
        END AS MixedPacksIndicator,
        CASE 
          WHEN MaterialClassificationValue = 'Y' THEN 1
          ELSE 0 END AS MaterialClassificationValue,
        SupplyChainPlanningContainerLevel2Code,
        SupplyChainPlanningHarmonizedContainerCode,
        SupplyChainPlanningPackContainerTechnologyCode,
        XTNDFSystemId,
        XTNDFReportingUnitId,
        XTNMarketCode
      FROM
        GDO_001_BASE_New
    ),
    SHIPMENTS AS (
      SELECT DISTINCT
        IBPDemandGroup,
        PlanningItem
      FROM
        {franceshipmenthistoryo9vw}
    ),
    SELLING_COUNTRY_CTE as (
      SELECT DISTINCT
        p.MaterialId,sc.sellingcountry
      FROM GDO_001_INT1 p
      LEFT JOIN selling_country_logic sc
        ON p.materialid = sc.MaterialId
        WHERE p.ItemType IN ('SFG','FG')
    ),
    GDO_001_INT2 AS (
      SELECT DISTINCT
        gdo1.ClientId,
        gdo1.InstanceId,
        gdo1.MaterialId,
        gdo1.MaterialName,
        gdo1.ItemStatus,
        gdo1.MaterialUnitOfMeasureCode,
        gdo1.FlavorName,
        gdo1.FlavorCode,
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
        gdo1.PackageTypeName,
        gdo1.PackageTypeCode,
        gdo1.SubBrandName,
        gdo1.SubBrandCode,
        gdo1.BrandName,
        gdo1.BrandCode,
        gdo1.BrandGroupName,
        gdo1.BrandGroupCode,
        gdo1.ProductGroupName,
        gdo1.ProductGroupCode,
        gdo1.SCPProductCategoryName,
        gdo1.SCPProductCategoryCode,
        gdo1.MaterialTypeCode,
        gdo1.ItemType,
        gdo1.Multipack,
        gdo1.ConsumerRetailUnit,
        gdo1.SupplyChainPlanningProductionTechnologyName,
        CASE 
          WHEN gdo1.ItemType='SFG' and gdo1.CaseCount is null 
           THEN 'NA'
          ELSE gdo1.CaseCount 
        END as CaseCount,
        gdo1.CountryCode,
        gdo1.SubBrandShortName,
        gdo1.PackageTypeShortName,
        gdo1.PackageSizeShortName,
        gdo1.FlavorShortName,
        gdo1.SupplyChainPlanningConsumerFormatName,
        gdo1.MaterialGroupName,
        gdo1.PurchasingGroupName,
        gdo1.SupplyChainPlanningSegmentationText,
        gdo1.PalletHeight,
        gdo1.PROJECTID,
        gdo1.PACKTYPE,
        gdo1.SCPProductionTechnologyName,
        gdo1.SupplyChainPlanningProductionSubTechnologyName,
        gdo1.SystemId,
        --gdo1.HarmonizedPackTypeName,
        CAST(gdo1.MixedPacksIndicator AS String) AS MixedPacksIndicator,
        CAST(gdo1.MaterialClassificationValue AS String) As MaterialClassificationValue,
        gdo1.XTNDFSystemId,
        gdo1.XTNDFReportingUnitId,
        gdo1.XTNMarketCode,
        sc.sellingcountry As SellingCountry,
        CASE WHEN gdo1.MaterialId LIKE '%NPD%' AND gdo1.ItemType = 'FG' THEN 1 ELSE 0 END AS DummyFlag,
        CASE WHEN shipments_domesticexport.PlanningItem IS NOT NULL THEN 'EXPORT' ELSE 'DOMESTIC' END AS DomesticExport,
        gdo1.SupplyChainPlanningContainerLevel2Code,
        gdo1.SupplyChainPlanningHarmonizedContainerCode,
        gdo1.SupplyChainPlanningPackContainerTechnologyCode,
        CASE 
        WHEN gdo1.Countrycode IN (SELECT DISTINCT country FROM single_pack) AND UPPER(gdo1.SCPProductCategoryName) IN ("GRAINS","SNACKS") AND gdo1.Multipack='Single Pack' THEN COALESCE(sng_mat.Size_Category,sng.Size_Category)
        WHEN gdo1.Countrycode IN (SELECT DISTINCT country FROM {multipacksize}) AND UPPER(gdo1.SCPProductCategoryName) IN ("GRAINS","SNACKS") AND gdo1.Multipack='Multipack Pack' THEN COALESCE(multi_mat.Size_Category,multi.Size_Category)
        ELSE l_Orginal_PackageSizeName 
      END AS PackagesizeName,
      CASE
        WHEN gdo1.Countrycode IN (SELECT DISTINCT country FROM single_pack) AND UPPER(gdo1.SCPProductCategoryName) IN ("GRAINS","SNACKS") AND gdo1.Multipack='Single Pack' THEN COALESCE(sng_mat.Size_Category,sng.Size_Category)
        WHEN gdo1.Countrycode IN (SELECT DISTINCT country FROM {multipacksize}) AND UPPER(gdo1.SCPProductCategoryName) IN ("GRAINS","SNACKS") AND gdo1.Multipack='Multipack Pack' THEN COALESCE(multi_mat.Size_Category,multi.Size_Category)
        ELSE l_Orginal_PackageSizeCode
      END AS PackagesizeCode
      FROM
        GDO_001_INT1 AS gdo1
      LEFT JOIN selling_country_cte AS sc ON gdo1.MaterialId = sc.MaterialId
      LEFT JOIN SHIPMENTS shipments_domesticexport 
      ON shipments_domesticexport.IBPDemandGroup LIKE '%FOT%'
      AND shipments_domesticexport.PlanningItem = gdo1.MaterialId
      LEFT JOIN (SELECT * FROM single_pack WHERE PlanningItem IS NOT NULL) sng_mat        
        ON gdo1.countrycode = sng_mat.Country
        AND gdo1.MaterialId = sng_mat.PlanningItem
        AND LOWER(gdo1.SCPProductCategoryName) = LOWER(sng_mat.Category)
        AND LOWER(gdo1.BrandGroupName) = LOWER(sng_mat.L3_Product_Group)
        AND gdo1.Multipack = 'Single Pack'  
        LEFT JOIN (SELECT * FROM {multipacksize} WHERE PlanningItem IS NOT NULL) multi_mat      
        ON gdo1.countrycode = multi_mat.Country
        AND gdo1.MaterialId = multi_mat.PlanningItem
        AND LOWER(gdo1.SCPProductCategoryName) = LOWER(multi_mat.Category)
        AND LOWER(gdo1.BrandGroupName) = LOWER(multi_mat.L3_Product_Group)
        AND gdo1.Multipack = 'Multipack Pack'  
        LEFT JOIN (SELECT * FROM single_pack WHERE PlanningItem IS NULL) sng       
        ON gdo1.countrycode = sng.Country
        AND LOWER(gdo1.SCPProductCategoryName) = LOWER(sng.Category)
        AND LOWER(gdo1.BrandGroupName) = LOWER(sng.L3_Product_Group)
        AND gdo1.Multipack = 'Single Pack'
        AND (gdo1.conv_pgt_PackageSizeName >= sng.Exact_Size_From AND gdo1.conv_pgt_PackageSizeName <= sng.Exact_Size_To)
        LEFT JOIN (SELECT * FROM {multipacksize} WHERE PlanningItem IS NULL) multi       
        ON gdo1.countrycode = multi.Country
        AND LOWER(gdo1.SCPProductCategoryName) = LOWER(multi.Category)
        AND LOWER(gdo1.BrandGroupName) = LOWER(multi.L3_Product_Group)
        AND gdo1.Multipack = 'Multipack Pack'
        AND (gdo1.Inners >= multi.Number_of_Inners_From AND gdo1.Inners <= multi.Number_of_Inners_To)
    ),
    GDO_001_INT3 AS (
      SELECT
        ClientId,
        InstanceId,
        MaterialId,
        MaterialName,
        ItemStatus,
        MaterialUnitOfMeasureCode,
        FlavorName,
        FlavorCode,
        PackageName,
        PackageCountCode,
        PackageSizeName,
        PackageSizeCode,
        PackageTypeName,
        PackageTypeCode,
        SubBrandName,
        SubBrandCode,
        BrandName,
        BrandCode,
        BrandGroupName,
        BrandGroupCode,
        ProductGroupName,
        ProductGroupCode,
        SCPProductCategoryName,
        SCPProductCategoryCode,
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
        MaterialTypeCode,
        ItemType,
        Multipack,
        ConsumerRetailUnit,
        SupplyChainPlanningProductionTechnologyName,
        CaseCount,
        CountryCode,
        SubBrandShortName,
        PackageTypeShortName,
        PackageSizeShortName,
        FlavorShortName,
        SupplyChainPlanningConsumerFormatName,
        MaterialGroupName,
        PurchasingGroupName,
        SupplyChainPlanningSegmentationText,
        PalletHeight,
        PROJECTID,
        PACKTYPE,
        SCPProductionTechnologyName,
        SupplyChainPlanningProductionSubTechnologyName,
        SystemId,
        --HarmonizedPackTypeName,
        MixedPacksIndicator,
        MaterialClassificationValue,
        XTNDFSystemId,
        XTNDFReportingUnitId,
        XTNMarketCode,
        SellingCountry,
        DummyFlag,
        DomesticExport,
        SupplyChainPlanningContainerLevel2Code,
        SupplyChainPlanningHarmonizedContainerCode,
        SupplyChainPlanningPackContainerTechnologyCode
      FROM
        GDO_001_INT2
    ),
    GDO_001_FINAL AS (
      SELECT
        ClientId,
        SystemId,
        CountryCode,
        MaterialId,
        CAST(NULL AS STRING) AS MaterialGlobalTradeItemNumber,
        MaterialName AS MaterialDescription,
        ItemStatus AS MaterialStatusCode,
        MaterialUnitOfMeasureCode AS UnitOfMeasureCode,
        FlavorName,
        FlavorCode,
        CAST(NULL AS STRING) AS PortfolioGroupName,
        CAST(NULL AS STRING) AS PortfolioGroupCode,
        CAST(NULL AS STRING) AS SalesOrganizationName,
        CAST(NULL AS STRING) AS SalesOrganizationCode,
        CAST(NULL AS STRING) AS ProductSubFamilyCode,
        CAST(NULL AS STRING) AS SourceSystemCountryCode,
        PackageName,
        PackageCountCode,
        PackageSizeName,
        PackageSizeCode,
        PackageTypeName,
        PackageTypeCode,
        SubBrandName,
        SubBrandCode,
        BrandName,
        BrandCode,
        BrandGroupName AS ProductGroupName,
        BrandGroupCode AS ProductGroupCode,
        ProductGroupName AS ProductLineName,
        ProductGroupCode AS ProductLineCode,
        SCPProductCategoryName AS ProductCategoryName,
        SCPProductCategoryCode AS ProductCategoryCode,
        L10Concatenated AS ProductHierarchyLevel10Id,
        L1Concatenated AS ProductHierarchyLevel9Id,
        L2Concatenated AS ProductHierarchyLevel8Id,
        L3Concatenated AS ProductHierarchyLevel7Id,
        L4Concatenated AS ProductHierarchyLevel6Id,
        L5Concatenated As ProductHierarchyLevel5Id,
        L6Concatenated AS ProductHierarchyLevel4Id,
        L7Concatenated AS ProductHierarchyLevel3Id,
        L8Concatenated AS ProductHierarchyLevel2Id,
        CAST(MaterialId AS STRING) AS ShortTermProductHierarchyLevelId,
        CAST(ProductHierarchyLevel7Id AS STRING) AS MidTermProductHierarchyLevelId,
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
        SubBrandShortName,
        PackageTypeShortName,
        PackageSizeShortName,
        FlavorShortName,
        CAST(PalletHeight AS Decimal(18,6)) as PalletHeightNumber,
        PROJECTID AS MaterialInnovationProjectId,
        SupplyChainPlanningConsumerFormatName,
        MaterialGroupName,
        PurchasingGroupName,
        SupplyChainPlanningSegmentationText,
        SCPProductionTechnologyName AS SupplyChainPlanningProductionTechnologyName,
        InstanceId,
        MaterialClassificationValue,
        CAST(NULL AS STRING) AS PackageSizeProfileCode,
        DomesticExport AS ProductDomesticExportCode,
        SupplyChainPlanningContainerLevel2Code,
        SupplyChainPlanningHarmonizedContainerCode,
        SupplyChainPlanningPackContainerTechnologyCode,
        XTNMarketCode,
        XTNDFSystemId,
        XTNDFReportingUnitId
      FROM
        GDO_001_INT3
    )
    SELECT
      ClientId,
      SystemId,
      CountryCode,
      MaterialId,
      MaterialGlobalTradeItemNumber,
      MaterialDescription,
      MaterialStatusCode,
      UnitOfMeasureCode,
      FlavorName,
      FlavorCode,
      PortfolioGroupName,
      PortfolioGroupCode,
      SalesOrganizationName,
      SalesOrganizationCode,
      ProductSubFamilyCode,
      PackageName,
      PackageCountCode,
      PackageSizeName,
      PackageSizeCode,
      PackageTypeName,
      PackageTypeCode,
      SubBrandName,
      SubBrandCode,
      BrandName,
      BrandCode,
      ProductGroupName,
      ProductGroupCode,
      ProductLineName,
      ProductLineCode,
      ProductCategoryName,
      ProductCategoryCode,
      ProductHierarchyLevel10Id,
      ProductHierarchyLevel9Id,
      ProductHierarchyLevel8Id,
      ProductHierarchyLevel7Id,
      ProductHierarchyLevel6Id,
      ProductHierarchyLevel5Id,
      ProductHierarchyLevel4Id,
      ProductHierarchyLevel3Id,
      ProductHierarchyLevel2Id,
      ShortTermProductHierarchyLevelId,
      MidTermProductHierarchyLevelId,
      case
        when ShortTermProductHierarchyLevelId = MaterialId then MaterialDescription
        when ShortTermProductHierarchyLevelId = ProductHierarchyLevel2Id then ProductLineName
        when ShortTermProductHierarchyLevelId = ProductHierarchyLevel3Id then ProductGroupName
        when ShortTermProductHierarchyLevelId = ProductHierarchyLevel4Id then BrandName
        when ShortTermProductHierarchyLevelId = ProductHierarchyLevel5Id then Concat(BrandName, "-", SubBrandName)
        when ShortTermProductHierarchyLevelId = ProductHierarchyLevel6Id then Concat(BrandName, "-", SubBrandName, "-", PackageTypeName)
        when ShortTermProductHierarchyLevelId = ProductHierarchyLevel7Id then Concat(BrandName,"-",SubBrandName,"-",PackageTypeName,"-",PackageSizeName)
        when ShortTermProductHierarchyLevelId = ProductHierarchyLevel8Id then Concat(BrandName,"-",SubBrandName,"-",PackageTypeName,"-",PackageSizeName,"-",PackageName)
        when ShortTermProductHierarchyLevelId = ProductHierarchyLevel9Id then Concat(BrandName,"-",SubBrandName,"-",PackageTypeName,"-",PackageSizeName,"-",PackageName,"-",FlavorName)
        when ShortTermProductHierarchyLevelId = ProductHierarchyLevel10Id then Concat(BrandName,"-",SubBrandName,"-",PackageTypeName,"-",PackageSizeName,"-",PackageName,"-",FlavorName,"-", CaseCountValue)
      end as ShortTermProductHierarchyLevelDescription,
      case
        when MidTermProductHierarchyLevelId = MaterialId then MaterialDescription
        when MidTermProductHierarchyLevelId = ProductHierarchyLevel2Id then ProductLineName
        when MidTermProductHierarchyLevelId = ProductHierarchyLevel3Id then ProductGroupName
        when MidTermProductHierarchyLevelId = ProductHierarchyLevel4Id then BrandName
        when MidTermProductHierarchyLevelId = ProductHierarchyLevel5Id then Concat(BrandName, "-", SubBrandName)
        when MidTermProductHierarchyLevelId = ProductHierarchyLevel6Id then Concat(BrandName, "-", SubBrandName, "-", PackageTypeName)
        when MidTermProductHierarchyLevelId = ProductHierarchyLevel7Id then Concat(BrandName,"-",SubBrandName,"-",PackageTypeName,"-",PackageSizeName)
        when MidTermProductHierarchyLevelId = ProductHierarchyLevel8Id then Concat(BrandName,"-",SubBrandName,"-",PackageTypeName,"-",PackageSizeName,"-",PackageName)
        when MidTermProductHierarchyLevelId = ProductHierarchyLevel9Id then Concat(BrandName,"-",SubBrandName,"-",PackageTypeName,"-",PackageSizeName,"-",PackageName,"-",FlavorName)
        when MidTermProductHierarchyLevelId = ProductHierarchyLevel10Id then Concat(BrandName,"-",SubBrandName,"-",PackageTypeName,"-",PackageSizeName,"-",PackageName,"-",FlavorName,"-",CaseCountValue)
      end as MidTermProductHierarchyLevelDescription,
      ProductHierarchyLevel1Id,
      MaterialTypeCode,
      MixedPacksIndicator,
      CAST(NULL AS STRING) AS ProductCustomerExclusiveCode,
      MultipackIndicatorCode,
      PackageSizeClassName,
      ConsumerRetailUnitGroupCode,
      SupplyChainPlanningResourceTechnologyName,
      CaseCountValue,
      DummyFlag,
      SellingCountryCodeListValue,
      PackTypeName,
      MaterialSourcingEntityName,
      SubBrandShortName,
      PackageTypeShortName,
      PackageSizeShortName,
      FlavorShortName,
      PalletHeightNumber,
      MaterialInnovationProjectId,
      SupplyChainPlanningConsumerFormatName,
      MaterialGroupName,
      PurchasingGroupName,
      SupplyChainPlanningSegmentationText,
      SupplyChainPlanningProductionTechnologyName,
      InstanceId,
      MaterialClassificationValue,
      PackageSizeProfileCode,
      ProductDomesticExportCode,
      CAST(NULL AS STRING) AS ProductSourcingCode,
      SupplyChainPlanningContainerLevel2Code,
      SupplyChainPlanningHarmonizedContainerCode,
      SupplyChainPlanningPackContainerTechnologyCode,
      SourceSystemCountryCode,
      XTNMarketCode,
      XTNDFSystemId,
      XTNDFReportingUnitId
    FROM
      GDO_001_FINAL)
"""       
sql_f = get_replaced_sql_string(param1, query)
sql_f = get_replaced_sql_string(param2, sql_f)
sql_f = get_replaced_sql_string(cmn_cfg, sql_f)
sql_f = sql_f.replace("ItemSTGenericizeAttribute",dic_field['ItemSTGenericizeAttribute'])
sql_f = sql_f.replace("ItemMTGenericizeAttribute",dic_field['ItemMTGenericizeAttribute'])

print(sql_f)
df = spark.sql(sql_f)

# COMMAND ----------

query = """
CREATE OR REPLACE GLOBAL TEMP VIEW
  {gdo_common_utilites.viewname}
AS
( 
	SELECT	
		ClientId,
    SystemId,
    CountryCode,
    MaterialId,
    MaterialGlobalTradeItemNumber,
    MaterialDescription,
    MaterialStatusCode,
    UnitOfMeasureCode,
    FlavorName,
    FlavorCode,
    PortfolioGroupName,
    PortfolioGroupCode,
    SalesOrganizationName,
    SalesOrganizationCode,
    ProductSubFamilyCode,
    PackageName,
    PackageCountCode,
    PackageSizeName,
    PackageSizeCode,
    PackageTypeName,
    PackageTypeCode,
    SubBrandName,
    SubBrandCode,
    BrandName,
    BrandCode,
    ProductGroupName,
    ProductGroupCode,
    ProductLineName,
    ProductLineCode,
    ProductCategoryName,
    ProductCategoryCode,
    ProductHierarchyLevel10Id,
    ProductHierarchyLevel9Id,
    ProductHierarchyLevel8Id,
    ProductHierarchyLevel7Id,
    ProductHierarchyLevel6Id,
    ProductHierarchyLevel5Id,
    ProductHierarchyLevel4Id,
    ProductHierarchyLevel3Id,
    ProductHierarchyLevel2Id,
    ShortTermProductHierarchyLevelId,
    MidTermProductHierarchyLevelId,
    MidTermProductHierarchyLevelDescription,
    ShortTermProductHierarchyLevelDescription,
    ProductHierarchyLevel1Id,
    MaterialTypeCode,
    MixedPacksIndicator,
    ProductCustomerExclusiveCode,
    MultipackIndicatorCode,
    PackageSizeClassName,
    ConsumerRetailUnitGroupCode,
    SupplyChainPlanningResourceTechnologyName,
    CaseCountValue,
    DummyFlag,
    SellingCountryCodeListValue,
    PackTypeName,
    MaterialSourcingEntityName,
    SubBrandShortName,
    PackageTypeShortName,
    PackageSizeShortName,
    FlavorShortName,
    PalletHeightNumber,
    MaterialInnovationProjectId,
    SupplyChainPlanningConsumerFormatName,
    MaterialGroupName,
    PurchasingGroupName,
    SupplyChainPlanningSegmentationText,
    SupplyChainPlanningProductionTechnologyName,
    InstanceId,
    MaterialClassificationValue,
    PackageSizeProfileCode,
    ProductDomesticExportCode,
    ProductSourcingCode,
    SourceSystemCountryCode,
    SupplyChainPlanningContainerLevel2Code,
    SupplyChainPlanningHarmonizedContainerCode,
    SupplyChainPlanningPackContainerTechnologyCode,
    XTNMarketCode,
    XTNDFSystemId,
    XTNDFReportingUnitId
	FROM
		{preGlobalTempViewStagingTable}
)
"""
sql_f = get_replaced_sql_string(param1, query)
sql_f = get_replaced_sql_string(param2, sql_f)
print(sql_f)
spark.sql(sql_f)
