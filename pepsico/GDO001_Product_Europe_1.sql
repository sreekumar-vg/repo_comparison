-- GDO001 Product Europe SQL Configuration File
-- This file configures the Product GDO for the Europe market
-- Created: 14/11/2025

DECLARE @Job_name VARCHAR(100) = 'GDO001_Product_Europe_r3'
DECLARE @market VARCHAR(50) = 'Europe'  
DECLARE @param1 NVARCHAR(MAX)
DECLARE @param2 NVARCHAR(MAX)
DECLARE @execution_env VARCHAR(10) = ''
DECLARE @ENV NVARCHAR(50) = @environment_name
DECLARE @Outbound_query NVARCHAR(MAX)
DECLARE @Gold_Schema_name VARCHAR(MAX),@View_name NVARCHAR(MAX)
DECLARE @schema_env NVARCHAR(10) = ''
DECLARE @Is_Trigger_Active NVARCHAR(10)
DECLARE @goldshare_env NVARCHAR(10)

SET @Gold_Schema_name = 'glbl_ibp_gold';
SET @View_name = CONCAT(@Gold_Schema_name, '.EuropeProductVW');
SET @Outbound_query = CONCAT('select SourceSystemId,CountryIsoCdv,Item,ItemSTGenericize,ItemMTGenericize,PlanningItem,ItemDescription,ItemStatus,BaseUOM,Flavor,FlavorCode,Count,CountCode,Size,SizeCode,Container,ContainerCode,SubBrand,SubBrandCode,Brand,BrandCode,ProductGroup,ProductGroupCode,ProductLine,ProductLineCode,Category,CategoryCode,L10Concatenated,L9Concatenated,L8Concatenated,L7Concatenated,L6Concatenated,L5Concatenated,L4Concatenated,L3Concatenated,L2Concatenated,L1Concatenated,ItemType,MixedPacks,CustomerExclusive,Multipack,SizeProfile,ConsumerRetailUnit,ResourceTechnology,DomesticExport,Sourcing,Platform,CaseCount,DummyFlag,SourceSystemCountryCode,PackType,SubBrandShortName,PackageTypeShortName,PackageSizeShortName,FlavorShortName,ProjectId,Format,RMMATGROUP,RMPURCHGROUP,SPSEGMENTATION,ProductTech,PromoItemFlag,PackContainerL2,PackContainer,SellingCountry,PalletHeight,STGenericizeItemDescription,MTGenericizeItemDescription,SizeValue,SizeUOM,FormatAttribute from ', @View_name);

-- Europe Market ADS Configuration
DECLARE @ADS_IN NVARCHAR(50) = CONCAT('/europe/', @ENV, '/GDO1/IN')

-- Environment-specific execution suffix for Europe
IF @ENV = 'dev' 
BEGIN
    SET @execution_env = 'p2d';
    SET @schema_env='_p2d';
    SET @goldshare_env = 'dev';
    SET @Is_Trigger_Active = 'False';
END
ELSE IF @ENV = 'qa' 
BEGIN
    SET @execution_env = 'p2d';
    SET @schema_env='_p2d';
    SET @goldshare_env = 'qa';
    SET @Is_Trigger_Active = 'False';
END
ELSE IF @ENV = 'preprod' 
BEGIN
    SET @execution_env = 'prod';
    SET @schema_env='';
    SET @goldshare_env = 'prod';
    SET @Is_Trigger_Active = 'True';
END
ELSE
BEGIN
    SET @execution_env = 'prod';
    SET @schema_env='';
    SET @goldshare_env = 'prod';
    SET @Is_Trigger_Active = 'True';
END

SET @param1 = '{
    "product_staging": { 
        "dbname": "uc_' + @ENV + '_snt_ibp_01.ibp_gold_staging_europe", 
        "tblname": "Product_staging_Europe",
        "version": "", 
        "filters": ""
    },
    "xcfmaterialunitofmeasure": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "xcfmaterialunitofmeasure",
        "version": "",
        "filters": ""
    },
    "xcflocationmaterialattribute": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "XCFLocationMaterialAttribute",
        "version": "",
        "filters": "PurchasingGroupName IS NOT NULL AND PurchasingGroupName <> \"\" AND XTNDFSystemId IN (1008, 1961) AND XTNDFReportingUnitId in (106903,100009)"
    },
    "xtnsupplychainshipmentsourcing": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "xtnsupplychainshipmentsourcing",
        "version": "",
        "filters": "(OriginLocationBusinessUnitCode IN (\"BE\",\"NL\",\"FR\",\"ES\",\"PT\",\"LU\",\"IT\",\"GB\",\"PL\",\"DE\", \"MU\") OR DestinationLocationBusinessUnitCode IN (\"BE\",\"NL\",\"FR\",\"ES\",\"PT\",\"LU\",\"IT\",\"GB\",\"PL\",\"DE\", \"MU\"))",
        "comments": "CR26792525 Include Country ‘MU’ into IBP SP Scope"
    },
    "xcfmaterialcore": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "XCFMaterialCore",
        "version": "",
        "filters_jda": "CountryCode IN (\"BE\",\"NL\",\"FR\",\"ES\",\"PT\",\"LU\",\"IT\",\"GB\",\"PL\",\"DE\") AND SystemDescription = \"ESSAJDA\" AND MaterialDemandPlanningFlag = \"UDT_MATERIAL_COUNTRY\" AND DeletionIndicator IN (\"Y\", \"N\")",
        "filters_jda_join": "mc.XTNDFReportingUnitId = 106901 AND mc.XTNDFSystemId = 1564",
        "filters_mdm": "XTNDFReportingUnitId IN (106903,107240,100009) AND MaterialTypeCode IN (\"52\",\"75\",\"58\",\"67\")"
    },
    "xcflocationcore": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_location' + @schema_env + '_view",
        "tblname": "xcflocationcore",
        "version": "",
        "filters": "SystemId = 564 AND (LocationTypeCode NOT IN (\"RG\", \" \") or LocationTypeCode is null) AND CountryCode IN (\"BE\",\"NL\",\"FR\",\"ES\",\"PT\",\"LU\",\"IT\",\"GB\",\"PL\",\"DE\", \"MU\") AND DeleteIndicator IN (\"Y\", \"N\")",
        "comment": "Filter countries that are in DP, SP scope; LocationTypeCode inclusive of null records excluding RG and other invalid location ids",
        "comments": "CR26792525 Include Country ‘MU’ into IBP SP Scope"
    },
    "xtnsupplychainplanmateriallocation": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "XTNSupplyChainPlanMaterialLocation",
        "version": "",
        "filters": ""
    },
    "xtnsupplyplanbillofmaterial": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "XTNSupplyPlanBillOfMaterial",
        "version": "",
        "filters": ""
    },
    "xcfmaterialscpextendedattribute": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "xcfmaterialscpextendedattribute",
        "version": "",
        "filters": ""
    },
    "xcfmaterialsupplychainplanningextendattribute": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "XCFMaterialSupplyChainPlanningExtendAttribute",
        "version": "",
        "filters": "MaterialDemandPlanningCode = \"ITEM\" AND DeletionIndicator IN (\"N\",\"Y\")"
    },
    "xcfmaterialcrossreference": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "XCFMaterialCrossReference",
        "version": "",
        "filters": "XTNDFSystemId = 101348 AND XTNDFReportingUnitId = 106903"
    }
}'

SET @param2 = '{
    "xtnplanningmaterialunit": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "XTNPlanningMaterialUnit",
        "version": "",
        "filters": "XTNDFSystemId = 101348 AND XTNDFReportingUnitId = 106903 AND CustomProductAttribute10Name IN (\"ACTIVE\", \"NPD\") AND MaterialInnovationID IS NOT NULL"
    },
    "mosaicproductderivedview": {
        "dbname": "uc_' + @goldshare_env + '_snt_gold_01.gold_share_vw",
        "tblname": "mosaic_product",
        "version": "",
        "filters": "SpotAttribute10Name IN (\"ACTIVE\", \"NPD\") AND MarketUnitName IN (\"BENELUX\", \"POLAND_RETRO\", \"UKBU_RETRO\") AND (TRIM(GPRAccoladeId) <> \"\" or GPRAccoladeId is null) AND ActiveFlag IN (\"Y\", \"D\")"
    },
    "xcfmaterialclassification": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "xcfmaterialclassification",
        "version": "",
        "filters": "XTNDFReportingUnitId in (106903,100009) AND XTNDFSystemID IN (1008,1961) AND MaterialClassificationTypeName = \"Material Class\" AND MaterialClassificationName in ( \"PROMOTIONAL INDICATOR\", \"SPECIAL_IBP_FL\") AND RecordStatusName = \"ACTIVE\"",
        "comment": "26935631 Filter condition change for MaterialClassificationName column"
    },
    "europeedwforecastvw": {
        "dbname": "uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
        "tblname": "europeedwforecasto9vw",
        "version": "",
        "filters": ""
    },
    "supplychainplanmaterialdfudemandforecastsummary": {
        "dbname": "uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
        "tblname": "SupplyChainPlanMaterialDFUDemandForecastSummary",
        "version": "",
        "filters": "b.planningitem IS NULL",
        "filters1": "(lower(IBPDemandGroup) <> \"not informed\" or IBPDemandGroup is null)",
        "comment": "BUG26908462 ‘No’ appearing linked to Not Informed from GDO 101B"
    },
    "europedfulowestlevelo9vw": {
        "dbname": "uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
        "tblname": "EuropeDFULowestLevelo9VW",
        "version": "",
        "filters": "LEFT(IBPDemandGroup, 2) = \"FR\"",
        "comment": "For same item present in multiple countries with different group size, then FR group size is prioritised to standardize the group size"
    },
    "europebomvw": {
        "dbname": "uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
        "tblname": "EuropeBOMVW",
        "version": "",
        "filters": ""
    },
    "group_size_by_item": {
        "dbname": "uc_' + @ENV + '_snt_ibp_01.ibp_gold_staging_europe",
        "tblname": "group_size_by_item",
        "version": "",
        "filters": ""
    },
    "europeshipmenthistoryvw": {
        "dbname": "uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
        "tblname": "europeshipmenthistoryvw",
        "version": "",
        "filters": ""
    },
    "europehistoryrealignedvw": {
        "dbname": "uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
        "tblname": "europehistoryrealignedvw",
        "version": "",
        "filters2": "( RealignedActuals > 0 OR STCopyHist > 0 OR MTCopyHist > 0 )",
        "filters1": "LEFT(IBPDemandGroup, 2) = \"FR\"",
        "comment": "For same item present in multiple countries with different group size, then FR group size is prioritised to standardize the group size"
    },
    "xtnsupplychaindemandforecastunit": {
        "dbname": "uc_' + @execution_env + '_snt_fdn_01.fdn_material' + @schema_env + '_view",
        "tblname": "XTNSupplyChainDemandForecastUnit",
        "version": "",
        "filters": "XTNDFSystemId = 1564 AND XTNDFReportingUnitId = 106901"
    },
    "single_pack_size_uk_pl": {
        "dbname": "uc_' + @ENV + '_snt_ibp_01.ibp_gold_staging_europe",
        "tblname": "single_pack_size_uk_pl",
        "version": "",
        "filters": ""
    },
    "multipack_size_uk_pl": {
        "dbname": "uc_' + @ENV + '_snt_ibp_01.ibp_gold_staging_europe",
        "tblname": "multipack_size_uk_pl",
        "version": "",
        "filters": ""
    },
    "format_uk_pl": {
        "dbname": "uc_' + @ENV + '_snt_ibp_01.ibp_gold_staging_europe",
        "tblname": "format_uk_pl",
        "version": "",
        "filters": ""
    },
    "location_gold":{
        "dbname":"uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
        "tblname":"Location",
        "filters":"XTNMarketcode=\"Europe\""
    },
    "EuropeNetDemandVW":{
        "dbname":"uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
        "tblname":"EuropeNetDemandVW",
        "filters":""
    },
    "gdo_common_utilites": { 
        "dbname": "", 
        "tblname": "", 
        "version": "", 
        "filters": "",
        "viewname": "vw_Product"
    }
}'

-- Job Registration
EXEC [ibp_europe].[crud_ibp_Jobs] 
    @Job_name = @Job_name,
    @Market_ref = @market,
    @Load_Type = 'OVERWRITE',
    @Target_table_name = 'Product',
    @Target_type = 'Table',
    @Etl_notebook_path = '/IBP_DE/Europe_UC/GDO/Europe/GDO_001_Product/GDO_001_Product_Europe_Gold_ntbk',
    @Is_active = 'True',
    @Dq_enabled = 'True',
    @Outbound_flag = 'Outbound',
    @Ctrl_file_flag = 'False',
    @Gold_Schema_name = @Gold_Schema_name,
    @Partition_columns = 'N/A'

-- Data Quality Configuration
EXEC [ibp_europe].[crud_jobs_dq_cfg] 
    @Job_name = @Job_name,
    @Market_Ref_name = @market,
    @Dataset_name = 'GDO001ProducteuropeDQ',
    @Table_name = 'global_temp.vw_Product',
    @Job_layer = 'gold',
    @System_ID = NULL,
    @Reporting_ID = NULL,
    @Merge_keys = 'ClientId,InstanceId,SystemId,CountryCode,MaterialId,XTNMarketCode,XTNDFSystemId,XTNDFReportingUnitId'

-- Parameter Configuration
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'gold_ntbk_param1_json',@Key_value = @param1,@Config_type = 'job_details',@lowercase_value = 0

EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'gold_ntbk_param2_json',@Key_value = @param2,@Config_type = 'job_details',@lowercase_value = 0

-- Outbound Configuration - File Name
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'file_name',@Key_value = 'GDO1_Product',@Config_type = 'outbound_configs',@lowercase_value = 0

-- Outbound Configuration - Primary Key List
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'pklist',@Key_value = 'ClientId,InstanceId,SystemId,CountryCode,MaterialId,XTNMarketCode,XTNDFSystemId,XTNDFReportingUnitId',@Config_type = 'job_details',@lowercase_value = 0

-- Outbound Configuration - Custom Query
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'outbound_query',@Key_value = @Outbound_query,@Config_type = 'outbound_configs',@lowercase_value = 0

-- Outbound Configuration - ADS Target Path
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'target_path_ads',@Key_value = @ADS_IN,@Config_type = 'outbound_configs',@lowercase_value = 0

-- Outbound Configuration - ADS File Format
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'file_format_ads',@Key_value = 'parquet',@Config_type = 'outbound_configs',@lowercase_value = 0

-- Outbound Configuration - ADS File Format Options
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'file_format_options_ads',@Key_value = '{"compression":"gzip"}',@Config_type = 'outbound_configs',@lowercase_value = 0

EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'o9_integration',@Key_value = 'ads',@Config_type = 'outbound_configs',@lowercase_value = 0

EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'archive_path',@Key_value = 'O9Outbound/Archive',@Config_type = 'outbound_configs',@lowercase_value = 0

-- Clone Configuration
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'is_clone',@Key_value = 'True',@Config_type = 'clone_configs',@lowercase_value = 0

-- Unity Catalog Configuration
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name = @Job_name,@Market_ref = @market,@Key_name = 'run_on_uc',@Key_value = 'True',@Config_type = 'uc_configs',@lowercase_value = 0

-- Post Notebook Configuration - Test Notebook
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] 
    @Job_name = @Job_name,
    @Market_ref = @market,
    @Key_name = 'post_gold_ntbks_0',
    @Key_value = '/IBP_DE/Europe_UC/GDO/Europe/GDO_001_Product/GDO001_Product_Europe_Gold_test_ntbk',
    @Config_type = 'post_ntbks_config',
    @lowercase_value = 0

-- Trigger
EXEC [ibp_europe].[crud_ibp_jobs_triggers] @Trigger_name='17_30_UTC',@Job_name=@Job_name,@Market_ref=@market,@Is_mandatory='T',@Is_Active=@Is_Trigger_Active
