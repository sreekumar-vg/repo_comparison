DECLARE @execution_env NVARCHAR(10)
DECLARE @ENV NVARCHAR(50) = @environment_name
DECLARE @SFTP_IN NVARCHAR(50) = CONCAT('/Europe/', @ENV,'/GDO1/IN')
DECLARE @param1_uc NVARCHAR(MAX)
DECLARE @param2_uc NVARCHAR(MAX)
DECLARE @Gold_Schema_name NVARCHAR(MAX),@View_name NVARCHAR(MAX)
DECLARE @schema_env NVARCHAR(10)
DECLARE @ADS_IN NVARCHAR(50)
DECLARE @Outbound_query NVARCHAR (MAX)
DECLARE @Is_Trigger_Active NVARCHAR(10)
DECLARE @DQ_Asset NVARCHAR(100)
DECLARE @reconciliation_parameters NVARCHAR(MAX)

IF @ENV IN ('qa', 'preprod')
BEGIN
    SET @ADS_IN = CONCAT('/europe/', 'PREPRODV1','/GDO1/IN');
    SET @Gold_Schema_name = 'glbl_ibp_gold_sustain_europe';
    EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name = 'db_stage',@Key_value = 'ibp_gold_staging_sustain_europe',@Config_type = 'dq_config', @lowercase_value = 0;
    EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name = 'db_error',@Key_value = 'ibp_dq_error_sustain_europe',@Config_type = 'dq_config', @lowercase_value = 0;
    SET @DQ_Asset = 'SNT_IBP_Gdo001ProductFrDQSustain';
END
ELSE
BEGIN
    SET @ADS_IN = CONCAT('/europe/', @ENV,'/GDO1/IN');
    SET @Gold_Schema_name = 'glbl_ibp_gold';
    SET @DQ_Asset = 'Gdo001ProductFrDQ';
END

SET @View_name = CONCAT(@Gold_Schema_name, '.EuropeProductVW');
SET @Outbound_query = CONCAT('select SourceSystemId,CountryIsoCdv,Item,ItemSTGenericize,ItemMTGenericize,PlanningItem,ItemDescription,ItemStatus,BaseUOM,Flavor,FlavorCode,Count,CountCode,Size,SizeCode,Container,ContainerCode,SubBrand,SubBrandCode,Brand,BrandCode,ProductGroup,ProductGroupCode,ProductLine,ProductLineCode,Category,CategoryCode,L10Concatenated,L9Concatenated,L8Concatenated,L7Concatenated,L6Concatenated,L5Concatenated,L4Concatenated,L3Concatenated,L2Concatenated,L1Concatenated,ItemType,MixedPacks,CustomerExclusive,Multipack,SizeProfile,ConsumerRetailUnit,ResourceTechnology,DomesticExport,Sourcing,Platform,CaseCount,DummyFlag,SourceSystemCountryCode,PackType,SubBrandShortName,PackageTypeShortName,PackageSizeShortName,FlavorShortName,ProjectId,Format,RMMATGROUP,RMPURCHGROUP,SPSEGMENTATION,ProductTech,PromoItemFlag,PackContainerL2,PackContainer,SellingCountry,PalletHeight,STGenericizeItemDescription,MTGenericizeItemDescription from ', @View_name);


IF @ENV = 'dev' 
BEGIN
    SET @execution_env = 'p2d';
    SET @schema_env='_p2d';
    SET @Is_Trigger_Active = 'False';
END
ELSE IF @ENV = 'qa' 
BEGIN
    SET @execution_env = 'p2d';
    SET @schema_env='_p2d';
    SET @Is_Trigger_Active = 'False';
END
ELSE IF @ENV = 'preprod' 
BEGIN
    SET @execution_env = 'prod';
    SET @schema_env='';
    SET @Is_Trigger_Active = 'False';
END
ELSE
BEGIN
    SET @execution_env = 'prod';
    SET @schema_env='';
    SET @Is_Trigger_Active = 'True';
END

SET @reconciliation_parameters = '{
  "SilverMetrics": "COUNT(DISTINCT MaterialId)",
  "GoldMetrics": "COUNT(DISTINCT MaterialId)",
  "ErrorMetrics": "COUNT(DISTINCT MaterialId)"
}'

SET @param1_uc = '{ 
  "xcfmaterialunitofmeasure":{ 
    "dbname":"uc_'+ @ENV +'_snt_fdn_01.fdn_material' + @schema_env + '_view", 
    "tblname":"xcfmaterialunitofmeasure", 
    "version":"", 
    "filters": "" 
  }, 
  "XCFLocationMaterialAttribute":{ 
    "dbname":"uc_'+ @ENV +'_snt_fdn_01.fdn_material' + @schema_env + '_view", 
    "tblname":"XCFLocationMaterialAttribute", 
    "version":"", 
    "filters": "(PurchasingGroupName IS NOT NULL AND PurchasingGroupName <> \"\") AND SystemId in (8,255,516,518,627,961) AND XTNDFReportingUnitId in (106903,100009) AND XTNDFSystemID IN (1008,1961)" 
  },
  "XCFMaterialCore_JDA":{
    "dbname":"uc_'+ @ENV +'_snt_fdn_01.fdn_material' + @schema_env + '_view",
    "tblname":"XCFMaterialCore",
    "version":"",
     "filters":"( ( CountryCode IN (\"FR\", \"NL\", \"LU\", \"BE\",\"DE\", \"ES\", \"PT\") AND RIGHT(MaterialId,3) IN (\"_01\") ) OR ( CountryCode IN (\"GB\") AND RIGHT(MaterialId,3) IN (\"_13\") ) OR ( CountryCode IN (\"FR\", \"NL\", \"LU\", \"BE\", \"ES\", \"PT\", \"GB\",\"DE\") AND RIGHT(MaterialId, 3) IN (\"_21\") )) AND SystemDescription = \"ESSAJDA\" AND MaterialDemandPlanningFlag = \"UDT_MATERIAL_COUNTRY\" AND DeletionIndicator IN (\"Y\", \"N\")"
  },
  "XCFMaterialCore_MDM":{
    "dbname":"uc_'+ @ENV +'_snt_fdn_01.fdn_material' + @schema_env + '_view",
    "tblname":"XCFMaterialCore",
    "version":"",
    "filters":"MaterialTypeCode IN (\"52\", \"75\", \"58\", \"67\")"
  },
  "xcfmaterialscpextendedattribute":{
    "dbname":"uc_'+ @ENV +'_snt_fdn_01.fdn_material' + @schema_env + '_view",
    "tblname":"xcfmaterialscpextendedattribute",
    "version":"",
    "filters": "" 
  },
  "XCFMaterialSupplyChainPlanningExtendAttribute":{
    "dbname":"uc_'+ @execution_env +'_snt_fdn_01.fdn_material' + @schema_env + '_view",
    "tblname":"XCFMaterialSupplyChainPlanningExtendAttribute",
    "version":"",
    "filters":"MaterialDemandPlanningCode = \"ITEM\" AND DeletionIndicator IN (\"N\",\"Y\")"
  },
  "XCFmaterialclassification":{
    "dbname":"uc_'+ @ENV +'_snt_fdn_01.fdn_material' + @schema_env + '_view",
    "tblname":"xcfmaterialclassification",
    "version":"",
    "filters":"mdm_clssfn.XTNDFReportingUnitId in (106903,100009) AND mdm_clssfn.XTNDFSystemID IN (1008,1961) AND mdm_clssfn.MaterialClassificationTypeName = \"Material Class\" AND mdm_clssfn.MaterialClassificationName = \"PROMOTIONAL INDICATOR\" AND mdm_clssfn.RecordStatusName = \"ACTIVE\""
  },
  "XCFMaterialCrossReference":{
    "dbname":"uc_'+ @execution_env +'_snt_fdn_01.fdn_material' + @schema_env + '_view",
    "tblname":"XCFMaterialCrossReference",
    "version":"",
    "filters":"(MarketUnitName = \"FR\" or MarketUnitName = \"ND\") and XTNDFSystemId = 101348 and XTNDFReportingUnitId = 106903"
  },
  "XTNPlanningMaterialUnit":{
    "dbname":"uc_'+ @execution_env +'_snt_fdn_01.fdn_material' + @schema_env + '_view",
    "tblname":"XTNPlanningMaterialUnit",
    "version":"",
    "filters":"(MarketUnitName = \"FR\" or MarketUnitName = \"ND\") and XTNDFSystemId = 101348 and XTNDFReportingUnitId = 106903 AND CustomProductAttribute10Name IN (\"ACTIVE\",\"NPD\") AND MaterialInnovationID IS NOT NULL"
  },
  "franceshipmenthistoryo9vw":{
    "dbname":"uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
    "tblname":"europeshipmenthistoryvw",
    "version":"",
    "filters":""
  },
  "FranceBOMO9VW":{
    "dbname":"uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
    "tblname":"EuropeBOMVW",
    "version":"",
    "filters":""
  },
  "FranceDFULowestLevelFEVW":{
    "dbname":"uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
    "tblname":"EuropeDFULowestLevelo9VW",
    "version":"",
    "filters":"LEFT(IBPDemandGroup,2) = \"FR\""
  },
  "franceedwforecastvw":{
    "dbname":"uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
    "tblname":"europeedwforecasto9vw",
    "version":"",
    "filters":""
  },
  "SupplyChainPlanMaterialDFUDemandForecastSummary":{
    "dbname":"uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
    "tblname":"SupplyChainPlanMaterialDFUDemandForecastSummary",
    "version":"",
    "filters":"b.planningitem IS NULL"
  },
  "BnlxUCview":{ 
    "dbname":"uc_' + @ENV + '_snt_ibp_01.ibp_gold_staging_europe", 
    "tblname":"mosaicproductderivedview", 
    "version":"", 
    "filters": "" 
  }
}'



 SET @param2_uc = '{
	 "mosaico9mapping":{ 
    "dbname":"", 
    "tblname":"", 
    "query":"SELECT DISTINCT PlanningItem, b.HarmonizedPackTypeName AS PACKTYPE, MaterialInnovationID AS PROJECTID, \"SilverTable\" AS MosaicSource FROM Mosaic_silver_view AS a INNER JOIN uc_'+@execution_env+'_snt_fdn_01.fdn_material'+@schema_env+'_view.XTNPlanningMaterialUnit as b ON a.MOSAIC_SKU_CDV=b.PlanningMaterialGroupID WHERE (MarketUnitName = \"FR\" or MarketUnitName = \"ND\") and XTNDFSystemId = 101348 and XTNDFReportingUnitId = 106903 AND CustomProductAttribute10Name IN (\"ACTIVE\",\"NPD\") AND MaterialInnovationID IS NOT NULL QUALIFY ROW_NUMBER() OVER (PARTITION BY PlanningItem ORDER BY MaterialInnovationID) = 1 UNION ALL SELECT DISTINCT CASE WHEN SellingSKUCode LIKE \"NPD_BNL%\" THEN CONCAT(SellingSKUCode,\"_21\") ELSE CONCAT(SellingSKUCode,\"_01\") END AS PlanningItem, HarmonizedPackTypeName AS PACKTYPE, GPRAccoladeId AS PROJECTID, \"UCView\" AS MosaicSource FROM uc_prod_snt_gold_01.gold_share_vw.mosaic_product  WHERE SpotAttribute10Name IN (\"ACTIVE\",\"NPD\") AND MarketUnitName = \"BENELUX\" AND TRIM(GPRAccoladeId) <> \"\" AND SellingSKUCode NOT IN (SELECT DISTINCT MDMid FROM Mosaic_silver_view) AND ActiveFlag IN (\"Y\",\"D\")"
  },
  "preGlobalTempViewStagingTable":{
    "dbname":"uc_' + @ENV + '_snt_ibp_01.ibp_gold_staging_europe",
    "tblname":"product_staging",
    "version":"",
    "filters":""
  },
  "gdo_common_utilites":{
    "dbname":"",
    "tblname":"",
	  "query":"",
    "viewname":"vw_product"
  },
  "RealignedHistoryView":{
    "dbname":"uc_' + @ENV + '_snt_ibp_01.' + @Gold_Schema_name + '",
    "tblname":"europehistoryrealignedvw",
    "version":"",
    "filters":"LEFT(IBPDemandGroup,2) = \"FR\" AND (RealignedActuals > 0 OR STCopyHist > 0 OR MTCopyHist > 0)"
  },
    "singlepacksize":{
    "dbname":"uc_' + @ENV + '_snt_ibp_01.ibp_gold_staging_europe",
    "tblname":"single_pack_size_uk_pl",
    "version":"",
    "filters":""
  },
  "multipacksize":{
    "dbname":"uc_' + @ENV + '_snt_ibp_01.ibp_gold_staging_europe",
    "tblname":"multipack_size_uk_pl",
    "version":"",
    "filters":""
  }
 }'


--JobDetails
EXEC [ibp_europe].[crud_ibp_Jobs]
@Job_name='GDO1_Product_Bnlx',
@Market_ref='Benelux',
@Load_Type='OVERWRITE',
@Target_table_name='Product',
@Target_type='Table',
@Etl_notebook_path='/IBP_DE/Europe/GDO/France/GDO_001_Product/GDO_001_Product_p2d_France_gold_nb',
@Is_active='True',
@Dq_enabled='True',
@Outbound_flag='outbound',
@Ctrl_file_flag='False',
@Gold_Schema_name=@Gold_Schema_name,
@Partition_columns='N/A'

--DqConfig
EXEC [ibp_europe].[crud_jobs_dq_cfg] 
@Job_name ='GDO1_Product_Bnlx',
@Dataset_name=@DQ_Asset,
@Market_Ref_name ='Benelux',
@Table_name='global_temp.VW_Product',
@Job_layer='gold',
@System_ID=Null,
@Reporting_ID=Null,
@Merge_keys='ClientId,InstanceId,SystemId,CountryCode,MaterialId,XTNMarketCode,XTNDFSystemId,XTNDFReportingUnitId',
@Updated_by=NULL,
@Updated_date=NULL

--Job details Europe Outbound
EXEC [ibp_europe].[crud_ibp_Jobs]
@Job_name='GDO1_Product_Europe',
@Market_ref='Benelux',
@Load_Type='',
@Target_table_name='',
@Target_type='Product_outbound',
@Etl_notebook_path='',
@Is_active='False',
@Dq_enabled='False',
@Outbound_flag='outbound',
@Ctrl_file_flag='False',
@Gold_Schema_name='N/A',
@Partition_columns='N/A';




--JobConfig-outbound
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='archive_path',@Key_value='O9Outbound/Archive',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='EmailId',@Key_value='dl-ibp-fr_bnlx-cdodata@pepsico.com',@Config_type='job_details',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='file_format',@Key_value='csv',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='file_format_options',@Key_value='{"header":"true","multiLine":"false","delimiter":"^"}',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='file_name',@Key_value='GDO1_Product',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='pklist',@Key_value='ClientId,InstanceId,SystemId,CountryCode,MaterialId,XTNMarketCode,XTNDFSystemId,XTNDFReportingUnitId',@Config_type='job_details',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='sftp_file_name',@Key_value='GDO1_Product',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='sftp_path',@Key_value=@SFTP_IN,@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='target_path',@Key_value='O9Outbound/GDO1_Product_Bnlx',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='outbound_query',@Key_value=@Outbound_query,@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='gold_ntbk_param1_json_uc',@Key_value=@param1_uc,@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='gold_ntbk_param2_json_uc',@Key_value=@param2_uc,@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='target_path_ads',@Key_value=@ADS_IN,@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='o9_integration',@Key_value='ads',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='run_on_uc',@Key_value='True',@Config_type='uc_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='Etl_notebook_path_uc',@Key_value='/IBP_DE/Europe_UC/GDO/France/GDO_001_Product/GDO_001_Product_p2d_France_gold_nb',@Config_type='uc_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Key_name='reconciliation_parameters',@Key_value=@reconciliation_parameters,@Config_type='reconciliation_ntbk',@lowercase_value=0

--JobConfig-outbound-Europe
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='archive_path',@Key_value='O9Outbound/Archive',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='EmailId',@Key_value='dl-ibp-fr_bnlx-cdodata@pepsico.com',@Config_type='job_details',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='file_format',@Key_value='csv',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='file_format_options',@Key_value='{"header":"true","multiLine":"false","delimiter":"^"}',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='file_name',@Key_value='GDO1_Product',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='pklist',@Key_value='ClientId,InstanceId,SystemId,CountryCode,MaterialId,XTNMarketCode,XTNDFSystemId,XTNDFReportingUnitId',@Config_type='job_details',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='sftp_file_name',@Key_value='GDO1_Product',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='sftp_path',@Key_value=@SFTP_IN,@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='target_path',@Key_value='O9Outbound/GDO1_Product_Europe',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='outbound_query',@Key_value=@Outbound_query,@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='target_path_ads',@Key_value=@ADS_IN,@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='o9_integration',@Key_value='ads',@Config_type='outbound_configs',@lowercase_value=0
EXEC [ibp_europe].[crud_ibp_Jobs_Cfg] @Job_name='GDO1_Product_Europe',@Market_ref='Benelux',@Key_name='run_on_uc',@Key_value='False',@Config_type='uc_configs',@lowercase_value=0


-- GDO 1 Trigger Creation:
EXEC [ibp_europe].[crud_ibp_triggers]
@Trigger_target_name='GDO1_Product_Bnlx',
@Trigger_type='customevent',
@Updated_by=NULL,
@Updated_date=NULL;

EXEC [ibp_europe].[crud_ibp_jobs_triggers]
@Trigger_name= 'GDO1_Product',
@Job_name='GDO1_Product_Europe',
@Market_ref='Benelux',
@Is_mandatory='F',
@Is_Active='False',
@Updated_by=NULL,
@Updated_date=NULL;

EXEC [ibp_europe].[crud_ibp_jobs_triggers]
@Trigger_name= 'GDO1_Product_Bnlx',
@Job_name='GDO1_Product_Europe',
@Market_ref='Benelux',
@Is_mandatory='F',
@Is_Active='False',
@Updated_by=NULL,
@Updated_date=NULL;

-- Trigger
EXEC [ibp_europe].[crud_ibp_jobs_triggers] @Trigger_name='17_30_UTC',@Job_name='GDO1_Product_Bnlx',@Market_ref='Benelux',@Is_mandatory='T',@Is_Active=@Is_Trigger_Active
