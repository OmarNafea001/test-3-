<RuleBlock>
	<RuleBlock _comment="Trim reader variables">
		<Iif>
			<Not>
				<Or>
					<IsEmpty field="MSISDN"/>
					<Equals constant="" ignorecase="false" target="MSISDN"/>
				</Or>
			</Not>
			<Trim append="False" ignorecase="False" source="MSISDN" target="MSISDN"/>
			<Assign constant="" rulekey="Assign" target="MSISDN"/>
		</Iif>
		<Iif>
			<Not>
				<Or>
					<IsEmpty field="BILL_CYCLE"/>
					<Equals constant="" ignorecase="false" target="BILL_CYCLE"/>
				</Or>
			</Not>
			<Trim append="False" ignorecase="False" source="BILL_CYCLE" target="BILL_CYCLE"/>
			<Assign constant="" rulekey="Assign" target="BILL_CYCLE"/>
		</Iif>
		<Iif>
			<Not>
				<Or>
					<IsEmpty field="SERVICE_NAME"/>
					<Equals constant="" ignorecase="false" target="SERVICE_NAME"/>
				</Or>
			</Not>
			<Trim append="False" ignorecase="False" source="SERVICE_NAME" target="SERVICE_NAME"/>
			<Assign constant="" rulekey="Assign" target="SERVICE_NAME"/>
		</Iif>
		<Iif>
			<Not>
				<Or>
					<IsEmpty field="SVCPKG_NAME"/>
					<Equals constant="" ignorecase="false" target="SVCPKG_NAME"/>
				</Or>
			</Not>
			<Trim append="False" ignorecase="False" source="SVCPKG_NAME" target="SVCPKG_NAME"/>
			<Assign constant="" rulekey="Assign" target="SVCPKG_NAME"/>
		</Iif>
		<Iif>
			<Not>
				<Or>
					<IsEmpty field="VALID_DATE"/>
					<Equals constant="" ignorecase="false" target="VALID_DATE"/>
				</Or>
			</Not>
			<Trim append="False" ignorecase="False" source="VALID_DATE" target="VALID_DATE"/>
			<Assign constant="" rulekey="Assign" target="VALID_DATE"/>
		</Iif>
		<Iif>
			<Not>
				<Or>
					<IsEmpty field="QUOTA_STATUS"/>
					<Equals constant="" ignorecase="false" target="QUOTA_STATUS"/>
				</Or>
			</Not>
			<Trim append="False" ignorecase="False" source="QUOTA_STATUS" target="QUOTA_STATUS"/>
			<Assign constant="" rulekey="Assign" target="QUOTA_STATUS"/>
		</Iif>
		<Iif>
			<Not>
				<Or>
					<IsEmpty field="EXPIRY_DATE"/>
					<Equals constant="" ignorecase="false" target="EXPIRY_DATE"/>
				</Or>
			</Not>
			<Trim append="False" ignorecase="False" source="EXPIRY_DATE" target="EXPIRY_DATE"/>
			<Assign constant="" rulekey="Assign" target="EXPIRY_DATE"/>
		</Iif>
		<Iif>
			<Not>
				<Or>
					<IsEmpty field="THROT"/>
					<Equals constant="" ignorecase="false" target="THROT"/>
				</Or>
			</Not>
			<Trim append="False" ignorecase="False" source="THROT" target="THROT"/>
			<Assign constant="" rulekey="Assign" target="THROT"/>
		</Iif>
		<Iif>
			<Not>
				<Or>
					<IsEmpty field="CUSTOMER_STATUS"/>
					<Equals constant="" ignorecase="false" target="CUSTOMER_STATUS"/>
				</Or>
			</Not>
			<Trim append="False" ignorecase="False" source="CUSTOMER_STATUS" target="CUSTOMER_STATUS"/>
			<Assign constant="" rulekey="Assign" target="CUSTOMER_STATUS"/>
		</Iif>
	</RuleBlock>
	<RightTrim append="False" char="`" ignorecase="True" source="MSISDN" target="MSISDN"/>
	<RightTrim append="False" char="-" ignorecase="True" source="MSISDN" target="MSISDN"/>
	<RightTrim append="False" char="?" ignorecase="True" source="MSISDN" target="MSISDN"/>
	<Length source="MSISDN" target="LEN_MSISDN"/>
	<SubString from="1" length="4" source="MSISDN" target="MSISDN_FFN"/>
	<Assign append="False" constant="2010" target="mMSISDN_VFE"/>
	<Assign append="False" constant="2011" target="mMSISDN_ETS"/>
	<Assign append="False" constant="2012" target="mMSISDN_MNIL"/>
	<Iif>
		<And>
			<RegExpPart field="MSISDN" pattern="^[0-9]+.$"/>
			<Not>
				<RegExpPart field="MSISDN" pattern=".*[aA-zZ].*"/>
			</Not>
			<Not>
				<RegExpPart field="MSISDN" pattern=".*`.*"/>
			</Not>
			<Not>
				<RegExpPart field="MSISDN" pattern=".*\..*"/>
			</Not>
			<Not>
				<RegExpPart field="MSISDN" pattern=".* .*"/>
			</Not>
			<Not>
				<RegExpPart field="MSISDN" pattern=".*Â.*"/>
			</Not>
			<Not>
				<Equals constant="" ignorecase="True" target="MSISDN"/>
			</Not>
			<Not>
				<Or>
					<Equals ignorecase="True" source="mMSISDN_VFE" target="MSISDN_FFN"/>
					<Equals ignorecase="True" source="mMSISDN_ETS" target="MSISDN_FFN"/>
					<Equals ignorecase="True" source="mMSISDN_MNIL" target="MSISDN_FFN"/>
				</Or>
			</Not>
		</And>
		<SetOutput output="1"/>
		<SetOutput output="2"/>
	</Iif>
	<Iif>
		<Not>
			<Or>
				<Equals constant="1" ignorecase="True" target="CUSTOMER_STATUS"/>
				<Equals constant="65" ignorecase="True" target="CUSTOMER_STATUS"/>
				<Equals constant="66" ignorecase="True" target="CUSTOMER_STATUS"/>
			</Or>
		</Not>
		<SetOutput output="2"/>
	</Iif>
</RuleBlock>


<RuleBlock>
	<Assign constant="2" rulekey="Assign" target="AUX_MSISDN"/>
	<Assign append="TRUE" source="MSISDN" target="AUX_MSISDN"/>
	<Case>
		<Equals constant="1" ignorecase="True" target="CUSTOMER_STATUS"/>
		<Assign append="FALSE" constant="1" target="AUX_CUSTOMER_STATUS"/>
		<Equals constant="65" ignorecase="True" target="CUSTOMER_STATUS"/>
		<Assign append="False" constant="2" target="AUX_CUSTOMER_STATUS"/>
		<Equals constant="66" ignorecase="True" target="CUSTOMER_STATUS"/>
		<Assign append="False" constant="3" target="AUX_CUSTOMER_STATUS"/>
	</Case>
	<RuleBlock _comment="RUN_DATE">
		<Assign append="False" constant="20200101" rulekey="Assign" target="RUN_DATE"/>
		<SubString append="False" from="9" length="8" source="FILENAME" target="RUN_DATE"/>
	</RuleBlock>
</RuleBlock>



#!/bin/bash
export GLOBAL_DB_ORACLE_SERVICE=RAIDDB
$ORACLE_HOME/bin/sqlplus -s <<END
$1/$2@$GLOBAL_DB_ORACLE_SERVICE


DROP TABLE pi_pcrf_tmp_ranking;

DROP TABLE pi_pcrf_tmp_ranking_dups;

DROP TABLE pi_pcrf_stg_temp;


insert into pfm_pcrf
SELECT DISTINCT pcrf_stg.MSISDN, BILL_CYCLE, SERVICE_NAME, SVCPKG_NAME, VALID_DATE, EXPIRY_DATE, QUOTA_STATUS, RUN_DATE, CUSTOMER_STATUS,
THROT_FLAG,
PROD_TYPE_NAME FROM RP7VFEPIDAT.PFM_PCRF_STG pcrf_stg
left OUTER JOIN (SELECT DISTINCT PCRF_SERVICE_NAME,PROD_TYPE_NAME  FROM RP7VFEPIDAT.RD_T_DSL_PRODUCT_CATALOGUE WHERE PROD_TYPE_NAME != 'DSL Status'
UNION
SELECT DISTINCT TM_LK.PCRF_SERVICE_NAME , 'Main Bundle' PROD_TYPE_NAME FROM RP7VFEPIDAT.RD_LK_TMCODE_VS_SERVICE_NAME TM_LK) OS
ON SERVICE_NAME = OS.PCRF_SERVICE_NAME;
commit;

CREATE TABLE pi_pcrf_stg_temp AS
SELECT DISTINCT pcrf_stg.MSISDN, BILL_CYCLE, SERVICE_NAME, SVCPKG_NAME, VALID_DATE, EXPIRY_DATE, QUOTA_STATUS, RUN_DATE, CUSTOMER_STATUS,
THROT_FLAG,
PROD_TYPE_NAME FROM RP7VFEPIDAT.PFM_PCRF_STG pcrf_stg
left OUTER JOIN (SELECT DISTINCT PCRF_SERVICE_NAME,PROD_TYPE_NAME  FROM RP7VFEPIDAT.RD_T_DSL_PRODUCT_CATALOGUE WHERE PROD_TYPE_NAME != 'DSL Status'
UNION
SELECT DISTINCT TM_LK.PCRF_SERVICE_NAME , 'Main Bundle' PROD_TYPE_NAME FROM RP7VFEPIDAT.RD_LK_TMCODE_VS_SERVICE_NAME TM_LK) OS
ON SERVICE_NAME = OS.PCRF_SERVICE_NAME;
COMMIT;

CREATE TABLE pi_pcrf_tmp_ranking_dups AS
SELECT *
FROM pi_pcrf_stg_temp
WHERE msisdn IN
  (SELECT msisdn FROM pi_pcrf_stg_temp WHERE service_name NOT LIKE '%Addon%' AND service_name NOT LIKE '%ADN%' GROUP BY msisdn HAVING COUNT(1) > 1
  );

CREATE TABLE pi_pcrf_tmp_ranking AS
SELECT MSISDN,
  BILL_CYCLE,
  SERVICE_NAME,
  SVCPKG_NAME,
  VALID_DATE,
  EXPIRY_DATE,
  QUOTA_STATUS,
  CUSTOMER_STATUS,
  RUN_DATE, THROT_FLAG,PROD_TYPE_NAME,
  RN
FROM
(SELECT MSISDN,
    BILL_CYCLE,
    SERVICE_NAME,
    SVCPKG_NAME,
    VALID_DATE,
    EXPIRY_DATE,
    QUOTA_STATUS,
    CUSTOMER_STATUS,
    RUN_DATE, THROT_FLAG,
    PROD_TYPE_NAME,
        RANK() OVER(PARTITION BY MSISDN, PROD_TYPE_NAME ORDER BY NVL(EXPIRY_DATE, 0) DESC, rownum asc) AS RN
        FROM (pi_pcrf_tmp_ranking_dups) WHERE service_name NOT LIKE '%Addon%' AND service_name NOT LIKE '%ADN%' AND service_name NOT LIKE '%Throttling%'
                ) where RN = 1
        AND (SERVICE_NAME NOT LIKE '%ADSL_OnHold%')
        AND (SERVICE_NAME NOT LIKE '%Serv_ADSL_Micro_Th%');

DELETE
FROM pi_pcrf_stg_temp
WHERE msisdn IN
  (SELECT msisdn FROM pi_pcrf_tmp_ranking
  ) AND service_name NOT LIKE '%Addon%' AND service_name NOT LIKE '%ADN%' ;
COMMIT;


INSERT
INTO pi_pcrf_stg_temp
  (
    MSISDN,
    BILL_CYCLE,
    SERVICE_NAME,
    SVCPKG_NAME,
    VALID_DATE,
    EXPIRY_DATE,
    QUOTA_STATUS,
    CUSTOMER_STATUS,
    RUN_DATE,
    PROD_TYPE_NAME
  )
SELECT MSISDN,
  BILL_CYCLE,
  SERVICE_NAME,
  SVCPKG_NAME,
  VALID_DATE,
  EXPIRY_DATE,
  QUOTA_STATUS,
  CUSTOMER_STATUS,
  RUN_DATE, PROD_TYPE_NAME
FROM pi_pcrf_tmp_ranking ;
COMMIT;


TRUNCATE TABLE pfm_pcrf_stg_FILTERED;

INSERT
INTO pfm_pcrf_STG_FILTERED
  (
    MSISDN,
    BILL_CYCLE,
    SERVICE_NAME,
    SVCPKG_NAME,
    VALID_DATE,
    EXPIRY_DATE,
    QUOTA_STATUS,
    CUSTOMER_STATUS,
    RUN_DATE, THROT_FLAG,PACKAGE_type
  )
SELECT MSISDN,
  BILL_CYCLE,
  SERVICE_NAME,
  SVCPKG_NAME,
  VALID_DATE,
  EXPIRY_DATE,
  QUOTA_STATUS,
  CUSTOMER_STATUS,
  RUN_DATE, THROT_FLAG, PROD_TYPE_NAME
FROM pi_pcrf_stg_temp ;
COMMIT;

INSERT
INTO pfm_pcrf_FILTERED
  (
    MSISDN,
    BILL_CYCLE,
    SERVICE_NAME,
    SVCPKG_NAME,
    VALID_DATE,
    EXPIRY_DATE,
    QUOTA_STATUS,
    CUSTOMER_STATUS,
    RUN_DATE, THROT_FLAG,PACKAGE_type
  )
SELECT MSISDN,
  BILL_CYCLE,
  SERVICE_NAME,
  SVCPKG_NAME,
  VALID_DATE,
  EXPIRY_DATE,
  QUOTA_STATUS,
  CUSTOMER_STATUS,
  to_date(RUN_DATE, 'YYYYMMDD'), THROT_FLAG,PACKAGE_type
FROM PFM_PCRF_STG_FILTERED;
COMMIT;


exec dbms_stats.gather_table_stats(ownname=>'RP7VFEPIDAT', tabname=>'pfm_pcrf_stg_filtered', estimate_percent => 15, degree => 4, cascade => true, method_opt => 'FOR ALL COLUMNS SIZE AUTO');

EXIT;


the above is the production which is the shared samples were exists normally what is the different any why it is nt exist from the script i shared

