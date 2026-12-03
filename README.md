import os
import sys

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, PROJECT_ROOT)

import argparse
from datetime import datetime, timedelta
from config.duckdb_connection import duckdb_connection
from utils.logger import get_logger
from utils.export_to_oracle import prepare_ctl
from utils.export_to_oracle import run_sqlldr
import importlib.util

# count flow, called after this flow exports its file
# (same folder as this script; change the path if it lives elsewhere)
COUNT_SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "adsl_quota_consum_count.py")


def _load_count_flow():
    if not os.path.exists(COUNT_SCRIPT):
        raise FileNotFoundError(f"Count flow not found: {COUNT_SCRIPT}")
    spec = importlib.util.spec_from_file_location("adsl_quota_consum_count", COUNT_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_count_flow = _load_count_flow()
export_quota_consum_count = _count_flow.export_quota_consum_count


def export_quota_consumption_cases(run_date: str, con=None):

    logger = get_logger(
        flow="quota_consumption_cases",
        log_dir=None,
        run_date=run_date
    )

    try:
        if con is None:
            con = duckdb_connection()

        logger.info("###########################################################")
        logger.info(f"###### quota_consumption_cases for run_date= {run_date} ######")
        logger.info("###########################################################")

        start_time = datetime.now()


        pcrf_dump = f"/RAIDdata/PI/PI_PRJ/exports/pcrf_filtered_{run_date}*"
        pcrf_consumption_dump = f"/RAIDdata/PI/PI_PRJ/exports/pcrf_consum_filtered_{run_date}*"

        con.execute(f"""
            CREATE OR REPLACE TABLE pcrf_src AS
            SELECT RUN_DATE,MSISDN,CUSTOMER_STATUS
            FROM read_csv_auto('{pcrf_dump}', all_varchar=true, ignore_errors=True)
        """)

        con.execute(f"""
            CREATE OR REPLACE TABLE pcrf_consumption_src AS
            SELECT RUN_DATE,MSISDN, SERVICE_NAME , EXPECTED_ORG_QUOTA,EXPECTED_TAX_QUOTA ,QUOTA_SUM
            FROM read_csv_auto('{pcrf_consumption_dump}', all_varchar=true, ignore_errors=True)
        """)

        con.execute(f"""
            CREATE OR REPLACE TABLE quota_consumption_cases AS
            WITH consum AS (
                SELECT TRY_CAST(RUN_DATE AS DATE)            AS run_date,
                       MSISDN                                AS msisdn,
                       SERVICE_NAME                          AS service_name,
                       COALESCE(TRY_CAST(QUOTA_SUM AS DOUBLE),0)         AS quota_sum,
                       COALESCE(TRY_CAST(EXPECTED_ORG_QUOTA AS DOUBLE),0)    AS expected_org_quota,
                       TRY_CAST(EXPECTED_TAX_QUOTA AS DOUBLE) AS expected_tax_quota
                FROM pcrf_consumption_src
                WHERE TRY_CAST(RUN_DATE AS DATE) = CAST(strptime('{run_date}', '%Y%m%d') AS DATE)
            )
            SELECT *
            FROM (
                SELECT DISTINCT
                       consum.run_date,
                       consum.msisdn,
                       consum.service_name,
                       ROUND(consum.quota_sum / 1024 / 1024, 1) AS quota_sum_gb,
                       consum.expected_org_quota,
                       consum.expected_tax_quota,

                       CASE
                            WHEN ROUND(consum.quota_sum / 1024 / 1024, 1) = consum.expected_org_quota
                            THEN 0

                            WHEN ROUND(consum.quota_sum / 1024 / 1024, 1) =
                                 (consum.expected_org_quota + consum.expected_tax_quota)
                                 AND catalogue.pcrf_type LIKE '%PREPAID%'
                                 AND catalogue.prod_type_name = 'Main Bundle'
                            THEN 0

                            WHEN ROUND(consum.quota_sum / 1024 / 1024, 1) <>
                                 (consum.expected_org_quota + consum.expected_tax_quota)
                                 AND catalogue.pcrf_type LIKE '%PREPAID%'
                                 AND catalogue.prod_type_name = 'Main Bundle'
                            THEN ROUND(consum.quota_sum / 1024 / 1024, 1)
                                 - (consum.expected_org_quota + consum.expected_tax_quota)

                            ELSE ROUND(consum.quota_sum / 1024 / 1024, 1)
                                 - consum.expected_org_quota
                       END AS variance,

                       CASE
                            WHEN catalogue.pcrf_type IS NULL THEN 'NA'
                            ELSE catalogue.pcrf_type
                       END AS pcrf_type,

                       CASE
                            WHEN consum.expected_org_quota = 0
                             AND consum.expected_tax_quota = 0
                            THEN 'EXCLUDED'
                            ELSE 'INCLUDED'
                       END AS lookup_inclusion

                FROM consum

                LEFT OUTER JOIN
                (
                    SELECT pcrf_service_name,
                           pcrf_type,
                           prod_type_name
                    FROM PC_DSL
                ) catalogue
                    ON consum.service_name = catalogue.pcrf_service_name

                WHERE consum.msisdn IN
                (
                    SELECT MSISDN
                    FROM pcrf_src
                    WHERE CUSTOMER_STATUS = '1'
                )
            ) t
            WHERE variance <> 0
              AND service_name NOT LIKE '%Thrott%'
              AND service_name NOT LIKE '%Double%'
              AND service_name NOT LIKE '%Gift%'
              AND service_name NOT LIKE '%Promo%'
              AND quota_sum_gb NOT IN (expected_org_quota * 2,
                                       expected_org_quota * 3,
                                       expected_org_quota * 4,
                                       expected_org_quota * 5)
        """)

        count = con.execute("SELECT COUNT(*) FROM quota_consumption_cases").fetchone()[0]
        logger.info(f"Total processed rows: {count}")

        if count == 0:
            raise ValueError(f"quota_consumption_cases produced 0 rows for RUN_DATE= {run_date}; check source files and filters")

        logger.info(f"Exporting quota_consumption_cases_{run_date}.csv ..")
        con.execute(f"""COPY quota_consumption_cases TO '/project/PLATFORM_INTEGRITY/exports/quota_consumption_cases_{run_date}.csv' (HEADER, DELIMITER ',')""")

        logger.info("Inserting into QUOTA_CONSUM_CASES table ..")
        ctl_file = prepare_ctl("quota_consumption_cases", run_date)
        run_sqlldr("quota_consumption_cases", run_date, ctl_file=ctl_file)
        logger.info("Insertion done")

        # count flow AFTER the file is exported (it reads exports/quota_consumption_cases_{run_date}.csv)
        logger.info("Running quota_consum_count flow ..")
        export_quota_consum_count(run_date, con=con)

        end_time = datetime.now()
        logger.info("quota_consumption_cases job finished")
        logger.info(f"quota_consumption_cases total duration: {end_time - start_time}")
    except Exception as e:
        logger.exception(f"quota_consumption_cases failed for run_date= {run_date} | error= {str(e)}")
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", required=True)
    args = parser.parse_args()
    export_quota_consumption_cases(run_date=args.run_date)
















    #!/bin/bash

file_name=/apps/raidprd/raid-prj/scripts/logs/PI_INSERT_QUOTA_CONSUMPTION_MISMATCH.log

$ORACLE_HOME/bin/sqlplus -s > $file_name <<END
RP7VFEPIDAT/RP7VFEPIDAT@RAIDPRD
INSERT INTO RD_T_PCRF_QUOTA_CONSUM_CASES
SELECT * FROM(
SELECT DISTINCT to_date(CONSUM.RUN_DATE,'YYYYMMDD'),
CONSUM.msisdn ,
CONSUM.SERVICE_NAME AS SERVICE_NAME,
ROUND(quota_sum/1024/1024,1) QUOTA_SUM_GB , EXPECTED_ORG_QUOTA , EXPECTED_TAX_QUOTA,
CASE WHEN ROUND(QUOTA_SUM/1024/1024,1) = EXPECTED_ORG_QUOTA
THEN 0
WHEN ROUND(QUOTA_SUM/1024/1024,1) = (EXPECTED_ORG_QUOTA + EXPECTED_TAX_QUOTA) AND PCRF_TYPE like '%PREPAID%' AND PROD_TYPE_NAME = 'Main Bundle'
THEN 0
WHEN ROUND(QUOTA_SUM/1024/1024,1) != (EXPECTED_ORG_QUOTA + EXPECTED_TAX_QUOTA) AND PCRF_TYPE like '%PREPAID%' AND PROD_TYPE_NAME = 'Main Bundle'
THEN (ROUND(QUOTA_SUM/1024/1024,1) - (EXPECTED_ORG_QUOTA+EXPECTED_TAX_QUOTA))
ELSE (ROUND(QUOTA_SUM/1024/1024,1) - (EXPECTED_ORG_QUOTA))
END "VARIANCE",
CASE WHEN PCRF_TYPE IS NULL THEN 'NA' ELSE PCRF_TYPE END AS PCRF_TYPE ,
case when Expected_Org_Quota ='0' and Expected_Tax_Quota='0'  and Expected_Throt_Quota='0' then 'EXCLUDED'
else 'INCLUDED' end as LOOKUP_INCLUSION,
CASE WHEN (SERVICE_NAME = 'Serv_DSL_Double_Quota_Pre'
AND Main_Double_Sum.Main_Double_Quota_Sum < (Main_Double_Sum.Main_Quota_sum*2)) THEN 'Customer Experience'
WHEN (SERVICE_NAME = 'Serv_DSL_Double_Quota_Pre' AND Main_Double_Sum.Main_Double_Quota_Sum > (Main_Double_Sum.Main_Quota_sum*2))
THEN 'Revenue Loss'
ELSE 'NOT Double Quota Case'
END Double_Quota_Cases
FROM RP7VFEPIDAT.PFM_PCRF_STG_CONSUM_FILTERED consum
LEFT OUTER join (SELECT pcrf_service_name, PCRF_TYPE, PROD_TYPE_NAME FROM RP7VFEPIDAT.RD_T_DSL_PRODUCT_CATALOGUE) catalogue
ON consum.service_name = catalogue.PCRF_SERVICE_NAME
FULL outer JOIN (SELECT doub_main.MSISDN AS MSISDN ,doub_main.Main_Double_Quota_Sum , main_only.Main_Quota_sum FROM
(SELECT MSISDN ,round(sum(QUOTA_SUM)/1024/1024,1) AS Main_Double_Quota_Sum , count(*) FROM RP7VFEPIDAT.PFM_PCRF_STG_CONSUM_FILTERED consum
LEFT OUTER JOIN (SELECT DISTINCT pcrf_service_name, PCRF_TYPE, PROD_TYPE_NAME FROM RP7VFEPIDAT.RD_T_DSL_PRODUCT_CATALOGUE) catalogue
ON consum.service_name = catalogue.PCRF_SERVICE_NAME
WHERE (SERVICE_NAME = 'Serv_DSL_Double_Quota_Pre' or prod_type_name ='Main Bundle')
GROUP BY MSISDN
HAVING count(*)=2) doub_main
FULL OUTER JOIN
(SELECT msisdn , service_name , round(QUOTA_SUM/1024/1024,1) AS Main_Quota_sum FROM RP7VFEPIDAT.PFM_PCRF_STG_CONSUM_FILTERED con
JOIN (SELECT DISTINCT pcrf_service_name, PCRF_TYPE, PROD_TYPE_NAME FROM RP7VFEPIDAT.RD_T_DSL_PRODUCT_CATALOGUE) cat
ON con.service_name = cat.PCRF_SERVICE_NAME
WHERE prod_type_name ='Main Bundle') main_only
ON doub_main.msisdn = main_only.msisdn) Main_Double_Sum
ON consum.msisdn =  Main_Double_Sum.MSISDN
WHERE consum.msisdn IN (SELECT msisdn FROM RP7VFEPIDAT.PFM_PCRF_STG_FILTERED WHERE customer_status = 1))
WHERE "VARIANCE" != 0
AND service_name NOT LIKE  '%Thrott%'
AND service_name NOT like '%Double%'
AND service_name NOT LIKE '%Gift%'
AND service_name NOT LIKE '%Promo%'
AND QUOTA_SUM_GB NOT IN (EXPECTED_ORG_QUOTA*2 ,EXPECTED_ORG_QUOTA*3,EXPECTED_ORG_QUOTA*4,EXPECTED_ORG_QUOTA*5) --Repurchase Normal Cases
AND NOT (SERVICE_NAME = 'Serv_DSL_Double_Quota_Pre' AND
msisdn IN (SELECT doub_main.MSISDN FROM
(SELECT MSISDN ,round(sum(QUOTA_SUM)/1024/1024,1) AS tot_q , count(*) FROM RP7VFEPIDAT.PFM_PCRF_STG_CONSUM_FILTERED consum
JOIN (SELECT DISTINCT pcrf_service_name, PCRF_TYPE, PROD_TYPE_NAME FROM RP7VFEPIDAT.RD_T_DSL_PRODUCT_CATALOGUE) catalogue
ON consum.service_name = catalogue.PCRF_SERVICE_NAME
WHERE (SERVICE_NAME = 'Serv_DSL_Double_Quota_Pre' or prod_type_name ='Main Bundle')
GROUP BY MSISDN
HAVING count(*)=2) doub_main
FULL OUTER JOIN
(SELECT msisdn , service_name , round(QUOTA_SUM/1024/1024,1) AS m_qo FROM RP7VFEPIDAT.PFM_PCRF_STG_CONSUM_FILTERED con
JOIN (SELECT DISTINCT pcrf_service_name, PCRF_TYPE, PROD_TYPE_NAME FROM RP7VFEPIDAT.RD_T_DSL_PRODUCT_CATALOGUE) cat
ON con.service_name = cat.PCRF_SERVICE_NAME
WHERE prod_type_name ='Main Bundle') main_only
ON doub_main.msisdn = main_only.msisdn
where doub_main.tot_q = 2* main_only.m_qo));
COMMIT;
exit;
END


-------------------------------------------------------------------------------------------------

#Run PCRF_QUOTA_CONSUM_Count.sh Percentage Script
 cd /apps/raidprd/raid-prj/scripts
   ./PCRF_QUOTA_CONSUM_Count.sh $1

if [ $? -ne 0 ]; then
    echo "PCRF_QUOTA_CONSUM_Count.sh failed"
    exit 1
fi

exit 0
[raidprd@DCHQRAIDAPP02-N exports]$ cd /apps/raidprd/raid-prj/scripts
[raidprd@DCHQRAIDAPP02-N scripts]$ cat PCRF_QUOTA_CONSUM_Count.sh
#!/bin/bash

file_name=/apps/raidprd/raid-prj/scripts/logs/PCRF_QUOTA_CONSUM_Count.log

$ORACLE_HOME/bin/sqlplus -s > $file_name <<END
RP7VFEPIDAT/RP7VFEPIDAT@RAIDPRD
INSERT INTO RP7VFEPIDAT.PCRF_QUOTA_CONSUM_Count
WITH PCRF_Total_Base AS
(
    SELECT run_date, COUNT(DISTINCT MSISDN) AS PCRF_Total_Base
    FROM RP7VFEPIDAT.PFM_PCRF_FILTERED
    WHERE run_date = TO_DATE($1, 'YYYYMMDD')
    GROUP BY run_date
),
QUOTA_CONSUM AS
(
    SELECT RUN_DATE,
           CASE
               WHEN PCRF_TYPE IN ('PREPAID', 'PREPAID-POSTPAID')
                   THEN 'PREPAID'
               ELSE PCRF_TYPE
           END AS PCRF_TYPE_GROUP,
           COUNT(DISTINCT MSISDN) AS QUOTA_CONSUM_COUNT
    FROM RP7VFEPIDAT.RD_T_PCRF_QUOTA_CONSUM_CASES
    WHERE run_date = TO_DATE($1, 'YYYYMMDD')
    GROUP BY RUN_DATE,
             CASE
                 WHEN PCRF_TYPE IN ('PREPAID', 'PREPAID-POSTPAID')
                     THEN 'PREPAID'
                 ELSE PCRF_TYPE
             END
)
SELECT
    B.RUN_DATE,
    SUM(Q.QUOTA_CONSUM_COUNT) AS QUOTA_CONSUM_COUNT,
    B.PCRF_TOTAL_BASE,
    (B.PCRF_TOTAL_BASE - SUM(Q.QUOTA_CONSUM_COUNT)) AS VARIANCE,
    ROUND((SUM(Q.QUOTA_CONSUM_COUNT) / B.PCRF_TOTAL_BASE) * 100, 3) AS PERCENTAGE,
    Q.PCRF_TYPE_GROUP AS PCRF_TYPE
FROM PCRF_Total_Base B
JOIN QUOTA_CONSUM Q
    ON B.RUN_DATE = Q.RUN_DATE
GROUP BY
    B.RUN_DATE,
    B.PCRF_TOTAL_BASE,
    Q.PCRF_TYPE_GROUP
ORDER BY Q.PCRF_TYPE_GROUP;

COMMIT;
EXIT;
