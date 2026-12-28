#!/bin/bash

file_name=/apps/raidprd/raid-prj/scripts/logs/PCRF_QUOTA_CONSUM_Count.log

$ORACLE_HOME/bin/sqlplus -s > $file_name <<END
RP7VFEPIDAT/RP7VFEPIDAT@RAIDDB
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


this is main script for count which result this :

PCRF_TOTAL_BASE Vs QUOTA CONSUM
Filters
Run_Date
1
PCRF_Total_Base
Quota_Consum_Count
Variance
Percentage
PCRF_QUOTA_CONSUM_Count_PCRF_TYPE
2026-12-2714824217214823490.005NA
2026-12-271482421259214798290.175POSTPAID
2026-12-27148242174114816800.05PREPAID
2026-12-2614823047214822320.005NA
2026-12-26148230475014815540.051PREPAID
2026-12-261482304258214797220.174POSTPAID
2026-12-25148261475514818590.051PREPAID
2026-12-2514826147214825420.005NA
2026-12-251482614256914800450.173POSTPAID
2026-12-241482215258814796270.175POSTPAID
2026-12-24148221574814814670.05PREPAID
2026-12-2414822157614821390.005NA




i want this to : give me the count also i want to create 2 files for pre and post count and add table part for both: 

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

#POSTPAID
        con.execute("""
            CREATE OR REPLACE TABLE postpaid_quota_consumption_cases AS
            SELECT TRY_CAST(RUN_DATE AS DATE)            AS RUN_DATE,
                   MSISDN,
                   SERVICE_NAME,
                   TRY_CAST(QUOTA_SUM_GB AS DOUBLE)       AS QUOTA_SUM_GB,
                   TRY_CAST(EXPECTED_ORG_QUOTA AS DOUBLE) AS EXPECTED_ORG_QUOTA,
                   TRY_CAST(EXPECTED_TAX_QUOTA AS DOUBLE) AS EXPECTED_TAX_QUOTA,
                   TRY_CAST(VARIANCE AS DOUBLE)           AS VARIANCE,
                   PCRF_TYPE,
                   LOOKUP_INCLUSION
            FROM quota_consumption_cases
            WHERE PCRF_TYPE = 'POSTPAID'
        """)

        count = con.execute("SELECT COUNT(*) FROM postpaid_quota_consumption_cases").fetchone()[0]
        logger.info(f"Total processed rows: {count}")

        if count == 0:
            raise ValueError(f"postpaid_quota_consumption_cases produced 0 rows for RUN_DATE= {run_date}; check source files and filters")

        logger.info(f"Exporting postpaid_quota_consumption_cases_{run_date}.csv ..")
        con.execute(f"""COPY postpaid_quota_consumption_cases TO '/project/PLATFORM_INTEGRITY/exports/postpaid_quota_consumption_cases_{run_date}.csv' (HEADER, DELIMITER ',')""")


#PREPAID
        con.execute("""
            CREATE OR REPLACE TABLE prepaid_quota_consumption_cases AS
            SELECT TRY_CAST(RUN_DATE AS DATE)            AS RUN_DATE,
                   MSISDN,
                   SERVICE_NAME,
                   TRY_CAST(QUOTA_SUM_GB AS DOUBLE)       AS QUOTA_SUM_GB,
                   TRY_CAST(EXPECTED_ORG_QUOTA AS DOUBLE) AS EXPECTED_ORG_QUOTA,
                   TRY_CAST(EXPECTED_TAX_QUOTA AS DOUBLE) AS EXPECTED_TAX_QUOTA,
                   TRY_CAST(VARIANCE AS DOUBLE)           AS VARIANCE,
                   PCRF_TYPE,
                   LOOKUP_INCLUSION
            FROM quota_consumption_cases
            WHERE PCRF_TYPE IN ('PREPAID', 'PREPAID-POSTPAID')
        """)

        count = con.execute("SELECT COUNT(*) FROM prepaid_quota_consumption_cases").fetchone()[0]
        logger.info(f"Total processed rows: {count}")

        if count == 0:
            raise ValueError(f"prepaid_quota_consumption_cases produced 0 rows for RUN_DATE= {run_date}; check source files and filters")

        logger.info(f"Exporting prepaid_quota_consumption_cases_{run_date}.csv ..")
        con.execute(f"""COPY prepaid_quota_consumption_cases TO '/project/PLATFORM_INTEGRITY/exports/prepaid_quota_consumption_cases_{run_date}.csv' (HEADER, DELIMITER ',')""")


#COUNT
        con.execute("""
            CREATE OR REPLACE TABLE quota_consum_count AS
            WITH PCRF_Total_Base AS
            (
                SELECT TRY_CAST(RUN_DATE AS DATE) AS RUN_DATE,
                       COUNT(DISTINCT MSISDN)     AS PCRF_TOTAL_BASE
                FROM pcrf_src
                GROUP BY 1
            ),
            QUOTA_CONSUM AS
            (
                SELECT TRY_CAST(RUN_DATE AS DATE) AS RUN_DATE,
                       CASE
                           WHEN PCRF_TYPE IN ('PREPAID', 'PREPAID-POSTPAID')
                               THEN 'PREPAID'
                           ELSE PCRF_TYPE
                       END AS PCRF_TYPE_GROUP,
                       COUNT(MSISDN) AS QUOTA_CONSUM_COUNT
                FROM quota_consumption_cases
                GROUP BY 1, 2
            )
            SELECT
                B.RUN_DATE,
                SUM(Q.QUOTA_CONSUM_COUNT)                                              AS QUOTA_CONSUM_COUNT,
                B.PCRF_TOTAL_BASE,
                (B.PCRF_TOTAL_BASE - SUM(Q.QUOTA_CONSUM_COUNT))                        AS VARIANCE,
                ROUND((SUM(Q.QUOTA_CONSUM_COUNT) / NULLIF(B.PCRF_TOTAL_BASE, 0)) * 100, 3) AS PERCENTAGE,
                Q.PCRF_TYPE_GROUP                                                      AS PCRF_TYPE
            FROM PCRF_Total_Base B
            JOIN QUOTA_CONSUM Q
                ON B.RUN_DATE = Q.RUN_DATE
            GROUP BY
                B.RUN_DATE,
                B.PCRF_TOTAL_BASE,
                Q.PCRF_TYPE_GROUP
        """)

        count = con.execute("SELECT COUNT(*) FROM quota_consum_count").fetchone()[0]
        logger.info(f"Total processed rows: {count}")

        if count == 0:
            raise ValueError(f"quota_consum_count produced 0 rows for RUN_DATE= {run_date}; check source files and filters")

        logger.info(f"Exporting quota_consum_count_{run_date}.csv ..")
        con.execute(f"""
            COPY (SELECT * FROM quota_consum_count ORDER BY PCRF_TYPE)
            TO '/project/PLATFORM_INTEGRITY/exports/quota_consum_count_{run_date}.csv' (HEADER, DELIMITER ',')
        """)



        logger.info("Inserting into QUOTA_CONSUM_CASES table ..")
        ctl_file = prepare_ctl("quota_consumption_cases", run_date)
        run_sqlldr("quota_consumption_cases", run_date, ctl_file=ctl_file)
        logger.info("Insertion done")

        logger.info("Inserting into POSTPAID_QUOTA_CONSUM_CASES table ..")
        ctl_file = prepare_ctl("postpaid_quota_consumption_cases", run_date)
        run_sqlldr("postpaid_quota_consumption_cases", run_date, ctl_file=ctl_file)
        logger.info("Insertion done")

        logger.info("Inserting into PREPAID_QUOTA_CONSUM_CASES table ..")
        ctl_file = prepare_ctl("prepaid_quota_consumption_cases", run_date)
        run_sqlldr("prepaid_quota_consumption_cases", run_date, ctl_file=ctl_file)
        logger.info("Insertion done")

        logger.info("Inserting into QUOTA_CONSUM_COUNT table ..")
        ctl_file = prepare_ctl("quota_consum_count", run_date)
        run_sqlldr("quota_consum_count", run_date, ctl_file=ctl_file)
        logger.info("Insertion done")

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
