import os
import sys

PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..")
)
sys.path.insert(0, PROJECT_ROOT)

import duckdb
import argparse
from datetime import datetime

from config.duckdb_connection import duckdb_connection
from utils.logger import get_logger
from utils.send_mail import send_mail


def load_pcrf(run_date: str, con=None):

    logger = get_logger(
        flow="pcrf",
        log_dir=None,
        run_date=run_date
    )

    try:

        if con is None:
            con = duckdb_connection()

        start_time = datetime.now()

        logger.info("#################################################")
        logger.info(f"###### PCRF started for run_date= {run_date} ######")
        logger.info("#################################################")

        run_date_formatted = (
            f"{run_date[:4]}-{run_date[4:6]}-{run_date[6:]}"
        )

        pcrf_raw_path = (
            f"/project/PLATFORM_INTEGRITY/exports/pcrf_raw_{run_date}.csv"
        )

        pcrf_filtered_path = (
            f"/project/PLATFORM_INTEGRITY/exports/pcrf_filtered_{run_date}.csv"
        )

        file_path = (
            f"/RAIDdata/PI/PCRF/raw/DWH1Dump{run_date}_1.txt.gz"
        )

        #################################################################
        # STEP 1: LOAD RAW PCRF DATA
        # Equivalent to:
        # INSERT INTO PFM_PCRF ...
        #################################################################
        logger.info("Creating pcrf_raw")
        con.execute(f"""
        CREATE OR REPLACE TABLE pcrf AS
        SELECT DISTINCT
                TRY_CAST('2' || column0 AS VARCHAR) AS MSISDN,
                TRY_CAST(column2 AS VARCHAR) AS BILLCYCLE,
                TRY_CAST(column3 AS VARCHAR) AS SERVICE_NAME,
                TRY_CAST(column4 AS VARCHAR) AS SVC_PKG_NAME,
                CASE
                    WHEN NULLIF(TRIM(CAST(column5 AS VARCHAR)), '') IS NULL
                        THEN NULL
                    ELSE STRPTIME(
                        TRIM(CAST(column5 AS VARCHAR)),
                        '%Y%m%d%H%M%S'
                    )
                END AS VALID_DATE,
                CASE
                    WHEN NULLIF(TRIM(CAST(column6 AS VARCHAR)), '') IS NULL
                        THEN NULL
                    ELSE STRPTIME(
                        TRIM(CAST(column6 AS VARCHAR)),
                        '%Y%m%d%H%M%S'
                    )
                END AS EXPIRY_DATE,
                NULL AS QUOTA_STATUS,
                CASE
                    WHEN TRY_CAST(column7 AS VARCHAR) = '1' THEN '1'
                    WHEN TRY_CAST(column7 AS VARCHAR) = '65' THEN '2'
                    WHEN TRY_CAST(column7 AS VARCHAR) = '66' THEN '3'
                    ELSE TRY_CAST(column7 AS VARCHAR)
                END AS CUSTOMER_STATUS,
                TRY_CAST(column8 AS VARCHAR) AS THROT,
                CAST('{run_date_formatted}' AS DATE) AS RUN_DATE
            FROM read_csv_auto(
                '{file_path}',
                ignore_errors = true,
                delim = ','
            )
        
        """)

        logger.info("Creating pcrf_base")

        con.execute(f"""
        CREATE OR REPLACE TABLE pcrf_base AS

        WITH src AS
        (
            SELECT DISTINCT

                TRY_CAST('2' || column0 AS VARCHAR) AS MSISDN,

                TRY_CAST(column2 AS VARCHAR) AS BILLCYCLE,

                TRY_CAST(column3 AS VARCHAR) AS SERVICE_NAME,

                TRY_CAST(column4 AS VARCHAR) AS SVC_PKG_NAME,

                CASE
                    WHEN NULLIF(TRIM(CAST(column5 AS VARCHAR)), '') IS NULL
                        THEN NULL
                    ELSE STRPTIME(
                        TRIM(CAST(column5 AS VARCHAR)),
                        '%Y%m%d%H%M%S'
                    )
                END AS VALID_DATE,

                CASE
                    WHEN NULLIF(TRIM(CAST(column6 AS VARCHAR)), '') IS NULL
                        THEN NULL
                    ELSE STRPTIME(
                        TRIM(CAST(column6 AS VARCHAR)),
                        '%Y%m%d%H%M%S'
                    )
                END AS EXPIRY_DATE,

                NULL AS QUOTA_STATUS,

                CASE
                    WHEN TRY_CAST(column7 AS VARCHAR) = '1' THEN '1'
                    WHEN TRY_CAST(column7 AS VARCHAR) = '65' THEN '2'
                    WHEN TRY_CAST(column7 AS VARCHAR) = '66' THEN '3'
                    ELSE TRY_CAST(column7 AS VARCHAR)
                END AS CUSTOMER_STATUS,

                TRY_CAST(column8 AS VARCHAR) AS THROT,

                LKP.PROD_TYPE_NAME AS PACKAGE_TYPE,

                CAST('{run_date_formatted}' AS DATE) AS RUN_DATE

            FROM read_csv_auto(
                '{file_path}',
                ignore_errors = true,
                delim = ','
            )
            LEFT JOIN
            (
                SELECT DISTINCT
                    PCRF_SERVICE_NAME,
                    PROD_TYPE_NAME
                FROM PC_DSL
                WHERE PROD_TYPE_NAME != 'DSL Status'

                UNION

                SELECT DISTINCT
                    PCRF_SERVICE_NAME,
                    'Main Bundle' AS PROD_TYPE_NAME
                FROM LK_TMCODE_VS_SERVICE_NAME
            ) LKP
                ON TRY_CAST(column3 AS VARCHAR) = LKP.PCRF_SERVICE_NAME
        )

        SELECT
            *,
            ROW_NUMBER() OVER () AS file_seq
        FROM src
        WHERE PACKAGE_TYPE = 'Main Bundle'
        """)

        #################################################################
        # STEP 2: DUPLICATE MSISDNS
        # Equivalent to PI_PCRF_TMP_RANKING_DUPS
        #################################################################

        logger.info("Creating pcrf_dups")

        con.execute("""
        CREATE OR REPLACE TABLE pcrf_dups AS
        SELECT *
        FROM pcrf_base
        WHERE msisdn IN
        (
            SELECT msisdn
            FROM pcrf_base
            WHERE UPPER(service_name) NOT LIKE '%ADDON%'
              AND UPPER(service_name) NOT LIKE '%ADN%'
            GROUP BY msisdn
            HAVING COUNT(*) > 1
        )
        """)

        #################################################################
        # STEP 3: RANK DUPLICATES
        # Oracle:
        #
        # RANK() OVER (
        #   PARTITION BY MSISDN, PROD_TYPE_NAME
        #   ORDER BY NVL(EXPIRY_DATE,0) DESC, ROWNUM ASC
        # )
        #
        # DuckDB equivalent:
        # ROW_NUMBER + file_seq
        #################################################################

        logger.info("Creating pcrf_ranked_dups")

        con.execute("""
        CREATE OR REPLACE TABLE pcrf_ranked_dups AS

        SELECT *
        FROM
        (
            SELECT
                MSISDN,
                BILLCYCLE,
                SERVICE_NAME,
                SVC_PKG_NAME,
                VALID_DATE,
                EXPIRY_DATE,
                QUOTA_STATUS,
                CUSTOMER_STATUS,
                RUN_DATE,
                THROT,
                PACKAGE_TYPE,
                file_seq,

                ROW_NUMBER() OVER
                (
                    PARTITION BY
                        MSISDN,
                        PACKAGE_TYPE
                    ORDER BY
                        EXPIRY_DATE DESC NULLS LAST,
                        file_seq ASC
                ) AS RN

            FROM pcrf_dups

            WHERE UPPER(service_name) NOT LIKE '%ADDON%'
              AND UPPER(service_name) NOT LIKE '%ADN%'
              AND UPPER(service_name) NOT LIKE '%THROTTLING%'
        )
        WHERE RN = 1
          AND UPPER(SERVICE_NAME) NOT LIKE '%ADSL_ONHOLD%'
          AND UPPER(SERVICE_NAME) NOT LIKE '%SERV_ADSL_MICRO_TH%'
        """)


        #################################################################
        # STEP 4: REMOVE OLD DUPLICATE RECORDS
        #
        # Oracle:
        #
        # DELETE FROM pi_pcrf_stg_temp
        # WHERE msisdn IN (
        #   SELECT msisdn
        #   FROM pi_pcrf_tmp_ranking
        # )
        # AND service_name NOT LIKE '%Addon%'
        # AND service_name NOT LIKE '%ADN%'
        #################################################################

        logger.info("Creating pcrf_filtered_temp")

        con.execute("""
        CREATE OR REPLACE TABLE pcrf_filtered_temp AS

        SELECT *
        FROM pcrf_base

        WHERE NOT
        (
            msisdn IN
            (
                SELECT DISTINCT msisdn
                FROM pcrf_ranked_dups
            )
            AND UPPER(service_name) NOT LIKE '%ADDON%'
            AND UPPER(service_name) NOT LIKE '%ADN%'
        )
        """)

        #################################################################
        # STEP 5: INSERT WINNING RECORDS BACK
        #
        # Oracle:
        # INSERT INTO pi_pcrf_stg_temp
        # SELECT ...
        # FROM pi_pcrf_tmp_ranking
        #################################################################

        logger.info("Creating pcrf_filtered")

        con.execute("""
        CREATE OR REPLACE TABLE pcrf_filtered AS

        SELECT
            CAST(MSISDN AS VARCHAR) AS MSISDN,
            BILLCYCLE,
            SERVICE_NAME,
            SVC_PKG_NAME,
            VALID_DATE,
            EXPIRY_DATE,
            QUOTA_STATUS,
            CUSTOMER_STATUS,
            THROT,
            PACKAGE_TYPE,
            RUN_DATE
        FROM pcrf_filtered_temp

        UNION ALL

        SELECT
            MSISDN,
            BILLCYCLE,
            SERVICE_NAME,
            SVC_PKG_NAME,
            VALID_DATE,
            EXPIRY_DATE,
            QUOTA_STATUS,
            CUSTOMER_STATUS,
            THROT,
            PACKAGE_TYPE,
            RUN_DATE
        FROM pcrf_ranked_dups
        """)

        #################################################################
        # FINAL COUNT
        #################################################################

        count = con.execute("""
            SELECT COUNT(*)
            FROM pcrf_filtered
        """).fetchone()[0]

        logger.info(f"Total processed rows: {count}")

        if count == 0:
            raise Exception("No PCRF records found")

        #################################################################
        # EXPORT RAW
        #################################################################

        logger.info("Exporting raw PCRF")

        con.execute(f"""
        COPY pcrf
        TO '{pcrf_raw_path}'
        (
            DELIMITER ',',
            HEADER TRUE,
            QUOTE '"',
            ESCAPE '"'
        )
        """)

        #################################################################
        # EXPORT FILTERED
        #################################################################

        logger.info("Exporting filtered PCRF")

        con.execute(f"""
        COPY pcrf_filtered
        TO '{pcrf_filtered_path}'
        (
            DELIMITER ',',
            HEADER TRUE,
            QUOTE '"',
            ESCAPE '"'
        )
        """)

        end_time = datetime.now()

        logger.info("PCRF finished successfully")
        logger.info(f"Total duration: {end_time - start_time}")

        return (
            con.table("pcrf"),
            con.table("pcrf_filtered")
        )

    except Exception as e:

        logger.exception(
            f"PCRF failed for run_date= {run_date} | error= {str(e)}"
        )

        raise


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--run_date",
        required=True
    )

    args = parser.parse_args()

    load_pcrf(run_date=args.run_date)














    based on the above script 
    why the following samples not showing in pcrf_filtered  

    2026-12-27 00:00:00.000	20255559880	Serv_Ent_DSL_ADN_50G	50	0	0	50	NA	EXCLUDED	NOT Double Quota Case
2026-12-27 00:00:00.000	20255559880	Serv_Ent_DSL_ADN_5G	5	0	0	5	NA	EXCLUDED	NOT Double Quota Case
2026-12-27 00:00:00.000	20255559880	Serv_Ent_DSL_ADN_100G	100	0	0	100	NA	EXCLUDED	NOT Double Quota Case
2026-12-27 00:00:00.000	20255559880	Serv_Ent_DSL_ADN_15G	15	0	0	15	NA	EXCLUDED	NOT Double Quota Case
2026-12-27 00:00:00.000	20255559880	Serv_Ent_DSL_100GB_ADDON_RW	100	0	0	100	NA	EXCLUDED	NOT Double Quota Case
2026-12-27 00:00:00.000	20367011452	Serv_ADSL_Ent_30M_100G	100	0	0	100	NA	EXCLUDED	NOT Double Quota Case
2026-12-27 00:00:00.000	20970888580	Serv_ADSL_Ent_30M_100G	100	0	0	100	NA	EXCLUDED	NOT Double Quota Case
2026-12-27 00:00:00.000	20367011451	Serv_ADSL_Ent_200M_1500G	1500	0	0	1500	NA	EXCLUDED	NOT Double Quota Case
2026-12-27 00:00:00.000	20255559880	Serv_ADSL_Ent_30M_200G	200	0	0	200	NA	EXCLUDED	NOT Double Quota Case






20255559880	20	Serv_Ent_DSL_ADN_5G		20261221040837	20270120000000		2026-12-27 00:00:00.000	1		
20255559880	20	Serv_ADSL_Ent_30M_200G		20261221033222	20270120000000		2026-12-27 00:00:00.000	1		
20255559880	20	Serv_Ent_DSL_ADN_100G		20261221043036	20270120000000		2026-12-27 00:00:00.000	1		
20255559880	20	Serv_Ent_DSL_ADN_50G		20261221041140	20270120000000		2026-12-27 00:00:00.000	1		
20255559880	20	Serv_Ent_DSL_ADN_15G		20261221041540	20270120000000		2026-12-27 00:00:00.000	1		
20367011451	20	Serv_ADSL_Ent_200M_1500G		20261221035317	20270120000000		2026-12-27 00:00:00.000	1		
20367011452	20	Serv_ADSL_Ent_30M_100G		20261214035638	20261220000000		2026-12-27 00:00:00.000	1		
20970888580	20	Serv_ADSL_Ent_30M_100G		20261221155229	20270120000000		2026-12-27 00:00:00.000	1		



