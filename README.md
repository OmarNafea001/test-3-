cat adsl_expiry_date_mismatch.py
import os
import sys

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, PROJECT_ROOT)

import argparse
from datetime import datetime
from config.duckdb_connection import duckdb_connection
from utils.logger import get_logger
from utils.export_to_oracle import prepare_ctl
from utils.export_to_oracle import run_sqlldr


def export_expiry_date_mismatch(run_date: str, con=None):

    logger = get_logger(
        flow="expiry_date_mismatch",
        log_dir=None,
        run_date=run_date
    )

    try:
        if con is None:
            con = duckdb_connection()

        logger.info("###########################################################")
        logger.info(f"###### expiry_date_mismatch for run_date= {run_date} ######")
        logger.info("###########################################################")

        start_time = datetime.now()

        pcrf_dump = f"/project/PLATFORM_INTEGRITY/exports/pcrf_filtered_{run_date}*"
        bscs_dump = f"/project/PLATFORM_INTEGRITY/exports/bscs_profiles_adsl_{run_date}*"

        con.execute(f"""
            CREATE OR REPLACE TABLE pcrf_src AS
            SELECT RUN_DATE, MSISDN, SERVICE_NAME, VALID_DATE, EXPIRY_DATE, CUSTOMER_STATUS
            FROM read_csv_auto('{pcrf_dump}', all_varchar=true, ignore_errors=True)
        """)

        con.execute(f"""
            CREATE OR REPLACE TABLE bscs_src AS
            SELECT RUN_DATE, MSISDN, "TYPE", PRICE_GROUP
            FROM read_csv_auto('{bscs_dump}', all_varchar=true, ignore_errors=True)
        """)

        con.execute("""
            CREATE OR REPLACE TABLE expiry_date_mismatch AS
            SELECT DISTINCT
                   TRY_CAST(pcrf.RUN_DATE AS DATE)                                     AS RUN_DATE,
                   pcrf.MSISDN,
                   STRING_AGG(pcrf.SERVICE_NAME, ',' ORDER BY pcrf.SERVICE_NAME)       AS SERVICE_NAME,
                   CAST(TRY_CAST(pcrf.VALID_DATE  AS TIMESTAMP) AS DATE)               AS VALID_DATE,
                   CAST(TRY_CAST(pcrf.EXPIRY_DATE AS TIMESTAMP) AS DATE)               AS EXPIRY_DATE
            FROM pcrf_src pcrf
            LEFT OUTER JOIN bscs_src billing
                ON pcrf.MSISDN = billing.MSISDN
            WHERE (
                    (billing."TYPE" LIKE '%PRE%'
                     AND pcrf.SERVICE_NAME NOT LIKE '%Th%'
                     AND pcrf.SERVICE_NAME NOT LIKE '%OnHold%')
                 OR (billing."TYPE" LIKE '%POST%'
                     AND pcrf.SERVICE_NAME IN (
                         SELECT DISTINCT PCRF_SERVICE_NAME
                         FROM PC_DSL
                         WHERE FREQUENCY LIKE '%OnDemand%'
                           AND (PROD_TYPE_NAME = 'Addon' OR PROD_TYPE_NAME = 'DSL Promotion')
                           AND PCRF_SERVICE_NAME NOT LIKE '%_R%'
                           AND PCRF_TYPE LIKE '%POSTPAID%'
                     ))
                  )
              AND (NULLIF(TRIM(pcrf.EXPIRY_DATE), '') IS NULL
                   OR TRY_CAST(pcrf.EXPIRY_DATE AS TIMESTAMP) < CURRENT_DATE - 1)
              AND pcrf.CUSTOMER_STATUS = '1'
              AND pcrf.SERVICE_NAME NOT LIKE '%Th%'
              AND pcrf.SERVICE_NAME NOT LIKE '%OnHold%'
              AND billing.PRICE_GROUP NOT IN ('TEST PHONES',
                                              'Pre-paid Test SIM',
                                              'Test Individuals',
                                              'Dummy PG')
            GROUP BY pcrf.RUN_DATE, pcrf.MSISDN, pcrf.VALID_DATE, pcrf.EXPIRY_DATE
        """)

        count = con.execute("SELECT COUNT(*) FROM expiry_date_mismatch").fetchone()[0]
        logger.info(f"Total processed rows: {count}")

        if count == 0:
            raise ValueError(f"expiry_date_mismatch produced 0 rows for RUN_DATE= {run_date}; check source files and filters")

        logger.info(f"Exporting expiry_date_mismatch_{run_date}.csv ..")
        con.execute(f"""COPY expiry_date_mismatch TO '/project/PLATFORM_INTEGRITY/exports/expiry_date_mismatch_{run_date}.csv' (HEADER, DELIMITER ',')""")

        logger.info("Inserting into EXPIRY_DATE_MISMATCH table ..")
        ctl_file = prepare_ctl("expiry_date_mismatch", run_date)
        run_sqlldr("expiry_date_mismatch", run_date, ctl_file=ctl_file)
        logger.info("Insertion done")

        end_time = datetime.now()
        logger.info("expiry_date_mismatch job finished")
        logger.info(f"expiry_date_mismatch total duration: {end_time - start_time}")
    except Exception as e:
        logger.exception(f"expiry_date_mismatch failed for run_date= {run_date} | error= {str(e)}")
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", required=True)
    args = parser.parse_args()
    export_expiry_date_mismatch(run_date=args.run_date)



if i want to put inside it the folowing count script but to call it after this exports a file like do we use to do did u get what i want? 

cat adsl_expiry_date_mismatch_count.py
import os
import sys

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, PROJECT_ROOT)

import argparse
from datetime import datetime
from config.duckdb_connection import duckdb_connection
from utils.logger import get_logger
from utils.export_to_oracle import prepare_ctl
from utils.export_to_oracle import run_sqlldr


def export_expiry_date_mismatch_count(run_date: str, con=None):

    logger = get_logger(
        flow="expiry_date_mismatch_count",
        log_dir=None,
        run_date=run_date
    )

    try:
        if con is None:
            con = duckdb_connection()

        logger.info("###########################################################")
        logger.info(f"###### expiry_date_mismatch_count for run_date= {run_date} ######")
        logger.info("###########################################################")

        start_time = datetime.now()

        # PFM_BSCS_ADSL
        bscs_dump = f"/project/PLATFORM_INTEGRITY/exports/bscs_profiles_adsl_{run_date}*"
        # RD_T_PCRF_EXPIRY_DATE_MISMATCH (output CSV of the expiry_date_mismatch job)
        expiry_date_mismatch_dump = f"/project/PLATFORM_INTEGRITY/exports/expiry_date_mismatch_{run_date}*"

        con.execute(f"""
            CREATE OR REPLACE TABLE bscs_src AS
            SELECT RUN_DATE, MSISDN
            FROM read_csv_auto('{bscs_dump}', all_varchar=true, ignore_errors=True)
        """)

        con.execute(f"""
            CREATE OR REPLACE TABLE expiry_date_mismatch_src AS
            SELECT RUN_DATE, MSISDN
            FROM read_csv_auto('{expiry_date_mismatch_dump}', all_varchar=true, ignore_errors=True)
        """)

        con.execute("""
            CREATE OR REPLACE TABLE expiry_date_mismatch_count AS
            WITH Total_Base AS
            (
                SELECT TRY_CAST(RUN_DATE AS DATE) AS RUN_DATE,
                       COUNT(*)                   AS TOTAL_BASE
                FROM bscs_src
                GROUP BY 1
            ),
            All_Status_Mis AS
            (
                SELECT TRY_CAST(RUN_DATE AS DATE) AS RUN_DATE,
                       COUNT(*)                   AS STATUS_MIS_COUNT
                FROM expiry_date_mismatch_src
                GROUP BY 1
            )
            SELECT B.RUN_DATE,
                   S.STATUS_MIS_COUNT,
                   B.TOTAL_BASE,
                   (B.TOTAL_BASE - S.STATUS_MIS_COUNT)                          AS VARIANCE,
                   ROUND((S.STATUS_MIS_COUNT / NULLIF(B.TOTAL_BASE, 0)) * 100, 2) AS PERCENTAGE
            FROM Total_Base B
            JOIN All_Status_Mis S
                ON B.RUN_DATE = S.RUN_DATE
        """)

        count = con.execute("SELECT COUNT(*) FROM expiry_date_mismatch_count").fetchone()[0]
        logger.info(f"Total processed rows: {count}")

        if count == 0:
            raise ValueError(f"expiry_date_mismatch_count produced 0 rows for RUN_DATE= {run_date}; check source files and filters")

        logger.info(f"Exporting expiry_date_mismatch_count_{run_date}.csv ..")
        con.execute(f"""COPY expiry_date_mismatch_count TO '/project/PLATFORM_INTEGRITY/exports/expiry_date_mismatch_count_{run_date}.csv' (HEADER, DELIMITER ',')""")

        logger.info("Inserting into EXPIRY_DATE_MISMATCH_COUNT table ..")
        ctl_file = prepare_ctl("expiry_date_mismatch_count", run_date)
        run_sqlldr("expiry_date_mismatch_count", run_date, ctl_file=ctl_file)
        logger.info("Insertion done")

        end_time = datetime.now()
        logger.info("expiry_date_mismatch_count job finished")
        logger.info(f"expiry_date_mismatch_count total duration: {end_time - start_time}")
    except Exception as e:
        logger.exception(f"expiry_date_mismatch_count failed for run_date= {run_date} | error= {str(e)}")
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", required=True)
    args = parser.parse_args()
    export_expiry_date_mismatch_count(run_date=args.run_date)


    for expiry date  


    i want to do the same sor the following cat adsl_quota_consumption_cases.py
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


        pcrf_dump = f"/project/PLATFORM_INTEGRITY/exports/pcrf_filtered_{run_date}*"
        pcrf_consumption_dump = f"/project/PLATFORM_INTEGRITY/exports/pcrf_consum_filtered_{run_date}*"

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
            raise ValueError(f"quota_consumption_cases produced 0 rows for RUN_DATE= {prev_date}; check source files and filters")

        logger.info(f"Exporting quota_consumption_cases_{run_date}.csv ..")
        con.execute(f"""COPY quota_consumption_cases TO '/project/PLATFORM_INTEGRITY/exports/quota_consumption_cases_{run_date}.csv' (HEADER, DELIMITER ',')""")

        logger.info("Inserting into QUOTA_CONSUM_CASES table ..")
        ctl_file = prepare_ctl("quota_consumption_cases", run_date)
        run_sqlldr("quota_consumption_cases", run_date, ctl_file=ctl_file)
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



cat quota_consum_count.py
import os
import sys

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, PROJECT_ROOT)

import argparse
from datetime import datetime
from config.duckdb_connection import duckdb_connection
from utils.logger import get_logger
from utils.export_to_oracle import prepare_ctl
from utils.export_to_oracle import run_sqlldr


def export_quota_consum_count(run_date: str, con=None):

    logger = get_logger(
        flow="quota_consum_count",
        log_dir=None,
        run_date=run_date
    )

    try:
        if con is None:
            con = duckdb_connection()

        logger.info("###########################################################")
        logger.info(f"###### quota_consum_count for run_date= {run_date} ######")
        logger.info("###########################################################")

        start_time = datetime.now()

        pcrf_dump = f"/project/PLATFORM_INTEGRITY/exports/pcrf_filtered_{run_date}*"
        quota_consumption_cases_dump = f"/project/PLATFORM_INTEGRITY/exports/quota_consumption_cases_{run_date}*"

        # PFM_PCRF_FILTERED
        con.execute(f"""
            CREATE OR REPLACE TABLE pcrf_src AS
            SELECT RUN_DATE, MSISDN
            FROM read_csv_auto('{pcrf_dump}', all_varchar=true, ignore_errors=True)
        """)

        # RD_T_PCRF_QUOTA_CONSUM_CASES (output CSV of the quota_consumption_cases job)
        con.execute(f"""
            CREATE OR REPLACE TABLE quota_consumption_cases_src AS
            SELECT RUN_DATE, MSISDN, PCRF_TYPE
            FROM read_csv_auto('{quota_consumption_cases_dump}', all_varchar=true, ignore_errors=True)
        """)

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
                       COUNT(DISTINCT MSISDN) AS QUOTA_CONSUM_COUNT
                FROM quota_consumption_cases_src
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

        logger.info("Inserting into QUOTA_CONSUM_COUNT table ..")
        ctl_file = prepare_ctl("quota_consum_count", run_date)
        run_sqlldr("quota_consum_count", run_date, ctl_file=ctl_file)
        logger.info("Insertion done")

        end_time = datetime.now()
        logger.info("quota_consum_count job finished")
        logger.info(f"quota_consum_count total duration: {end_time - start_time}")
    except Exception as e:
        logger.exception(f"quota_consum_count failed for run_date= {run_date} | error= {str(e)}")
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_date", required=True)
    args = parser.parse_args()
    export_quota_consum_count(run_date=args.run_date)

