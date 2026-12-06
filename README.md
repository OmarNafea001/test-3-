import os 
import sys 
 
PROJECT_ROOT = os.path.abspath( 
os.path.join(os.path.dirname(__file__), "..") 
) 
sys.path.insert(0, PROJECT_ROOT) 
 
import duckdb 
import argparse 
from glob import glob
from datetime import datetime, timedelta
from config.duckdb_connection import duckdb_connection 
from utils.logger import get_logger 
from utils.export_to_oracle import prepare_ctl 
from utils.export_to_oracle import run_sqlldr 
from utils.dump_vs_database import validate_loaded_data 
from flows.adsl_procera import load_procera
from flows.adsl_pcrf_edrs import load_pcrf_edrs
from utils.functions import archive_processed_dumps
 
 
 
def export_procera_vs_edrs(run_date: str, con=None): 
 
    logger = get_logger( 
        flow="adsl_procera_vs_edrs", 
        log_dir=None,   
        run_date=run_date 
    ) 
 
 
    try: 
        if con is None: 
            con = duckdb_connection() 
     
        day_minus_one = (datetime.strptime(run_date, "%Y%m%d") - timedelta(days=1)).strftime("%Y%m%d")
        logger.info(f"##############################################################") 
        logger.info(f"###### ADSL PROCERA VS EDRS for run_date= {day_minus_one} ########") 
        logger.info(f"##############################################################") 
 
        start_time = datetime.now() 
        edrs_consum_dump1 = f"/RAIDdata/PI/PI_PRJ/exports/pcrf_edrs_{run_date}*"
        edrs_consum_dump2 = f"/RAIDdata/PI/PI_PRJ/exports/pcrf_edrs_{day_minus_one}*"
        procera_dump = f"/RAIDdata/PI/PI_PRJ/exports/procera_{day_minus_one}*" 


        if not glob(
            f"/RAIDdata/PI/PI_PRJ/exports/pcrf_edrs_{run_date}.csv*"):
            logger.warning(f"Missing PCRF EDRS dump for {run_date}. Triggering load_pcrf_consum.")
            load_pcrf_edrs(run_date=run_date)
            archive_processed_dumps(f"/project/PLATFORM_INTEGRITY/exports/pcrf_edrs_{run_date}.csv*")

        if not glob(
            f"/RAIDdata/PI/PI_PRJ/exports/pcrf_edrs_{day_minus_one}.csv*"):
            logger.warning(f"Missing PCRF EDRS dump for {day_minus_one}. Triggering load_pcrf_consum.")
            load_pcrf_edrs(run_date=day_minus_one)
            archive_processed_dumps(f"/project/PLATFORM_INTEGRITY/exports/pcrf_edrs_{day_minus_one}.csv*")

        if not glob(
            f"/RAIDdata/PI/PI_PRJ/exports/procera_{day_minus_one}*"):
            logger.warning(f"Missing PROCERA dump for {day_minus_one}. Triggering load_procera.")
            load_procera(run_date=day_minus_one)
            archive_processed_dumps(f"/project/PLATFORM_INTEGRITY/exports/procera_{day_minus_one}*") 
 
        con.execute(f""" 
            CREATE OR REPLACE VIEW pcrf_edrs AS 
            SELECT RUN_DATE,EDR_DATE,TIME,MSISDN,TRIGGER_TYPE,SERVICE_NAME,QUOTA_NAME,QUOTA_STATUS,EXPECTED_ORG_QUOTA,EXPECTED_TAX_QUOTA,QUOTA_CONSUMPTION,QUOTA_USAGE,QUOTA_VALUE,ACTUAL_QUOTA_USAGE,SERVICE_EXTENDED_ATT1,SOURCE_FILENAME
            FROM read_csv_auto(['{edrs_consum_dump1}','{edrs_consum_dump2}'], ignore_errors=True, union_by_name=True) 
        """) 

        count = con.execute("SELECT COUNT(*) FROM pcrf_edrs").fetchone()[0] 
        logger.info(f"Total pcrf processed rows: {count}") 
 
        con.execute(f""" 
            CREATE OR REPLACE VIEW procera AS 
            SELECT RUN_DATE,START_DATE,LANDLINE,TOTAL_BYTES,FRAUD_FLAG,PCRF_RESULT_CODE,RULE_MONITORING_KEY,SESSION_ID,CLOSE_CAUSE,PCRF_RULES_LIST            
            FROM read_csv_auto('{procera_dump}', ignore_errors=True) 
        """) 

        count = con.execute("SELECT COUNT(*) FROM procera").fetchone()[0] 
        logger.info(f"Total procera processed rows: {count}") 
 
 
        con.execute(f""" 
       CREATE OR REPLACE TABLE procera_vs_edrs AS

        SELECT
            START_DATE,
            EDRS_LANDLINE,
            PROCERA_LANDLINE,
            ROUND(EDRS_CONSUMPTION, 3) AS EDRS_CONSUMPTION,
            ROUND(PROCERA_CONSUMPTION, 3) AS PROCERA_CONSUMPTION,
            ROUND(VARIANCE, 3) AS VARIANCE,
            ROUND(VARIANCE / NULLIF(PROCERA_CONSUMPTION, 0), 2) AS PERCENTAGE
        FROM
        (
            SELECT
                COALESCE(PROCERA.START_DATE, EDRS.EDR_DATE) AS START_DATE,
                EDRS.MSISDN AS EDRS_LANDLINE,
                PROCERA.LANDLINE AS PROCERA_LANDLINE,
                EDRS.QUOTA_CONSUMPTION AS EDRS_CONSUMPTION,
                (PROCERA.TOTAL_BYTES / 1024.0) AS PROCERA_CONSUMPTION,
                (
                    COALESCE((PROCERA.TOTAL_BYTES / 1024.0), 0)
                    - COALESCE(EDRS.QUOTA_CONSUMPTION, 0)
                ) AS VARIANCE
            FROM
            (
                SELECT
                    EDR_DATE,
                    MSISDN,
                    SUM(QUOTA_USAGE) AS QUOTA_CONSUMPTION
                FROM pcrf_edrs
                WHERE EDR_DATE = STRPTIME('{run_date}', '%Y%m%d') - INTERVAL 1 DAY
                GROUP BY
                    EDR_DATE,
                    MSISDN
            ) EDRS

            FULL OUTER JOIN
            (
                SELECT
                    START_DATE,
                    LANDLINE,
                    SUM(TOTAL_BYTES) AS TOTAL_BYTES
                FROM procera
                WHERE START_DATE = STRPTIME('{run_date}', '%Y%m%d') - INTERVAL 1 DAY
                GROUP BY
                    START_DATE,
                    LANDLINE
            ) PROCERA

            ON CAST(EDRS.MSISDN AS VARCHAR) = CAST(PROCERA.LANDLINE AS VARCHAR)

            WHERE
                (
                    COALESCE((PROCERA.TOTAL_BYTES / 1024.0), 0)
                    - COALESCE(EDRS.QUOTA_CONSUMPTION, 0)
                ) <> 0
        );
         """ ) 
 
     
        count = con.execute("SELECT COUNT(*) FROM procera_vs_edrs").fetchone()[0] 
        logger.info(f"Total processed rows: {count}") 
 
        logger.info(f"Exporting procera_vs_edrs_{day_minus_one}.csv ..") 
 
        con.execute(f"""COPY procera_vs_edrs TO '/project/PLATFORM_INTEGRITY/exports/procera_vs_edrs_{day_minus_one}.csv' (HEADER, DELIMITER ',')""") 
        # logger.info(f"Inserting into PI.BSCS_IN_HLR_STATUS_MISMATCH table ..") 
        # ctl_file = prepare_ctl("bscs_in_hlr_status_mismatch", run_date) 
        # run_sqlldr("bscs_in_hlr_status_mismatch",run_date, ctl_file=ctl_file) 
        # logger.info(f"Insertion done") 
 
        # logger.info(f"Validating inserted data ..") 
        # validate_loaded_data( 
        # flow_name="bscs_in_hlr_status_mismatch", 
        # run_date=run_date, 
        # expected_rows=count, 
        # logger=logger) 
        # logger.info("Inserted data validated successfully.") 
 
        end_time = datetime.now() 
        logger.info(f"procera_vs_edrs_consum job finished") 
        logger.info(f"procera_vs_edrs_consum total duration: {end_time - start_time}") 
    except Exception as e: 
        logger.exception(f"procera_vs_edrs_consum failed for run_date= {run_date} | error= {str(e)}") 
        raise 
 
 
if __name__ == "__main__": 
    parser = argparse.ArgumentParser() 
    parser.add_argument("--run_date", required=True) 
    args = parser.parse_args() 
    export_procera_vs_edrs(run_date=args.run_date) 



get ispired for the above query as it is correct 
