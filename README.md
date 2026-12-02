sudo -i -u raidprd
[raidprd@DCHQRAIDAPP02-N ~]$ cat /project/PLATFORM_INTEGRITY/utils/files_checker.py
import os
import sys

PROJECT_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..")
)
sys.path.insert(0, PROJECT_ROOT)

import glob
import argparse
import gzip
import shutil
import subprocess
from datetime import datetime, timedelta
from utils.send_mail import send_mail
from utils.logger import get_logger


# =============================================================================
# EXAMPLES
# =============================================================================

# Check all flows
# files_check("20260706")

# Check only HLR
# files_check("20260706", "hlr")


# =============================================================================
# FLOW CONFIGURATION
# =============================================================================


FLOW_CONFIG = {
    "siebel": {
        "notify": True,
        "server": "10.179.9.210 / 10.179.9.211",
        "directory": "/RAIDdata/PI/SIEBEL/raw",
        "patterns": [
            "SIEBEL_CUST_PROFILE_{run_date}.csv.gz",
        ],
        "check_empty": True,
        "min_rows": 50000000,
        "to": ["TechIT-BI-ApplicationSupport@vodafone.com.eg"],
        "cc": ["TechIT-BSRevenueAssurance@vodafone.com.eg"],
        "check_time": "04:00",
    },

    "bscs": {
        "notify": True,
        "server": "10.179.9.210 / 10.179.9.211",
        "directory": "/RAIDdata/PI/BSCS/raw",
        "patterns": [
            "CONTRACT_PROFILE_{run_date}.csv.gz",
        ],
        "check_empty": True,
        "min_rows": 50000000,
        "to": ["TechIT-BI-ApplicationSupport@vodafone.com.eg"],
        "cc": ["TechIT-BSRevenueAssurance@vodafone.com.eg"],
        "check_time": "04:00",
    },

    "hss": {
        "notify": True,
        "server": "10.179.9.210 / 10.179.9.211",
        "directory": "/RAIDdata/PI/HSS/raw",
        "patterns": [
            "hssSubscription_{run_date}.*.csv.gz",
            "hssAliasRepData_{run_date}.*.csv.gz",
            "TotalofAllHSSProfiles_{run_date}.txt.gz",
            "Status_dump_{run_date}.txt.gz",
            "VOLTE_APNs_{run_date}.txt.gz"
        ],
        "check_empty": True,
        "to": ["SMVoiceCSDBSupport@vodafone.com.eg"],
        "cc": ["TechIT-BSRevenueAssurance@vodafone.com.eg"],
        "check_time": "10:00",
    },

    "hlr": {
        "notify": True,
        "server": "10.179.9.210 / 10.179.9.211",
        "directory": "/RAIDdata/PI/HLR/in",
        "patterns": [
            "reconDump.*.{run_date}.gz",
            "freshMNP_{run_date}.csv.gz",
            "multiSim_{run_date}.*.gz"
        ],
        "check_empty": True,
        "to": ["SMVoiceCSDBSupport@vodafone.com.eg"],
        "cc": ["TechIT-BSRevenueAssurance@vodafone.com.eg"],
        "check_time": "10:00",
    },

    "hlr_camel": {
        "notify": True,
        "server": "10.179.9.210 / 10.179.9.211",
        "directory": "/RAIDdata/PI/HLR/in_CAMEL",
        "patterns": [
            "dumpCAMEL.*.{run_date}.gz"
        ],
        "check_empty": True,
        "to": ["SMVoiceCSDBSupport@vodafone.com.eg"],
        "cc": ["TechIT-BSRevenueAssurance@vodafone.com.eg"],
        "check_time": "10:00",
    },

    "charging": {
        "notify": True,
        "server": "10.179.9.210 / 10.179.9.211",
        "directory": "/RAIDdata/PI/IN/raw",
        "patterns": [
            "BALANCES*_{run_date}.TXT.gz",
            "Community*_{run_date}.csv.gz",
            "Offers_SDP*_{run_date}.csv.gz",
            "PAMSDP_*_{run_date}.csv.gz",
            "offersdump_{run_date_minus_one}.txt.gz"
        ],
        "check_empty": True,
        "to": ["TechIT-BI-ApplicationSupport@vodafone.com.eg"],
        "cc": ["TechIT-BSRevenueAssurance@vodafone.com.eg"],
        "check_time": "10:00",
    },

    "charging_accumulators": {
        "notify": True,
        "server": "10.179.9.210 / 10.179.9.211",
        "directory": "/RAIDdata/PI/IN/ACCUMULATORS",
        "patterns": [
            "ACC*_{run_date}.csv.gz"
        ],
        "check_empty": True,
        "to": ["TechIT-BSRevenueAssurance@vodafone.com.eg"],
        "cc": [],
        "check_time": "11:00",
    },


    "med": {
        "notify": True,
        "server": "PULLED BY US FROM THEIR DB",
        "directory": "/RAIDdata/PI/MED/raw",
        "patterns": [
            "MED_DUMP_{run_date}.txt.gz",
        ],
        "check_empty": True,
        "min_rows": 10000000,
        "to": ["TechIT-BSRevenueAssurance@vodafone.com.eg"],
        "cc": [],
        "check_time": "11:00",
    },

    "enum": {
        "notify": True,
        "server": "PULLED BY US FROM THEIR MACHINE",
        "directory": "/RAIDdata/PI/ENUM/raw",
        "patterns": [
            "ENUM_ZAH_{enum_date}-*"
        ],
        "check_empty": False,
        "to": ["TechIT-BSRevenueAssurance@vodafone.com.eg"],
        "cc": [],
        "check_time": "04:00",
    },
}


MAIL_FLAG_DIR = "/project/PLATFORM_INTEGRITY/utils/files_checker_mail_flag"
os.makedirs(MAIL_FLAG_DIR, exist_ok=True)


def get_mail_flag(flow_name, run_date):
    return os.path.join(
        MAIL_FLAG_DIR,
        f"{flow_name}_{run_date}.sent"
    )


def mail_already_sent(flow_name, run_date):
    return os.path.exists(get_mail_flag(flow_name, run_date))


def mark_mail_sent(flow_name, run_date):
    with open(get_mail_flag(flow_name, run_date), "w"):
        pass


def clear_mail_flag(flow_name, run_date):
    flag = get_mail_flag(flow_name, run_date)

    if os.path.exists(flag):
        os.remove(flag)


# =============================================================================
# FILE VALIDATION
# =============================================================================


def is_valid_dump(file_path, min_rows=None):
    """
    Validate gzip dump.

    If min_rows is provided:
        - validate gzip
        - count rows
        - enforce minimum rows

    Otherwise:
        - validate gzip
        - ensure header exists
        - ensure at least one data row exists
    """

    try:

        with gzip.open(file_path, "rt", errors="ignore") as f:

            # Header
            first_line = next(
                (line.strip() for line in f if line.strip()),
                None
            )

            if first_line is None:
                return False, 0

            # ==========================================================
            # Simple validation (no row count)
            # ==========================================================
            if min_rows is None:

                second_line = next(
                    (line.strip() for line in f if line.strip()),
                    None
                )

                if second_line is None:
                    return False, 0

                return True, 1

        # ==============================================================
        # Row-count validation
        # ==============================================================

        result = subprocess.run(
            f'zcat "{file_path}" | wc -l',
            shell=True,
            capture_output=True,
            text=True,
            check=True
        )

        total_lines = int(result.stdout.strip())

        # Exclude header
        row_count = max(total_lines - 1, 0)

        if row_count == 0:
            return False, 0

        if row_count < min_rows:
            return False, row_count

        return True, row_count

    except Exception:
        return False, 0


def move_to_bad(file_path, directory, logger):

    bad_directory = directory.replace("/raw", "/bad")

    os.makedirs(bad_directory, exist_ok=True)

    bad_path = os.path.join(
        bad_directory,
        os.path.basename(file_path)
    )

    try:

        shutil.move(file_path, bad_path)

        logger.warning(
            "Invalid file moved to bad directory: %s -> %s",
            file_path,
            bad_path
        )

    except Exception as e:

        logger.exception(
            "Failed to move invalid file to bad directory: "
            "%s | error=%s",
            file_path,
            str(e)
        )


# =============================================================================
# EMAIL
# =============================================================================

def send_missing_dump_email(
    flow_name,
    config,
    run_date,
    missing_files,
    logger
):

    enum_date = datetime.strptime(
        run_date,
        "%Y%m%d"
    ).strftime("%a-%-d-%b-%Y")


    run_date_minus_one = (
    datetime.strptime(run_date, "%Y%m%d")
    - timedelta(days=1)
    ).strftime("%Y%m%d")

    if not config.get("notify", True):

        logger.info(
            "Email notification disabled for %s.",
            flow_name.upper()
        )

        return

    expected_patterns = "\n".join(
        pattern.format(
            run_date=run_date,
            enum_date=enum_date,
            run_date_minus_one=run_date_minus_one
        )
        for pattern in config["patterns"]
    )

    missing_dump_list = "\n".join(missing_files)

    logger.warning(
        "Sending missing dump email for %s. Missing files: %s",
        flow_name.upper(),
        ", ".join(missing_files)
    )

    send_mail(
        to=config["to"],
        cc=config["cc"],
        subject=f"[Missing Dump] {flow_name.upper()} - {run_date}",
        content=f"""Dear Team,

The required {flow_name.upper()} dump(s) for the below date have not been received.

========================================================================

Date:
{run_date}

Server(s):
{config["server"]}

Directory:
{config["directory"]}

Expected Filename Pattern(s):
{expected_patterns}

Missing Dump(s):
{missing_dump_list}

========================================================================

Kindly send the missing dump(s) at the earliest to minimize the impact on business team reports.

Regards,
PI Team
"""
    )

    logger.info(
        "Missing dump email sent successfully for %s.",
        flow_name.upper()
    )


# =============================================================================
# FILE CHECK
# =============================================================================

def files_check(run_date: str, flow: str = None):

    enum_date = datetime.strptime(
        run_date,
        "%Y%m%d"
    ).strftime("%a-%-d-%b-%Y")

    run_date_minus_one = (
    datetime.strptime(run_date, "%Y%m%d")
    - timedelta(days=1)
    ).strftime("%Y%m%d")

    logger = get_logger(
        flow="files_check",
        log_dir=None,
        run_date=run_date
    )

    logger.info(
        "Starting file validation. run_date=%s, flow=%s",
        run_date,
        flow if flow else "ALL"
    )

    if flow:

        if flow not in FLOW_CONFIG:
            logger.error("Unknown flow: %s", flow)
            raise ValueError(f"Unknown flow: {flow}")

        flows = {
            flow: FLOW_CONFIG[flow]
        }

    else:
        flows = FLOW_CONFIG

    missing = {}
    flow_status = {}

    now = datetime.now()
    current_time = now.time()
    today = now.strftime("%Y%m%d")

    enforce_check_time = (
        run_date == today
    )

    for flow_name, config in flows.items():

        check_time = datetime.strptime(
            config["check_time"],
            "%H:%M"
        ).time()

        if enforce_check_time and current_time < check_time:

            logger.info(
                "Skipping %s (Current=%s | Check Time=%s)",
                flow_name.upper(),
                current_time.strftime("%H:%M"),
                config["check_time"]
            )

            flow_status[flow_name] = None
            continue

        logger.info(
            "Checking %s (Current=%s)",
            flow_name.upper(),
            current_time.strftime("%H:%M")
        )

        missing_files = []

        for pattern in config["patterns"]:

            filename = pattern.format(
                run_date=run_date,
                enum_date=enum_date,
                run_date_minus_one=run_date_minus_one
            )

            full_pattern = os.path.join(
                config["directory"],
                filename
            )

            matches = glob.glob(full_pattern)

            # =============================================================
            # FILES FOUND
            # =============================================================

            if matches:

                if config.get("check_empty", False):

                    valid_found = False

                    for file_path in matches:

                        min_rows = config.get("min_rows")

                        is_valid, row_count = is_valid_dump(file_path,min_rows=min_rows)

                        if is_valid:

                            logger.info(
                                "Valid dump: %s | rows=%s",
                                file_path,
                                f"{row_count:,}"
                            )
                            valid_found = True

                        else:

                            logger.warning(
                                "Invalid dump: %s | rows=%s | expected>=%s",
                                file_path,
                                f"{row_count:,}",
                                f"{min_rows:,}" if min_rows else "N/A"
                            )

                            move_to_bad(
                                file_path,
                                config["directory"],
                                logger
                            )

                    # At least one valid file must exist
                    if not valid_found:

                        missing_files.append(
                            f"{filename} (INVALID/EMPTY/BELOW_THRESHOLD)"
                        )

                else:

                    for file_path in matches:

                        logger.info(
                            "Found: %s",
                            file_path
                        )

            # =============================================================
            # FILE NOT FOUND
            # =============================================================

            else:

                logger.warning(
                    "Missing: %s",
                    full_pattern
                )

                missing_files.append(
                    filename
                )

        # =============================================================
        # FLOW HAS MISSING/INVALID FILES
        # =============================================================

        if missing_files:

            flow_status[flow_name] = 0
            missing[flow_name] = missing_files

            logger.warning(
                "%s has %d missing/invalid file(s).",
                flow_name.upper(),
                len(missing_files)
            )

            if not mail_already_sent(
                flow_name,
                run_date
            ):

                send_missing_dump_email(
                    flow_name,
                    config,
                    run_date,
                    missing_files,
                    logger
                )

                mark_mail_sent(
                    flow_name,
                    run_date
                )

            else:

                logger.info(
                    "Missing dump email already sent for %s (%s).",
                    flow_name.upper(),
                    run_date
                )

        # =============================================================
        # FLOW IS OK
        # =============================================================

        else:

            flow_status[flow_name] = 1

            clear_mail_flag(
                flow_name,
                run_date
            )

            logger.info(
                "All expected files received for %s.",
                flow_name.upper()
            )

    # =============================================================
    # FINAL RESULT
    # =============================================================

    if missing:

        error = [
            "Missing/invalid required dumps:\n"
        ]

        for flow_name, files in missing.items():

            error.append(
                flow_name.upper()
            )

            for file in files:

                error.append(
                    os.path.join(
                        FLOW_CONFIG[flow_name]["directory"],
                        file
                    )
                )

            error.append("")

        error_message = "\n".join(error)

        logger.error(
            error_message
        )

        return flow_status

    logger.info(
        "File validation completed successfully."
    )

    return flow_status


# =============================================================================
# MAIN
# =============================================================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--run_date",
        required=True
    )

    args = parser.parse_args()

    files_check(
        run_date=args.run_date
