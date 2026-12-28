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
                       COUNT(DISTINCT MSISDN) AS QUOTA_CONSUM_COUNT
                FROM quota_consumption_cases
                GROUP BY 1, 2
            )
            SELECT
                B.RUN_DATE,
                SUM(Q.QUOTA_CONSUM_COUNT)                                                  AS QUOTA_CONSUM_COUNT,
                B.PCRF_TOTAL_BASE,
                (B.PCRF_TOTAL_BASE - SUM(Q.QUOTA_CONSUM_COUNT))                            AS VARIANCE,
                ROUND((SUM(Q.QUOTA_CONSUM_COUNT) / NULLIF(B.PCRF_TOTAL_BASE, 0)) * 100, 3) AS PERCENTAGE,
                Q.PCRF_TYPE_GROUP                                                          AS PCRF_TYPE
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

        for row in con.execute("SELECT * FROM quota_consum_count ORDER BY PCRF_TYPE").fetchall():
            logger.info(f"COUNT -> RUN_DATE={row[0]} | QUOTA_CONSUM_COUNT={row[1]} | PCRF_TOTAL_BASE={row[2]} | VARIANCE={row[3]} | PERCENTAGE={row[4]} | PCRF_TYPE={row[5]}")

        logger.info("Exporting quota_consum_count files ..")
        con.execute(f"""
            COPY (SELECT * FROM quota_consum_count ORDER BY PCRF_TYPE)
            TO '/project/PLATFORM_INTEGRITY/exports/quota_consum_count_{run_date}.csv' (HEADER, DELIMITER ',')
        """)
        con.execute(f"""
            COPY (SELECT * FROM quota_consum_count WHERE PCRF_TYPE = 'PREPAID')
            TO '/project/PLATFORM_INTEGRITY/exports/quota_consum_pre_count_{run_date}.csv' (HEADER, DELIMITER ',')
        """)
        con.execute(f"""
            COPY (SELECT * FROM quota_consum_count WHERE PCRF_TYPE = 'POSTPAID')
            TO '/project/PLATFORM_INTEGRITY/exports/quota_consum_post_count_{run_date}.csv' (HEADER, DELIMITER ',')
        """)



        
