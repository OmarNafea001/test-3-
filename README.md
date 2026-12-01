SELECT /*+ PARALLEL(32) */ *
FROM (
    SELECT /*+ PARALLEL(x 32) USE_HASH(x) */
           x.*,
           -- if the smallest and largest service name on that day differ,
           -- the customer had more than 1 main bundle that day
           MIN(x.SERVICE_NAME) OVER (PARTITION BY x.MSISDN, TRUNC(x.RUN_DATE)) AS min_svc,
           MAX(x.SERVICE_NAME) OVER (PARTITION BY x.MSISDN, TRUNC(x.RUN_DATE)) AS max_svc
    FROM   RP7VFEPIDAT.PFM_PCRF_CONSUM_FILTERED x
    WHERE  x.RUN_DATE >= DATE '2026-11-01'
    AND    x.RUN_DATE <  DATE '2026-12-01'
    AND    LOWER(x.SERVICE_NAME) NOT LIKE '%addon%'
    AND    LOWER(x.SERVICE_NAME) NOT LIKE '%throttling%'
    AND    LOWER(x.SERVICE_NAME) NOT LIKE '%promo%'
    AND    LOWER(x.SERVICE_NAME) NOT LIKE '%gift%'
    AND    UPPER(x.SERVICE_NAME) NOT LIKE '%DOUBLE%'
    AND    UPPER(x.SERVICE_NAME) NOT LIKE '%\_GC\_%' ESCAPE '\'
    AND    x.MSISDN IN (
               SELECT /*+ PARALLEL(b 32) HASH_SJ */ b.MSISDN
               FROM   RP7VFEPIDAT.PFM_BSCS_ADSL b
               WHERE  b.RUN_DATE >= 20261101
               AND    b.RUN_DATE <= 20261130
               AND    b."TYPE"   = 'POST'
               AND    b.MSISDN NOT LIKE '%CP%'
               AND    b.STATUS   = 'ACTIVE'
               AND    NVL(b.PRICE_GROUP,'x') NOT IN ('TEST PHONES','Pre-paid Test SIM',
                                                     'Test Individuals','Dummy PG')
               AND    UPPER(NVL(b.TMCODE_DES,'x')) NOT LIKE '%SDSL%'
           )
)
WHERE  min_svc <> max_svc            -- only days with more than 1 main bundle
ORDER  BY MSISDN, RUN_DATE;
