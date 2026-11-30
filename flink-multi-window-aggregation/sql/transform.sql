ADD JAR '/opt/flink/assign-windows.jar';

CREATE TEMPORARY SYSTEM FUNCTION ASSIGN_WINDOWS AS 'blog.AssignWindows';

CREATE TEMPORARY VIEW images AS
SELECT *, PROCTIME() AS lookup_pt
FROM `orders$changelog`;

CREATE TEMPORARY VIEW enriched AS
SELECT i.hotel_id,i.stay_date,CAST(i.observed_at AS TIMESTAMP(3)) AS observed_at,
 CAST(i.created_at AS TIMESTAMP(3)) AS created_at,CAST(i.updated_at AS TIMESTAMP(3)) AS updated_at,
 i.cancelled,i.amount_cents,COALESCE(c.selected,CAST(0 AS BIGINT)) AS selected,
 CASE i._change_type
   WHEN 'insert' THEN CAST(1 AS BIGINT)
   WHEN 'update_after' THEN CAST(1 AS BIGINT)
   WHEN 'update_before' THEN CAST(-1 AS BIGINT)
   WHEN 'delete' THEN CAST(-1 AS BIGINT)
 END AS row_sign
FROM images i
LEFT JOIN channels FOR SYSTEM_TIME AS OF i.lookup_pt c ON i.rate_code=c.rate_code;
CREATE TEMPORARY VIEW assigned AS
SELECT e.*,w.window_minutes,w.window_start,w.window_end
FROM enriched e, LATERAL TABLE(ASSIGN_WINDOWS(e.observed_at)) AS w(window_minutes,window_start,window_end)
WHERE e.updated_at>=TIMESTAMPADD(MINUTE,-w.window_minutes,e.observed_at)
 AND CAST(e.stay_date AS DATE)>=CAST(e.observed_at AS DATE);
CREATE TEMPORARY VIEW factors AS
SELECT *, CAST(CASE WHEN created_at BETWEEN window_start AND window_end THEN 1 ELSE 0 END
 + CASE WHEN cancelled=1 AND updated_at BETWEEN window_start AND window_end THEN -1 ELSE 0 END AS BIGINT) AS factor
FROM assigned;
CREATE TEMPORARY VIEW contributions AS
SELECT hotel_id,stay_date,window_minutes,window_start,window_end,row_sign,
 factor AS nights,factor*amount_cents AS revenue_cents,
 selected*factor AS channel_nights,selected*factor*amount_cents AS channel_revenue_cents
FROM factors;
