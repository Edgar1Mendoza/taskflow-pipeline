-- Weekly retention cohorts
-- Each row = cohort (signup week) and weeks_since_signup (0, 1, 2, 4, 8, 12)
-- Value = % of users in that cohort who were core_active in that week

WITH user_cohorts AS (
    SELECT
        user_id,
        DATE_TRUNC('week', signup_date) AS cohort_week,
        signup_date
    FROM analytics_int.int_user_first_activity
),

user_weekly_activity AS (
    SELECT
        e.user_id,
        DATE_TRUNC('week', e.event_timestamp) AS activity_week
    FROM staging.stg_product_events e
    WHERE e.event_category = 'core'
    GROUP BY e.user_id, DATE_TRUNC('week', e.event_timestamp)
),

cohort_retention AS (
    SELECT
        uc.cohort_week,
        (EXTRACT(EPOCH FROM (uwa.activity_week - uc.cohort_week)) / 604800)::INT AS weeks_since_signup,
        COUNT(DISTINCT uc.user_id) AS active_users
    FROM user_cohorts uc
    INNER JOIN user_weekly_activity uwa
        ON uc.user_id = uwa.user_id
        AND uwa.activity_week >= uc.cohort_week
    GROUP BY
        uc.cohort_week,
        (EXTRACT(EPOCH FROM (uwa.activity_week - uc.cohort_week)) / 604800)::INT
),

cohort_sizes AS (
    SELECT
        cohort_week,
        COUNT(DISTINCT user_id) AS cohort_size
    FROM user_cohorts
    GROUP BY cohort_week
)

SELECT
    cr.cohort_week,
    cs.cohort_size,
    cr.weeks_since_signup,
    cr.active_users,
    ROUND((cr.active_users * 100.0 / NULLIF(cs.cohort_size, 0))::NUMERIC, 1) AS retention_pct
FROM cohort_retention cr
JOIN cohort_sizes cs
    ON cr.cohort_week = cs.cohort_week
WHERE cr.weeks_since_signup IN (0, 1, 2, 4, 8, 12)
ORDER BY cr.cohort_week, cr.weeks_since_signup;