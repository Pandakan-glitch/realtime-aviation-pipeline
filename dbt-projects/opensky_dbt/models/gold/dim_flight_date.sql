{{ config(
    materialized='table',
    views_enabled=false
) }}

WITH flight_dates AS (

    SELECT DISTINCT
        CAST(
            FROM_UNIXTIME(last_contact)
                AT TIME ZONE 'Asia/Manila'
            AS DATE
        ) AS flight_date

    FROM {{ source('opensky_silver', 'streaming_clean') }}

    WHERE last_contact IS NOT NULL

)

SELECT
    ROW_NUMBER() OVER (
        ORDER BY flight_date
    ) AS date_key,

    flight_date,

    YEAR(flight_date) AS year,
    MONTH(flight_date) AS month,
    DAY(flight_date) AS day,

    DAY_OF_WEEK(flight_date) AS day_of_week

FROM flight_dates
