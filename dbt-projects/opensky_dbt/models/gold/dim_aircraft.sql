
{{ config(
    materialized='table',
    views_enabled=false
) }}

WITH source_aircraft_dates AS (

    SELECT
        TRIM(icao24) AS aircraft_id,
        NULLIF(TRIM(callsign), '') AS callsign,
        TRIM(origin_country) AS origin_country,

        MIN(
            CAST(
                FROM_UNIXTIME(last_contact)
                    AT TIME ZONE 'Asia/Manila'
                AS DATE
            )
        ) AS effective_date

    FROM {{ source('opensky_silver', 'streaming_clean') }}

    WHERE icao24 IS NOT NULL
      AND TRIM(icao24) <> ''
      AND last_contact IS NOT NULL
      AND origin_country IS NOT NULL
      AND TRIM(origin_country) <> ''

    GROUP BY
        TRIM(icao24),
        NULLIF(TRIM(callsign), ''),
        TRIM(origin_country)

),

aircraft_timeline AS (

    SELECT
        aircraft_id,
        callsign,
        origin_country,
        effective_date,

        LEAD(effective_date) OVER (
            PARTITION BY aircraft_id
            ORDER BY effective_date, callsign NULLS FIRST,
                     origin_country
        ) AS next_effective_date

    FROM source_aircraft_dates

),

aircraft_history AS (

    SELECT
        ROW_NUMBER() OVER (
            ORDER BY aircraft_id, effective_date, callsign NULLS FIRST,
                     origin_country
        ) AS aircraft_sk,

        aircraft_id,
        callsign,
        origin_country,
        effective_date,

        COALESCE(
            DATE_ADD('day', -1, next_effective_date),
            DATE '9999-12-31'
        ) AS end_date,

        next_effective_date IS NULL AS is_current

    FROM aircraft_timeline

)

SELECT
    aircraft_sk,
    aircraft_id,
    callsign,
    origin_country,
    effective_date,
    end_date,
    is_current

FROM aircraft_history
