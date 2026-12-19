{{ config(
    materialized='incremental',
    unique_key='flight_sk',
    incremental_strategy='merge',
    views_enabled=false
) }}

WITH source_data AS (

    SELECT
        icao24,
        time_position,
        last_contact,
        longitude,
        latitude,
        baro_altitude,
        on_ground,
        velocity,
        true_track,
        vertical_rate,
        geo_altitude,
        squawk,
        spi,
        position_source,

        FROM_UNIXTIME(last_contact)
            AT TIME ZONE 'Asia/Manila'
            AS flight_timestamp,

        CAST(
            FROM_UNIXTIME(last_contact)
                AT TIME ZONE 'Asia/Manila'
            AS DATE
        ) AS flight_date

    FROM {{ source('opensky_silver', 'streaming_clean') }}

    WHERE icao24 IS NOT NULL
        AND last_contact IS NOT NULL
        AND on_ground IS NOT NULL

),

fact_data AS (

    SELECT
        ROW_NUMBER() OVER (
            ORDER BY
                s.icao24,
                s.last_contact,
                s.time_position
        ) AS flight_sk,

        a.aircraft_sk,
        d.date_key,

        s.icao24,

        s.time_position,
        s.last_contact,
        s.flight_timestamp,

        s.longitude,
        s.latitude,
        s.baro_altitude,

        s.on_ground,
        s.velocity,
        s.true_track,
        s.vertical_rate,
        s.geo_altitude,

        s.squawk,
        s.spi,
        s.position_source

    FROM source_data s

    LEFT JOIN {{ ref('dim_aircraft') }} a
        ON TRIM(s.icao24) = a.aircraft_id
       AND s.flight_date >= a.effective_date
       AND s.flight_date <= a.end_date

    LEFT JOIN {{ ref('dim_flight_date') }} d
        ON s.flight_date = d.flight_date

)

SELECT *
FROM fact_data
