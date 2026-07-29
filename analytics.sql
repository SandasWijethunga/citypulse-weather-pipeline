-- =========================================================
-- CityPulse analytics queries
-- Run against the warehouse schema after transform_weather has
-- populated fact_weather_hourly / fact_weather_daily.
-- =========================================================

-- 1. Hottest and coldest city on each day
SELECT
    reading_date,
    (ARRAY_AGG(city_name ORDER BY max_temperature_c DESC))[1]  AS hottest_city,
    MAX(max_temperature_c)                                     AS hottest_temp_c,
    (ARRAY_AGG(city_name ORDER BY min_temperature_c ASC))[1]   AS coldest_city,
    MIN(min_temperature_c)                                     AS coldest_temp_c
FROM warehouse.fact_weather_daily d
JOIN warehouse.dim_city c USING (city_id)
GROUP BY reading_date
ORDER BY reading_date;


-- 2. Each city's average daily temperature range (max - min)
SELECT
    c.city_name,
    ROUND(AVG(d.max_temperature_c - d.min_temperature_c)::numeric, 2) AS avg_daily_temp_range_c
FROM warehouse.fact_weather_daily d
JOIN warehouse.dim_city c USING (city_id)
GROUP BY c.city_name
ORDER BY avg_daily_temp_range_c DESC;


-- 3. City with the most total precipitation over the collection period
SELECT
    c.city_name,
    ROUND(SUM(d.total_precipitation_mm)::numeric, 2) AS total_precipitation_mm
FROM warehouse.fact_weather_daily d
JOIN warehouse.dim_city c USING (city_id)
GROUP BY c.city_name
ORDER BY total_precipitation_mm DESC
LIMIT 1;


-- 4. Windiest city on average
SELECT
    c.city_name,
    ROUND(AVG(h.wind_speed_kmh)::numeric, 2) AS avg_wind_speed_kmh
FROM warehouse.fact_weather_hourly h
JOIN warehouse.dim_city c USING (city_id)
GROUP BY c.city_name
ORDER BY avg_wind_speed_kmh DESC
LIMIT 1;


-- 5. Hours of each weather category recorded, per city
SELECT
    c.city_name,
    h.weather_category,
    COUNT(*) AS hours_recorded
FROM warehouse.fact_weather_hourly h
JOIN warehouse.dim_city c USING (city_id)
GROUP BY c.city_name, h.weather_category
ORDER BY c.city_name, hours_recorded DESC;
