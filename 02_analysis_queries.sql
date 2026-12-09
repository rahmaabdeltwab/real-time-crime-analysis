
-- ==========================================
-- Real-Time Crime Data Analysis
-- Member 6: Database & SQL
-- Analysis Queries
-- ==========================================


-- 1. Total Crimes by Crime Type
SELECT
    crime_type,
    SUM(total)::BIGINT AS total_crimes
FROM crime_by_type_window
GROUP BY crime_type
ORDER BY total_crimes DESC, crime_type;


-- 2. Total Crimes by Area
SELECT
    area_name,
    SUM(total)::BIGINT AS total_crimes
FROM crime_by_area_window
GROUP BY area_name
ORDER BY total_crimes DESC, area_name;


-- 3. Total Crimes by Hour
SELECT
    hour,
    SUM(total)::BIGINT AS total_crimes
FROM crime_by_hour_window
GROUP BY hour
ORDER BY hour;


-- 4. Top 5 Crime Types
SELECT
    crime_type,
    SUM(total)::BIGINT AS total_crimes
FROM crime_by_type_window
GROUP BY crime_type
ORDER BY total_crimes DESC, crime_type
LIMIT 5;


-- 5. Top 5 Areas with Most Crimes
SELECT
    area_name,
    SUM(total)::BIGINT AS total_crimes
FROM crime_by_area_window
GROUP BY area_name
ORDER BY total_crimes DESC, area_name
LIMIT 5;


-- 6. Top 3 Hours with Highest Crime Activity
SELECT
    hour,
    SUM(total)::BIGINT AS total_crimes
FROM crime_by_hour_window
GROUP BY hour
ORDER BY total_crimes DESC, hour
LIMIT 3;


-- 7. Total Number of Stored Window Results
SELECT
    'crime_by_type_window' AS table_name,
    COUNT(*) AS records_count
FROM crime_by_type_window

UNION ALL

SELECT
    'crime_by_area_window',
    COUNT(*)
FROM crime_by_area_window

UNION ALL

SELECT
    'crime_by_hour_window',
    COUNT(*)
FROM crime_by_hour_window;


-- 8. Latest Window in Crime Analysis
SELECT
    MAX(window_end) AS latest_window_end
FROM crime_by_type_window;
