-- ==========================================
-- 05 - Crime Data KPIs and Insights
-- ==========================================

-- KPI 1: Total number of crime records
SELECT COUNT(*) AS total_crimes FROM crimes;

-- KPI 2: Top 10 crime types
SELECT ct.crime_description AS crime_type, COUNT(*) AS total_crimes
FROM crimes c
JOIN dim_crime_type ct ON c.crime_type_id = ct.crime_type_id
GROUP BY ct.crime_description
ORDER BY total_crimes DESC
LIMIT 10;

-- KPI 3: Crimes by area
SELECT a.area_name, COUNT(*) AS total_crimes
FROM crimes c
JOIN dim_area a ON c.area_id = a.area_id
GROUP BY a.area_name
ORDER BY total_crimes DESC;

-- KPI 4: Crimes by hour
SELECT (time_occurred / 100) AS crime_hour, COUNT(*) AS total_crimes
FROM crimes
WHERE time_occurred IS NOT NULL
GROUP BY (time_occurred / 100)
ORDER BY crime_hour;

-- KPI 5: Crime status distribution
SELECT s.status_description, COUNT(*) AS total_crimes
FROM crimes c
JOIN dim_status s ON c.status_id = s.status_id
GROUP BY s.status_description
ORDER BY total_crimes DESC;

-- KPI 6: Victim demographics
SELECT v.victim_sex, COUNT(*) AS total_records,
       ROUND(AVG(v.victim_age), 2) AS average_age
FROM crimes c
JOIN dim_victim_profile v ON c.victim_profile_id = v.victim_profile_id
GROUP BY v.victim_sex
ORDER BY total_records DESC;

-- KPI 7: Most reported weapon types
SELECT w.weapon_description, COUNT(*) AS total_crimes
FROM crimes c
JOIN dim_weapon w ON c.weapon_id = w.weapon_id
WHERE w.weapon_description IS NOT NULL
GROUP BY w.weapon_description
ORDER BY total_crimes DESC
LIMIT 10;

-- KPI 8: Crimes by premise type
SELECT p.premise_description, COUNT(*) AS total_crimes
FROM crimes c
JOIN dim_premise p ON c.premise_id = p.premise_id
WHERE p.premise_description IS NOT NULL
GROUP BY p.premise_description
ORDER BY total_crimes DESC
LIMIT 10;

-- KPI 9: Crimes by year
SELECT EXTRACT(YEAR FROM date_occurred)::INTEGER AS crime_year,
       COUNT(*) AS total_crimes
FROM crimes
WHERE date_occurred IS NOT NULL
GROUP BY crime_year
ORDER BY crime_year;

-- KPI 10: Records with valid geographic coordinates
-- Exclude the (0,0) placeholder location
SELECT COUNT(*) AS records_with_coordinates
FROM crimes
WHERE latitude IS NOT NULL
  AND longitude IS NOT NULL
  AND latitude <> 0
  AND longitude <> 0;

-- KPI 11: Arrest rate and clearance rate
-- Arrest = AA + JA; Cleared = AA + JA + AO + JO
SELECT
    COUNT(*) AS total_crimes,
    COUNT(*) FILTER (WHERE st.status_code IN ('AA', 'JA')) AS arrests,
    ROUND(100.0 * COUNT(*) FILTER (WHERE st.status_code IN ('AA', 'JA')) / COUNT(*), 2) AS arrest_rate_pct,
    COUNT(*) FILTER (WHERE st.status_code IN ('AA', 'JA', 'AO', 'JO')) AS cleared,
    ROUND(100.0 * COUNT(*) FILTER (WHERE st.status_code IN ('AA', 'JA', 'AO', 'JO')) / COUNT(*), 2) AS clearance_rate_pct
FROM crimes c
JOIN dim_status st ON c.status_id = st.status_id;
