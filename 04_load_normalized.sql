-- ==========================================
-- Load CSV staging data into normalized tables
-- ==========================================

-- 1. Load dimensions

INSERT INTO dim_area (area_code, area_name)
SELECT DISTINCT ON (area_code::INTEGER)
    area_code::INTEGER,
    TRIM(area_name)
FROM stg_crimes
WHERE area_code ~ '^[0-9]+$'
  AND NULLIF(TRIM(area_name), '') IS NOT NULL
ORDER BY area_code::INTEGER, area_name
ON CONFLICT (area_code) DO NOTHING;


INSERT INTO dim_crime_type (crime_code, crime_description)
SELECT DISTINCT ON (crm_cd::INTEGER)
    crm_cd::INTEGER,
    TRIM(crm_cd_desc)
FROM stg_crimes
WHERE crm_cd ~ '^[0-9]+$'
  AND NULLIF(TRIM(crm_cd_desc), '') IS NOT NULL
ORDER BY crm_cd::INTEGER, crm_cd_desc
ON CONFLICT (crime_code) DO NOTHING;


INSERT INTO dim_premise (premise_code, premise_description)
SELECT DISTINCT
    CASE WHEN premis_cd ~ '^[0-9]+$'
         THEN premis_cd::INTEGER END,
    NULLIF(TRIM(premis_desc), '')
FROM stg_crimes
ON CONFLICT DO NOTHING;


INSERT INTO dim_weapon (weapon_code, weapon_description)
SELECT DISTINCT
    CASE WHEN weapon_used_cd ~ '^[0-9]+$'
         THEN weapon_used_cd::INTEGER END,
    NULLIF(TRIM(weapon_desc), '')
FROM stg_crimes
ON CONFLICT DO NOTHING;


INSERT INTO dim_status (status_code, status_description)
SELECT DISTINCT
    TRIM(status),
    NULLIF(TRIM(status_desc), '')
FROM stg_crimes
WHERE NULLIF(TRIM(status), '') IS NOT NULL
ON CONFLICT (status_code) DO NOTHING;


INSERT INTO dim_victim_profile
    (victim_age, victim_sex, victim_descent)
SELECT DISTINCT
    CASE WHEN vict_age ~ '^-?[0-9]+$'
              AND vict_age::INTEGER BETWEEN 1 AND 120
         THEN vict_age::INTEGER END,
    NULLIF(TRIM(vict_sex), ''),
    NULLIF(TRIM(vict_descent), '')
FROM stg_crimes
ON CONFLICT DO NOTHING;


-- 2. Load main crime records

INSERT INTO crimes (
    dr_no, date_reported, date_occurred, time_occurred,
    area_id, reporting_district, part_1_2, crime_type_id,
    mocodes, victim_profile_id, premise_id, weapon_id,
    status_id, location, cross_street, latitude, longitude
)
SELECT
    s.dr_no::BIGINT,

    CASE WHEN s.date_rptd ~
        '^[0-9]{4} [A-Za-z]{3} [0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} (AM|PM)$'
        THEN TO_TIMESTAMP(s.date_rptd, 'YYYY Mon DD HH12:MI:SS AM')::TIMESTAMP
    END,

    CASE WHEN s.date_occ ~
        '^[0-9]{4} [A-Za-z]{3} [0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} (AM|PM)$'
        THEN TO_TIMESTAMP(s.date_occ, 'YYYY Mon DD HH12:MI:SS AM')::TIMESTAMP
    END,

    CASE WHEN s.time_occ ~ '^[0-9]{1,4}$'
              AND s.time_occ::INTEGER BETWEEN 0 AND 2359
              AND s.time_occ::INTEGER % 100 < 60
         THEN s.time_occ::INTEGER END,

    a.area_id,

    CASE WHEN s.rpt_dist_no ~ '^[0-9]+$'
         THEN s.rpt_dist_no::INTEGER END,

    CASE WHEN s.part_1_2 IN ('1', '2')
         THEN s.part_1_2::SMALLINT END,

    ct.crime_type_id,
    NULLIF(TRIM(s.mocodes), ''),
    vp.victim_profile_id,
    p.premise_id,
    w.weapon_id,
    st.status_id,
    NULLIF(TRIM(s.location), ''),
    NULLIF(TRIM(s.cross_street), ''),

    CASE WHEN s.lat ~ '^-?[0-9]+(\.[0-9]+)?$'
         THEN s.lat::NUMERIC END,

    CASE WHEN s.lon ~ '^-?[0-9]+(\.[0-9]+)?$'
         THEN s.lon::NUMERIC END

FROM stg_crimes s

LEFT JOIN dim_area a
    ON a.area_code = CASE WHEN s.area_code ~ '^[0-9]+$'
                          THEN s.area_code::INTEGER END

LEFT JOIN dim_crime_type ct
    ON ct.crime_code = CASE WHEN s.crm_cd ~ '^[0-9]+$'
                            THEN s.crm_cd::INTEGER END

LEFT JOIN dim_premise p
    ON p.premise_code IS NOT DISTINCT FROM
       CASE WHEN s.premis_cd ~ '^[0-9]+$'
            THEN s.premis_cd::INTEGER END
   AND p.premise_description IS NOT DISTINCT FROM
       NULLIF(TRIM(s.premis_desc), '')

LEFT JOIN dim_weapon w
    ON w.weapon_code IS NOT DISTINCT FROM
       CASE WHEN s.weapon_used_cd ~ '^[0-9]+$'
            THEN s.weapon_used_cd::INTEGER END
   AND w.weapon_description IS NOT DISTINCT FROM
       NULLIF(TRIM(s.weapon_desc), '')

LEFT JOIN dim_status st
    ON st.status_code = TRIM(s.status)

LEFT JOIN dim_victim_profile vp
    ON vp.victim_age IS NOT DISTINCT FROM
       CASE WHEN s.vict_age ~ '^-?[0-9]+$'
                  AND s.vict_age::INTEGER BETWEEN 1 AND 120
            THEN s.vict_age::INTEGER END
   AND vp.victim_sex IS NOT DISTINCT FROM NULLIF(TRIM(s.vict_sex), '')
   AND vp.victim_descent IS NOT DISTINCT FROM NULLIF(TRIM(s.vict_descent), '')

WHERE s.dr_no ~ '^[0-9]+$'
ON CONFLICT (dr_no) DO NOTHING;


-- 3. Load additional crime codes

INSERT INTO crime_related_codes (dr_no, crime_code, code_position)
SELECT
    s.dr_no::BIGINT,
    v.code_text::INTEGER,
    v.position
FROM stg_crimes s
JOIN crimes c ON c.dr_no = s.dr_no::BIGINT
CROSS JOIN LATERAL (
    VALUES
        (s.crm_cd_1, 1),
        (s.crm_cd_2, 2),
        (s.crm_cd_3, 3),
        (s.crm_cd_4, 4)
) AS v(code_text, position)
WHERE s.dr_no ~ '^[0-9]+$'
  AND v.code_text ~ '^[0-9]+$'
ON CONFLICT DO NOTHING;

