-- ==========================================
-- Real-Time Crime Data Analysis
-- Member 6: Normalized Crime Database Schema
-- PostgreSQL 17
-- ==========================================

-- 1. Staging table: receives the original CSV data
CREATE TABLE IF NOT EXISTS stg_crimes (
    dr_no TEXT,
    date_rptd TEXT,
    date_occ TEXT,
    time_occ TEXT,
    area_code TEXT,
    area_name TEXT,
    rpt_dist_no TEXT,
    part_1_2 TEXT,
    crm_cd TEXT,
    crm_cd_desc TEXT,
    mocodes TEXT,
    vict_age TEXT,
    vict_sex TEXT,
    vict_descent TEXT,
    premis_cd TEXT,
    premis_desc TEXT,
    weapon_used_cd TEXT,
    weapon_desc TEXT,
    status TEXT,
    status_desc TEXT,
    crm_cd_1 TEXT,
    crm_cd_2 TEXT,
    crm_cd_3 TEXT,
    crm_cd_4 TEXT,
    location TEXT,
    cross_street TEXT,
    lat TEXT,
    lon TEXT
);

-- 2. Dimension tables

CREATE TABLE IF NOT EXISTS dim_area (
    area_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    area_code INTEGER NOT NULL UNIQUE,
    area_name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_crime_type (
    crime_type_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    crime_code INTEGER NOT NULL UNIQUE,
    crime_description TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_premise (
    premise_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    premise_code INTEGER,
    premise_description TEXT,
    UNIQUE NULLS NOT DISTINCT (premise_code, premise_description)
);

CREATE TABLE IF NOT EXISTS dim_weapon (
    weapon_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    weapon_code INTEGER,
    weapon_description TEXT,
    UNIQUE NULLS NOT DISTINCT (weapon_code, weapon_description)
);

CREATE TABLE IF NOT EXISTS dim_status (
    status_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    status_code TEXT NOT NULL UNIQUE,
    status_description TEXT
);

CREATE TABLE IF NOT EXISTS dim_victim_profile (
    victim_profile_id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    victim_age INTEGER,
    victim_sex TEXT,
    victim_descent TEXT,
    UNIQUE NULLS NOT DISTINCT (victim_age, victim_sex, victim_descent),
    CHECK (victim_age IS NULL OR victim_age BETWEEN 1 AND 120)
);

-- 3. Main crime fact table

CREATE TABLE IF NOT EXISTS crimes (
    dr_no BIGINT PRIMARY KEY,
    date_reported TIMESTAMP,
    date_occurred TIMESTAMP,
    time_occurred INTEGER,
    area_id INTEGER REFERENCES dim_area(area_id),
    reporting_district INTEGER,
    part_1_2 SMALLINT,
    crime_type_id INTEGER REFERENCES dim_crime_type(crime_type_id),
    mocodes TEXT,
    victim_profile_id INTEGER REFERENCES dim_victim_profile(victim_profile_id),
    premise_id INTEGER REFERENCES dim_premise(premise_id),
    weapon_id INTEGER REFERENCES dim_weapon(weapon_id),
    status_id INTEGER REFERENCES dim_status(status_id),
    location TEXT,
    cross_street TEXT,
    latitude NUMERIC(9,6),
    longitude NUMERIC(9,6),
    CHECK (time_occurred IS NULL OR
           (time_occurred BETWEEN 0 AND 2359
            AND time_occurred % 100 < 60)),
    CHECK (part_1_2 IS NULL OR part_1_2 IN (1, 2)),
    CHECK (latitude IS NULL OR latitude BETWEEN -90 AND 90),
    CHECK (longitude IS NULL OR longitude BETWEEN -180 AND 180)
);

-- 4. Additional crime codes (Crm Cd 1 to Crm Cd 4)

CREATE TABLE IF NOT EXISTS crime_related_codes (
    dr_no BIGINT NOT NULL REFERENCES crimes(dr_no) ON DELETE CASCADE,
    crime_code INTEGER NOT NULL,
    code_position SMALLINT NOT NULL CHECK (code_position BETWEEN 1 AND 4),
    PRIMARY KEY (dr_no, code_position)
);

-- 5. Indexes for common analysis and joins

CREATE INDEX IF NOT EXISTS idx_crimes_date_occurred
    ON crimes(date_occurred);

CREATE INDEX IF NOT EXISTS idx_crimes_area
    ON crimes(area_id);

CREATE INDEX IF NOT EXISTS idx_crimes_type
    ON crimes(crime_type_id);

CREATE INDEX IF NOT EXISTS idx_crimes_status
    ON crimes(status_id);

CREATE INDEX IF NOT EXISTS idx_related_crime_code
    ON crime_related_codes(crime_code);

