-- ==========================================
-- 06 - Database Integrity Tests
-- ==========================================

-- Test 1: Check duplicate crime records
SELECT dr_no, COUNT(*) AS duplicate_count
FROM crimes
GROUP BY dr_no
HAVING COUNT(*) > 1;

-- Test 2: Check missing dimension references
SELECT
    COUNT(*) FILTER (WHERE area_id IS NULL) AS missing_area,
    COUNT(*) FILTER (WHERE crime_type_id IS NULL) AS missing_crime_type,
    COUNT(*) FILTER (WHERE victim_profile_id IS NULL) AS missing_victim_profile,
    COUNT(*) FILTER (WHERE status_id IS NULL) AS missing_status
FROM crimes;

-- Test 3: Check orphan related crime codes
SELECT COUNT(*) AS orphan_related_codes
FROM crime_related_codes r
LEFT JOIN crimes c ON r.dr_no = c.dr_no
WHERE c.dr_no IS NULL;

-- Test 4: Verify CHECK constraints safely
BEGIN;

DO $$
BEGIN
    BEGIN
        INSERT INTO dim_victim_profile (victim_age, victim_sex, victim_descent)
        VALUES (150, 'TEST', 'TEST');
        RAISE EXCEPTION 'TEST FAILED: Invalid age was accepted';
    EXCEPTION
        WHEN check_violation THEN
            RAISE NOTICE 'PASS: Invalid victim age was rejected';
    END;

    BEGIN
        INSERT INTO crimes (dr_no, time_occurred)
        VALUES (999999999999, 2460);
        RAISE EXCEPTION 'TEST FAILED: Invalid time was accepted';
    EXCEPTION
        WHEN check_violation THEN
            RAISE NOTICE 'PASS: Invalid crime time was rejected';
    END;
END $$;

ROLLBACK;

-- Test 5: UPDATE a record (rolled back afterwards)
BEGIN;

DO $$
DECLARE
    v_dr BIGINT;
    v_old INTEGER;
    v_new INTEGER;
BEGIN
    SELECT dr_no, status_id INTO v_dr, v_old
    FROM crimes ORDER BY dr_no LIMIT 1;

    SELECT status_id INTO v_new
    FROM dim_status
    WHERE status_id <> v_old
    ORDER BY status_id LIMIT 1;

    UPDATE crimes SET status_id = v_new WHERE dr_no = v_dr;

    IF (SELECT status_id FROM crimes WHERE dr_no = v_dr) <> v_new THEN
        RAISE EXCEPTION 'TEST FAILED: UPDATE did not change the status';
    END IF;

    RAISE NOTICE 'PASS: UPDATE changed the crime status';
END $$;

ROLLBACK;

-- Test 6: DELETE a crime and check CASCADE
BEGIN;

DO $$
DECLARE
    v_dr BIGINT;
BEGIN
    SELECT dr_no INTO v_dr
    FROM crime_related_codes ORDER BY dr_no LIMIT 1;

    DELETE FROM crimes WHERE dr_no = v_dr;

    IF EXISTS (SELECT 1 FROM crimes WHERE dr_no = v_dr)
       OR EXISTS (SELECT 1 FROM crime_related_codes WHERE dr_no = v_dr) THEN
        RAISE EXCEPTION 'TEST FAILED: DELETE / CASCADE did not remove the records';
    END IF;

    RAISE NOTICE 'PASS: DELETE removed the crime and its related codes';
END $$;

ROLLBACK;

-- Test 7: Foreign key and primary key violations are rejected
BEGIN;

DO $$
BEGIN
    BEGIN
        INSERT INTO crimes (dr_no, area_id) VALUES (999999999998, -1);
        RAISE EXCEPTION 'TEST FAILED: Invalid area_id was accepted';
    EXCEPTION
        WHEN foreign_key_violation THEN
            RAISE NOTICE 'PASS: Invalid foreign key was rejected';
    END;

    BEGIN
        INSERT INTO crimes (dr_no)
        SELECT dr_no FROM crimes ORDER BY dr_no LIMIT 1;
        RAISE EXCEPTION 'TEST FAILED: Duplicate dr_no was accepted';
    EXCEPTION
        WHEN unique_violation THEN
            RAISE NOTICE 'PASS: Duplicate dr_no was rejected';
    END;
END $$;

ROLLBACK;

-- Test 8: UPSERT and constraints on Spark window tables
BEGIN;

DO $$
DECLARE
    v_total BIGINT;
BEGIN
    INSERT INTO crime_by_type_window (window_start, window_end, crime_type, total)
    VALUES ('2000-01-01 00:00', '2000-01-01 00:01', 'TEST CRIME', 5)
    ON CONFLICT (window_start, window_end, crime_type)
    DO UPDATE SET total = EXCLUDED.total;

    INSERT INTO crime_by_type_window (window_start, window_end, crime_type, total)
    VALUES ('2000-01-01 00:00', '2000-01-01 00:01', 'TEST CRIME', 9)
    ON CONFLICT (window_start, window_end, crime_type)
    DO UPDATE SET total = EXCLUDED.total;

    SELECT total INTO v_total
    FROM crime_by_type_window
    WHERE window_start = '2000-01-01 00:00'
      AND crime_type = 'TEST CRIME';

    IF v_total <> 9 OR (
        SELECT COUNT(*) FROM crime_by_type_window
        WHERE crime_type = 'TEST CRIME'
    ) <> 1 THEN
        RAISE EXCEPTION 'TEST FAILED: UPSERT did not update the existing row';
    END IF;

    RAISE NOTICE 'PASS: UPSERT updated the existing window row';

    BEGIN
        INSERT INTO crime_by_hour_window
        VALUES ('2000-01-01 00:00', '2000-01-01 00:01', 24, 1);
        RAISE EXCEPTION 'TEST FAILED: Invalid hour was accepted';
    EXCEPTION
        WHEN check_violation THEN
            RAISE NOTICE 'PASS: Invalid hour was rejected';
    END;

    BEGIN
        INSERT INTO crime_by_area_window
        VALUES ('2000-01-01 00:00', '2000-01-01 00:01', 'TEST', -1);
        RAISE EXCEPTION 'TEST FAILED: Negative total was accepted';
    EXCEPTION
        WHEN check_violation THEN
            RAISE NOTICE 'PASS: Negative total was rejected';
    END;
END $$;

ROLLBACK;
