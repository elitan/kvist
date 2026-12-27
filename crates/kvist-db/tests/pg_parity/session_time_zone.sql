-- exact
-- Which names are zones, and what they are called afterwards.
SET timezone = 'europe/stockholm'
SELECT current_setting('timezone')
SET TIME ZONE 'America/New_York'
SELECT current_setting('TimeZone')
SET timezone = '+02:00'
SELECT current_setting('timezone'), '2026-07-01 12:00'::timestamptz
SET timezone = '-05'
SELECT current_setting('timezone'), '2026-07-01 12:00'::timestamptz
SET timezone = 'UTC+2'
SELECT current_setting('timezone'), '2026-07-01 12:00'::timestamptz, to_char('2026-07-01 12:00'::timestamptz, 'TZ OF')
SET timezone = 'GMT-5'
SELECT current_setting('timezone'), '2026-07-01 12:00'::timestamptz
SET timezone = '<+0330>-03:30'
SELECT current_setting('timezone'), '2026-07-01 12:00'::timestamptz, to_char('2026-07-01 12:00'::timestamptz, 'TZ OF')
SET TIME ZONE INTERVAL '+02:00' HOUR TO MINUTE
SELECT current_setting('timezone'), '2026-07-01 12:00'::timestamptz
SET TIME ZONE 2
SELECT current_setting('timezone'), '2026-07-01 12:00'::timestamptz
SET TIME ZONE -3.5
SELECT current_setting('timezone'), '2026-07-01 12:00'::timestamptz
SET timezone = 'EST5EDT'
SELECT current_setting('timezone'), '2026-07-01 12:00'::timestamptz
SET timezone = 'Foo/Bar'
SET TIME ZONE 'PST'
SET timezone = 'UTC+168'
SET timezone = ''
SELECT set_config('timezone', 'Mars/Base', false)
-- A failed SET changes nothing.
SELECT current_setting('timezone'), '2026-01-01 12:00'::timestamptz
-- SHOW and what RESET goes back to are in kvist-wire/tests/protocol.rs.
SELECT set_config('timezone', 'Asia/Kolkata', false)
SELECT '2026-07-01 12:00'::timestamptz
SET TIME ZONE 'UTC'
SELECT '2026-07-01 12:00'::timestamptz
-- What a transaction sets.
BEGIN; SET LOCAL timezone = 'Asia/Tokyo'; SELECT '2026-07-01 12:00+00'::timestamptz; COMMIT
SELECT '2026-07-01 12:00+00'::timestamptz
BEGIN; SET timezone = 'Asia/Tokyo'; ROLLBACK
SELECT '2026-07-01 12:00+00'::timestamptz

-- Input and output.
SET timezone = 'Europe/Stockholm'
SELECT extract(epoch FROM '2026-07-01 12:00:00'::timestamptz), extract(epoch FROM '2026-01-01 12:00:00'::timestamptz)
SELECT '2026-07-01 12:00:00'::timestamptz, '2026-07-01 12:00:00.123456'::timestamptz, '2026-07-01'::timestamptz, '2026-07-01 24:00'::timestamptz
SELECT '2026-07-01 12:00Z'::timestamptz, '2026-07-01 12:00-07'::timestamptz, '2026-07-01 12:00+05:30'::timestamptz, '2026-07-01T12:00:00+0230'::timestamptz
SELECT '2026-07-01 12:00 UTC'::timestamptz, '2026-07-01 12:00 PST'::timestamptz, '2026-07-01 12:00 CEST'::timestamptz, '2026-07-01 12:00 CET'::timestamptz
SELECT 'infinity'::timestamptz, '-infinity'::timestamptz, 'infinity'::timestamptz::timestamp, '-infinity'::timestamp::timestamptz, 'infinity'::timestamptz::date, 'infinity'::date::timestamptz
SELECT 'infinity'::timestamptz AT TIME ZONE 'Asia/Tokyo', date_trunc('day', 'infinity'::timestamptz), extract(hour FROM 'infinity'::timestamptz), extract(epoch FROM '-infinity'::timestamptz)
SELECT 'infinity'::timestamptz + interval '1 day', to_jsonb('infinity'::timestamptz), 'infinity'::timestamptz > now()
-- Clocks go forward: 02:30 does not exist. Clocks go back: 02:30 is there twice.
SELECT '2026-03-29 01:59:59'::timestamptz, '2026-03-29 02:30'::timestamptz, '2026-03-29 03:00'::timestamptz
SELECT '2026-10-25 01:59:59'::timestamptz, '2026-10-25 02:30'::timestamptz, '2026-10-25 02:30+02'::timestamptz, '2026-10-25 03:00'::timestamptz
SELECT '1800-01-01 12:00'::timestamptz, '1850-07-01 12:00 BC'::timestamptz, '1916-07-01 12:00'::timestamptz, '1943-07-01 12:00'::timestamptz
SELECT '2099-07-01 12:00'::timestamptz, '2100-01-01 00:30'::timestamptz, '2101-07-01 12:00'::timestamptz, '9999-12-31 12:00'::timestamptz
SELECT '2400-03-26 01:59'::timestamptz, '2400-03-26 03:00'::timestamptz, '2400-10-29 02:59:59'::timestamptz, '100000-08-01 12:00'::timestamptz
SELECT '4714-11-24 00:00 BC'::timestamptz
SELECT '4714-11-24 00:00+00 BC'::timestamptz

-- Casts.
SELECT '2026-07-01 22:30+00'::timestamptz::timestamp, '2026-07-01 22:30+00'::timestamptz::date, '2026-07-01 22:30+00'::timestamptz::time, '2026-07-01 22:30+00'::timestamptz::timetz
SELECT '2026-01-01 22:30+00'::timestamptz::timestamp, '2026-01-01 23:30+00'::timestamptz::date, '2026-01-01 22:30+00'::timestamptz::time, '2026-01-01 22:30+00'::timestamptz::timetz
SELECT '2026-07-01 12:00'::timestamp::timestamptz, '2026-07-01'::date::timestamptz, '2026-03-29 02:30'::timestamp::timestamptz, '2026-10-25 02:30'::timestamp::timestamptz
SELECT '2026-07-01 12:00+00'::timestamp, '2026-07-01 23:00+00'::date, '2026-07-01 12:00+00'::time, '2026-07-01 12:00'::timetz, '2026-01-01 12:00'::timetz
SELECT '2026-07-01 12:00+00'::timestamptz::text, ARRAY['2026-07-01 12:00+00'::timestamptz], ROW('2026-07-01 12:00+00'::timestamptz), 'at ' || '2026-07-01 12:00+00'::timestamptz
SELECT '{2026-07-01 12:00,2026-01-01 12:00}'::timestamptz[], '{2026-07-01 12:00+00}'::timestamptz[]::date[]
SELECT to_jsonb('2026-07-01 12:00+00'::timestamptz), to_jsonb('2026-07-01 12:00+00'::timestamptz::timestamp), jsonb_build_object('at', '2026-01-01 12:00+00'::timestamptz), jsonb_build_array('2026-07-01'::date::timestamptz)
SELECT '12:00'::timetz = '12:00'::time, '12:00'::time::timetz = '12:00'::time

-- What is in a time.
SELECT extract(epoch FROM t), extract(hour FROM t), extract(day FROM t), extract(dow FROM t), extract(isodow FROM t), extract(doy FROM t), extract(week FROM t), extract(month FROM t), extract(year FROM t), extract(quarter FROM t) FROM (VALUES ('2026-07-05 22:30+00'::timestamptz), ('2025-12-31 23:30+00'), ('2026-06-30 21:59:59.5+00')) v(t)
SELECT extract(timezone FROM t), extract(timezone_hour FROM t), extract(timezone_minute FROM t), date_part('hour', t) FROM (VALUES ('2026-07-01 12:00+00'::timestamptz), ('2026-01-01 12:00+00')) v(t)
SELECT extract(epoch FROM '2026-07-01 12:00'::timestamp), extract(epoch FROM '2026-07-01'::date), extract(hour FROM '2026-07-01 12:00'::timestamp)
SELECT date_trunc('hour', t), date_trunc('day', t), date_trunc('week', t), date_trunc('month', t), date_trunc('year', t) FROM (VALUES ('2026-07-01 22:30+00'::timestamptz), ('2026-10-25 00:30+00'), ('2026-10-25 01:30+00'), ('2026-03-29 12:00+00')) v(t)
SELECT date_trunc('day', '2026-07-01 22:30+00'::timestamptz, 'UTC'), date_trunc('day', '2026-07-01 22:30+00'::timestamptz, 'America/New_York'), date_trunc('hour', '2026-10-25 05:30+00'::timestamptz, 'America/New_York')
SELECT date_trunc('hour', '2026-11-01 05:30+00'::timestamptz, 'America/New_York'), date_trunc('hour', '2026-11-01 06:30+00'::timestamptz, 'America/New_York'), date_trunc('day', '2026-11-01 06:30+00'::timestamptz, 'America/New_York')
SELECT date_trunc('day', '2026-07-01 12:00'::timestamp), date_trunc('month', '2026-07-15'::date)
SELECT date_trunc('eon', '2026-07-01 12:00'::timestamptz, 'UTC')
SELECT to_char(t, 'YYYY-MM-DD HH24:MI:SS TZ tz OF TZH:TZM'), to_char(t, 'Dy DD Mon HH12:MI AM FMOF') FROM (VALUES ('2026-07-01 22:30+00'::timestamptz), ('2026-01-01 23:30+00'), ('1700-01-01 12:00+00')) v(t)
SELECT to_char('2026-07-01'::date, 'YYYY-MM-DD HH24 TZ OF'), to_char('2026-07-01 12:00'::timestamp, 'HH24 [TZ] OF TZH')
SELECT '2026-07-01 12:00+00'::timestamptz AT TIME ZONE 'UTC', '2026-07-01 12:00+00'::timestamptz AT TIME ZONE 'America/New_York', '2026-07-01 12:00'::timestamp AT TIME ZONE 'America/New_York', '2026-07-01 12:00'::timestamp AT TIME ZONE 'UTC'
SELECT '2026-07-01 12:00' AT TIME ZONE 'UTC', '2026-07-01'::date AT TIME ZONE 'UTC', '2026-07-01 12:00' AT TIME ZONE INTERVAL '-08:00'

-- Days of the calendar have 23 or 25 hours when clocks change.
SELECT '2026-03-28 12:00'::timestamptz + interval '1 day', '2026-03-28 12:00'::timestamptz + interval '24 hours', '2026-03-28 02:30'::timestamptz + interval '1 day', '2026-03-30 02:30'::timestamptz - interval '1 day'
SELECT '2026-10-24 12:00'::timestamptz + interval '1 day', '2026-10-24 12:00'::timestamptz + interval '24 hours', '2026-10-24 02:30'::timestamptz + interval '1 day', '2026-10-25 00:30+00'::timestamptz + interval '0'
SELECT '2026-02-28 12:00'::timestamptz + interval '1 month', '2026-03-31 12:00'::timestamptz - interval '1 month', '2026-01-31 12:00'::timestamptz + interval '1 month 1 day 1 hour', '2026-02-28 23:00+00'::timestamptz + interval '1 mon'
SELECT '2026-03-30'::timestamptz - '2026-03-29'::timestamptz, '2026-03-30'::timestamptz - '2026-03-29'::date, '2026-03-30'::date - '2026-03-29'::timestamptz, '2026-03-30'::timestamptz - '2026-03-29'
SELECT '2026-07-01'::date + interval '1 day', '2026-07-01'::date + time '12:00', '2026-07-01'::date + timetz '12:00+00'
SELECT generate_series('2026-03-28'::timestamptz, '2026-03-31', '1 day')
SELECT generate_series('2026-03-28'::date, '2026-03-30'::date, '12 hours')
SELECT generate_series('2026-03-28'::timestamptz, '2026-03-31', '1 day', 'UTC')
SELECT generate_series('2026-03-28'::timestamp, '2026-03-30', '1 day')

-- The clock.
SELECT current_date = now()::date, localtimestamp = now()::timestamp, localtime = now()::time, current_time = now()::timetz, now() = localtimestamp, localtimestamp(0) = date_trunc('second', localtimestamp + interval '0.5 seconds')
SELECT pg_typeof(current_date)::text, pg_typeof(localtimestamp)::text, pg_typeof(localtime)::text, pg_typeof(current_time)::text, pg_typeof(localtimestamp(3))::text
SELECT localtime AS a, localtimestamp AS b, current_time AS c WHERE false
SELECT * FROM (SELECT localtime, localtimestamp, current_time, current_date) t WHERE false

-- Comparisons between times with and without a time zone.
SELECT '2026-07-01'::date = '2026-06-30 22:00+00'::timestamptz, '2026-07-01 12:00'::timestamp = '2026-07-01 10:00+00'::timestamptz, '2026-07-01'::date < '2026-06-30 22:00:01+00'::timestamptz, '2026-07-01 00:00+00'::timestamptz > '2026-07-01'::date
CREATE TABLE t (id int PRIMARY KEY, z timestamptz, l timestamp, d date, UNIQUE (z), UNIQUE (l))
CREATE INDEX t_d ON t (d)
INSERT INTO t VALUES (1, '2026-07-01 12:00', '2026-07-01 12:00', '2026-07-01'), (2, '2026-07-01', '2026-07-01', '2026-07-01'), (3, '2026-10-25 02:30+02', '2026-10-25 02:30', '2026-10-25'), (4, '2026-10-25 02:30', '2026-10-25 01:59:59', '2026-10-24'), (5, 'infinity', 'infinity', 'infinity'), (6, '2026-07-02', '2026-07-02', '2026-07-02')
SELECT * FROM t ORDER BY id
SELECT id FROM t WHERE z = l ORDER BY id
SELECT id FROM t WHERE z = d ORDER BY id
SELECT id FROM t WHERE z = '2026-07-01 12:00'
SELECT id FROM t WHERE z = '2026-07-01'::date
SELECT id FROM t WHERE z >= '2026-07-01' AND z < '2026-07-02' ORDER BY id
SELECT id FROM t WHERE z::date = '2026-07-01' ORDER BY id
SELECT id FROM t WHERE l = '2026-07-01 10:00+00'::timestamptz
SELECT id FROM t WHERE l < '2026-10-25 00:30+00'::timestamptz ORDER BY id
SELECT id FROM t WHERE l >= '2026-10-25 00:30+00'::timestamptz ORDER BY id
SELECT id FROM t WHERE l = '2026-10-25 01:30+00'::timestamptz
SELECT id FROM t WHERE d = '2026-06-30 22:00+00'::timestamptz ORDER BY id
SELECT id FROM t WHERE d > '2026-06-30 22:00+00'::timestamptz ORDER BY id
SELECT id FROM t WHERE d <= '2026-07-01 12:00+00'::timestamptz ORDER BY id
SELECT a.id, b.id FROM t a JOIN t b ON a.z = b.l ORDER BY 1, 2
SELECT a.id, b.id FROM t a JOIN t b ON a.z = b.d ORDER BY 1, 2
SELECT a.id, b.id FROM t a JOIN t b ON a.l = b.d ORDER BY 1, 2
SELECT id FROM t WHERE z IN (SELECT d FROM t) ORDER BY id
SELECT id FROM t WHERE z IN ('2026-07-01', '2026-07-02') ORDER BY id
SELECT date_trunc('day', z) AS day, count(*) FROM t GROUP BY 1 ORDER BY 1
SELECT z AS at, l AS at_local FROM t WHERE id < 5 UNION SELECT d, d FROM t WHERE id < 5 ORDER BY 1, 2
SELECT coalesce(NULL, z, '2026-01-01'), CASE WHEN id = 1 THEN z ELSE '2026-01-01' END, greatest(z, '2027-01-01') FROM t WHERE id < 3 ORDER BY id
SELECT min(z), max(l), count(DISTINCT z::date) FROM t WHERE id < 5
COPY (SELECT id, z, l FROM t WHERE id < 5 ORDER BY id) TO STDOUT
COPY t (id, z) FROM STDIN
< 10\t2026-08-01 12:00\n
< 11\t2026-08-01 12:00+00\n
SELECT id, z FROM t WHERE id > 9 ORDER BY id
UPDATE t SET l = z, d = z WHERE id = 11 RETURNING *
SET timezone = 'America/New_York'
SELECT * FROM t ORDER BY id
SELECT id FROM t WHERE z = l ORDER BY id
SELECT '2026-03-08 02:30'::timestamptz, '2026-11-01 01:30'::timestamptz, '2026-03-07 12:00'::timestamptz + interval '1 day', extract(timezone_hour FROM '2026-07-01 00:00+00'::timestamptz)
SELECT to_char('2026-07-01 00:00+00'::timestamptz, 'YYYY-MM-DD HH24 TZ OF TZH'), '2026-07-01 00:00+00'::timestamptz::date, date_trunc('day', '2026-07-01 00:00+00'::timestamptz)

-- Where the offset has minutes.
SET timezone = 'America/St_Johns'
SELECT t, to_char(t, 'TZ OF TZH TZM'), extract(timezone FROM t), extract(timezone_hour FROM t), extract(timezone_minute FROM t), to_jsonb(t), t::timetz FROM (VALUES ('2026-01-01 12:00'::timestamptz)) v(t)
SET timezone = 'Asia/Shanghai'
SELECT '2026-01-01 12:00 CST'::timestamptz, to_char('2026-01-01 12:00'::timestamptz, 'TZ')
SET timezone = 'Asia/Kolkata'
SELECT '2026-01-01 12:00 IST'::timestamptz, '2026-01-01 12:00'::timestamptz
SET timezone = 'America/Sao_Paulo'
SELECT '2017-10-15 00:00'::timestamptz, '2017-10-15'::date::timestamptz, date_trunc('day', '2017-10-15 12:00'::timestamptz), '2026-01-01 12:00'::timestamptz, to_char('2026-01-01 12:00'::timestamptz, 'TZ')
SET timezone = 'Australia/Lord_Howe'
SELECT '2026-01-01 12:00'::timestamptz, '2026-07-01 12:00'::timestamptz, '2200-07-01 12:00'::timestamptz, '2200-01-01 12:00'::timestamptz

-- What is stored keeps the zone that it was written in.
SET timezone = 'Europe/Stockholm'
CREATE TABLE s (id int PRIMARY KEY, z timestamptz DEFAULT '2026-07-01', l timestamp DEFAULT now(), d date DEFAULT current_date, CHECK (z >= '2026-07-01'), CHECK (l > '2026-01-01'))
CREATE INDEX s_new ON s ((z > '2026-08-01'))
CREATE INDEX s_late ON s (id) WHERE z > '2026-08-01'
CREATE VIEW v AS SELECT id, z FROM s WHERE z > '2026-06-30 23:00' AND l > '2026-01-01' AND z < timestamptz '2030-01-01' AND coalesce(z, '2026-01-01') > '2026-01-02'
SELECT pg_get_viewdef('v'::regclass) LIKE '%2026-06-30 23:00:00+02%' OR pg_get_viewdef('v'::regclass) LIKE '%2026-06-30 21:00:00+00%'
SET timezone = 'America/New_York'
INSERT INTO s (id) VALUES (1)
INSERT INTO s (id, z) VALUES (2, '2026-06-30 18:00')
INSERT INTO s VALUES (3, '2026-06-30 17:59', '2026-07-01', '2026-07-01')
SELECT id, z, l = now()::timestamp, d = current_date FROM s ORDER BY id
SELECT * FROM v ORDER BY id
SELECT count(*) FROM s WHERE l > now()::timestamp - interval '1 minute' AND l <= localtimestamp
-- And what depends on the zone cannot be in an index.
CREATE INDEX ON s ((z::date))
CREATE INDEX ON s ((date_trunc('day', z)))
CREATE INDEX ON s (id) WHERE z > l
CREATE INDEX ON s ((z + interval '1 day'))
CREATE TABLE g (z timestamptz, d date GENERATED ALWAYS AS (z::date) STORED)
CREATE INDEX ON s ((date_trunc('day', z, 'UTC')))
CREATE INDEX ON s (((z AT TIME ZONE 'UTC')::date))
CREATE TABLE g (z timestamptz, d date GENERATED ALWAYS AS ((z AT TIME ZONE 'Europe/Stockholm')::date) STORED)
INSERT INTO g VALUES ('2026-07-01 23:00+00') RETURNING *

-- Functions.
CREATE FUNCTION in_tokyo(t timestamptz) RETURNS text LANGUAGE sql STABLE SET timezone = 'Asia/Tokyo' AS $$ SELECT t::text $$
CREATE FUNCTION tokyo_day(t timestamptz) RETURNS text LANGUAGE plpgsql STABLE SET timezone = 'Asia/Tokyo' AS $$ DECLARE d date := t; BEGIN RETURN d || ' ' || t; END $$
CREATE FUNCTION move() RETURNS text LANGUAGE plpgsql AS $$ DECLARE a text := '2026-07-01 12:00+00'::timestamptz; BEGIN SET LOCAL timezone = 'Asia/Tokyo'; RETURN a || ' ' || '2026-07-01 12:00+00'::timestamptz; END $$
SELECT in_tokyo('2026-07-01 23:00+00'), tokyo_day('2026-07-01 23:00+00'), '2026-07-01 23:00+00'::timestamptz
SELECT move()
SELECT '2026-07-01 23:00+00'::timestamptz

-- Names of zones.
SET timezone = 'utc+2'
SELECT current_setting('timezone'), to_char('2026-07-01 12:00+00'::timestamptz, 'HH24 TZ OF')
SET timezone = 'Etc/UTC'
SELECT setting FROM pg_settings WHERE name = 'TimeZone'
SELECT '2026-07-01 12:00'::timestamptz, to_char('2026-07-01 12:00'::timestamptz, 'TZ')
SET TIME ZONE INTERVAL '90 minutes'
SELECT current_setting('timezone'), '2026-07-01 12:00+00'::timestamptz
SET TIME ZONE INTERVAL '3' HOUR
SELECT current_setting('timezone')
SET TIME ZONE INTERVAL '-08:00' HOUR TO MINUTE
SELECT current_setting('timezone')
SET timezone = 'interval 90 minutes'
SELECT current_setting('timezone')

-- Other times in definitions, and what else depends on the zone.
SET timezone = 'Europe/Stockholm'
SELECT date_trunc('day', '2026-07-01 22:30'::timestamp, 'UTC'), date_trunc('day', '2026-07-01'::date, 'Asia/Tokyo')
CREATE FUNCTION noon(t timestamptz DEFAULT '2026-07-01 12:00') RETURNS timestamptz LANGUAGE sql STABLE AS $$ SELECT t $$
CREATE TABLE k (id int, a timestamptz[] DEFAULT '{2026-07-01 12:00}', b timestamptz[] DEFAULT ARRAY['2026-07-01 12:00']::timestamptz[], CHECK (a <> '{2026-07-02}'))
CREATE VIEW all_times AS SELECT noon() AS z UNION ALL SELECT '2026-07-01 13:00' UNION ALL SELECT noon('2026-07-01 14:00') UNION ALL VALUES ('2026-07-01 15:00'::timestamptz), ('2026-07-01 16:00')
CREATE FUNCTION day(z timestamptz) RETURNS date LANGUAGE sql IMMUTABLE AS $$ SELECT z::date $$
CREATE TABLE days (z timestamptz, d date GENERATED ALWAYS AS (day(z)) STORED)
CREATE INDEX ON days (day(z))
INSERT INTO days VALUES ('2026-06-30 22:30+00') RETURNING d
SELECT * FROM days WHERE day(z) = '2026-07-01'
CREATE INDEX ON days ((d AT TIME ZONE 'UTC'))
CREATE INDEX ON days ((date_trunc('day', d, 'UTC')))
CREATE INDEX ON days ((quote_literal(z)))
SET timezone = 'America/New_York'
INSERT INTO k (id) VALUES (1) RETURNING *
INSERT INTO k (id, a) VALUES (2, '{2026-07-01 18:00}')
SELECT * FROM all_times ORDER BY z
