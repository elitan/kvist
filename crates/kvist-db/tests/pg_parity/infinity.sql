-- exact
-- Dates, timestamps and intervals without an end.
set time zone 'UTC'
select 'infinity'::date + 1, '-infinity'::date - 5, 5 + 'infinity'::date
select 'infinity'::date - 'infinity'::date
select 'infinity'::date - '2020-01-01'::date
select 'infinity'::date + interval '1 day', '-infinity'::date + time '10:00', 'infinity'::date + timetz '10:00+02'
select 'infinity'::timestamp - '2020-01-01'::timestamp, '2020-01-01'::timestamptz - 'infinity'::timestamptz
select 'infinity'::timestamp - 'infinity'::timestamp
select 'infinity'::timestamp - '-infinity'::timestamp
select 'infinity'::timestamp + interval '1 day', '-infinity'::timestamp - interval '1 mon'
select 'infinity'::timestamp + interval 'infinity', '2020-01-01'::timestamp - interval 'infinity'
select 'infinity'::timestamp - interval 'infinity'
select '-infinity'::timestamp + interval 'infinity'
select interval 'infinity' as a, interval '-infinity' as b, - interval 'infinity' as c, interval ' +Infinity ' as d
select interval 'infinity' + interval '1 day', interval 'infinity' - interval '-infinity'
select interval 'infinity' - interval 'infinity'
select interval 'infinity' * 2, interval 'infinity' * -1.5, interval 'infinity' / -3
select interval 'infinity' * 0
select interval 'infinity' / 0
select interval '0' * 'infinity'::float8
select interval '1 day' * 'infinity'::float8, interval '-1 day' * 'infinity'::float8
select interval '1 day' / 'infinity'::float8
select interval 'infinity' / 'infinity'::float8
select interval '1 day' * 'nan'::float8
select interval 'infinity' * 'nan'::float8
select interval '1 day' * 1e300
select extract(year from 'infinity'::date), extract(epoch from '-infinity'::timestamp), extract(julian from 'infinity'::date), extract(month from 'infinity'::timestamptz), extract(isoyear from 'infinity'::timestamp)
select extract(hour from 'infinity'::date)
select extract(foo from 'infinity'::timestamp)
select extract(timezone from 'infinity'::timestamptz)
select extract(timezone from 'infinity'::timestamp)
select extract(decade from 'infinity'::timestamp),extract(century from 'infinity'::timestamp),extract(millennium from 'infinity'::timestamp),extract(quarter from 'infinity'::timestamp),extract(week from 'infinity'::timestamp),extract(dow from 'infinity'::timestamp),extract(doy from 'infinity'::timestamp),extract(day from 'infinity'::timestamp),extract(second from 'infinity'::timestamp),extract(microseconds from 'infinity'::timestamp)
select date_part('year', 'infinity'::date), date_part('month','infinity'::date)
select extract(year from interval 'infinity'), extract(epoch from interval '-infinity'), extract(month from interval 'infinity'), extract(hour from interval 'infinity'), extract(day from interval 'infinity'), extract(week from interval 'infinity')
select extract(decade from interval 'infinity'),extract(century from interval 'infinity'),extract(millennium from interval 'infinity'),extract(quarter from interval 'infinity'),extract(minute from interval 'infinity'),extract(second from interval 'infinity'),extract(microseconds from interval 'infinity'),extract(milliseconds from interval 'infinity')
select extract(isoyear from interval 'infinity')
select extract(foo from interval 'infinity')
select date_trunc('year','infinity'::date), date_trunc('day','-infinity'::timestamp), date_trunc('hour', interval 'infinity')
select date_trunc('foo','infinity'::timestamp)
select date_trunc('dow','infinity'::timestamp)
select date_trunc('week', interval 'infinity')
select date_trunc('week', interval '1 day')
select 'infinity'::timestamp::date, 'infinity'::date::timestamptz, '-infinity'::timestamptz::timestamp, 'infinity'::timestamp::time, 'infinity'::timestamptz::timetz, 'infinity'::timestamptz::time
select interval 'infinity'::time
select 'infinity'::timestamptz at time zone 'America/New_York', 'infinity'::timestamp at time zone 'UTC'
select to_jsonb('infinity'::timestamptz), to_jsonb('-infinity'::timestamp), to_jsonb(interval 'infinity'), array['infinity'::date], row('infinity'::date)
select 'inf'::date
select 'inf'::timestamp
select 'INFINITY'::date, ' Infinity '::timestamp, '+infinity'::date
select 'infinity 10:00'::timestamp
select interval 'inf'
select interval 'infinity days'
select greatest('infinity'::date, now()::date), max(x) from (values ('infinity'::date), ('2020-01-01')) t(x)
select sum(x) from (values (interval 'infinity'), (interval '1 day')) t(x)
select sum(x) from (values (interval 'infinity'), (interval '-infinity')) t(x)
select avg(x) from (values (interval 'infinity'), (interval '1 day')) t(x)
select * from generate_series('infinity'::timestamp, '2020-01-01', '1 day')
select generate_series('2020-01-01'::timestamp, 'infinity', '1 day') limit 1
select * from generate_series('2020-01-01'::timestamp, '2020-01-02', 'infinity')
select isfinite(interval 'infinity'), isfinite(interval '1 day'), isfinite('infinity'::timestamptz)
select '178000000 years'::interval
select '2147483647 mons 2147483647 days 9223372036854775807 us'::interval
select '2147483647 mons'::interval + '2147483647 days'::interval
select to_char('infinity'::timestamp,'YYYY'), to_char(interval 'infinity','DD')
select time '10:00' + interval 'infinity'
select timetz '10:00' - interval 'infinity'
select overlaps from (select ('2020-01-01'::date, 'infinity'::date) overlaps ('2021-01-01'::date,'infinity'::date)) t
select date_part('hour', 'infinity'::timestamp)
select '2020-01-01'::date - 'infinity'::timestamp
select 'infinity'::date::text, cast('infinity'::timestamptz as text)
select time '10:00' + 'infinity'::date
select interval 'infinity' > interval '1000000 years', interval 'infinity' = interval 'infinity'
select -(interval '-infinity')
select interval '2147483647 mons' * 2
