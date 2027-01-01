-- exact
-- Functions and operators on numbers, texts, arrays and bits.
select mod(-7,3), mod(7,-3), mod(-7.5,2), mod(9223372036854775807,-1), mod(null,3)
select mod('7','3')
select mod(7.5::float8,2)
select mod(1,0)
select mod(1.5,0)
select pg_typeof(mod(1::int2,2::int4))::text, pg_typeof(mod(1::int2,2::int2))::text, pg_typeof(mod(1,2.0))::text, pg_typeof(mod(1::int8, 2))::text
select sign(-5), sign(-0.0), sign(2.50), sign('NaN'::numeric), sign('nan'::float8), sign('-inf'::numeric), sign('x')
select pg_typeof(sign(-5))::text,pg_typeof(sign('3'))::text, pg_typeof(sign(3::real))::text
select initcap('hello wOrld-foo_bar 1abc éCOLE o''neil'), reverse('aé€b'), translate('12345','143','ax'), translate('abcabc','aa','xy'), translate('abc','','x'), translate('abc','abc','')
select reverse('\x0102'::bytea), reverse(12)
select to_hex(255), to_hex(-1), to_hex(-1::int8), to_hex(1::int2), to_hex('5')
select div(7,2), div(-7,2), div(7.5,0.3), div(1,0)
select div(-7,2), div(7.5,0.3), div(-7.5,2), div('inf',2), div('nan',0), div(1.23456, 0.001), pg_typeof(div(7,2))::text, div(-1,3)
select div('inf',0)
select div('inf','inf'), div(1,'inf'), div('-inf',-2)
select div(1.5::float8,2)
select isfinite(date 'infinity'), isfinite('2020-01-01'), isfinite(interval 'infinity'), isfinite(timestamp '-infinity'), isfinite(null)
select isfinite('2020-01-01')
select isfinite('5 days')
select jsonb_pretty('{"a":[1,2,{"b":null}],"c":{},"d":[],"e":"x"}'), jsonb_pretty('[]'), jsonb_pretty('3')
select array_replace(ARRAY[1,2,null],null,5), array_replace(ARRAY[1,2],2,null), array_replace(null::int[],1,2), array_replace('{{1,2},{3,1}}'::int[],1,9), array_replace(array[1,2],1,2.5), array_replace('{1,2}','1','3')
select array_remove(ARRAY[1,2,null],null), array_remove(ARRAY[1,1],1), array_remove(null::int[],1), array_remove(array['a','b'],'a'), array_remove('{1,2}'::int[], 1.5), pg_typeof(array_remove('{1,2}'::int[], 1.5))::text
select array_remove('{{1,2},{3,1}}'::int[],1)
select array_remove('{}'::int[],1), array_replace('{}'::int[],1,2)
select array_remove(array[1],'x'::text)
select array_remove(3,3)
select ascii(''), ascii('é'), ascii('€x'), ascii(null), ascii(5)
select ascii('é'), ascii(''), ascii('😀')
select bit_or(x), bit_and(x), bit_xor(x), pg_typeof(bit_or(x))::text from (values (1),(6),(null)) t(x)
select bit_or(x), bit_and(x) from (values (1::int8)) t(x) where false
select bit_or('5')
select bit_or(1.5)
select bit_or(x) over (order by x) from (values (1),(6),(8)) t(x)
select 1 # 5, pg_typeof(1::int2 # 5::int2)::text, pg_typeof(1::int8 # 5)::text, '1' # 5, null # 5
select 1.5 # 2
select '1' # '5'
select 1 + 2 # 5, 7 # 1 = 6, 2*3 # 1, 5 & 3 # 1 | 8, -1 # 1
select 'ab' ~~ 'a%', 'AB' ~~* 'a%', 'ab' !~~ 'a%', 'AB' !~~* 'b%', 'a' || 'b' ~~ 'ab'
select 'ab' ~~ any(array['x','a%']), 'ab' !~~ all(array['x','a%']), 'ab' operator(pg_catalog.~~) 'a%'
select 'a_b' ~~ 'a\_b' , 'a' ~~ 'b' or true, not 'a' ~~ 'b'
select 'a' ~~ 'a' = true
select 'ab' ~~ any('{a%}')
select "left"('abc',2), "right"('abc',2), "upper"('a')
select "left"('abc',2), "right"('abc',2), "upper"('a'), "substring"('abc',2), "position"('b','abc'), "overlay"('abc','x',2)
select "position"('abc','b')
select "extract"('year', timestamptz '2026-06-15 12:00:00+00')
select "current_user"()::text
select "date"('2020-01-01'), date('2020-01-01'), date(timestamp '2020-01-01 10:00'), date(timestamptz '2020-01-01 10:00+05'), date('2020-02-02'::text), date(date '2020-01-01')
select date(5)
select date(null), date '2020-01-01' + 1
select date('x')
select date(time '10:00')
select "any"(1)
select pg_sleep(0), pg_sleep(null)
select pg_sleep(-1), pg_sleep('0'), pg_sleep(0.01::numeric), pg_sleep(0::float4)
select pg_sleep(0)
select '[[{"a":1}]]'::jsonb , jsonb_path_query('[[{"a":1}]]','$.a')
select sign('nan'::float8), sign('-inf'::float8), sign('nan'::numeric)
