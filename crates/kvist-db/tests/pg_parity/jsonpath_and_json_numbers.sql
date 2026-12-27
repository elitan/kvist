-- exact
-- Filters in paths, and numbers in JSON that keep their zeros.
select jsonb_path_exists('{"k": 1}', '$.k ? (@ > 0)'), jsonb_path_exists('{"k": 1}', '$.k ? (@ > 1)'), jsonb_path_exists('{"k": 1}', '$.z')
select jsonb_path_query_array('[1,"a",null,true,[2,3],{"x":4}]', '$[*] ? (@ > 1)')
select jsonb_path_query_array('[1,"a",null,true,[2,3],{"x":4}]', '$[*] ? (@ != 1)')
select jsonb_path_query_array('[1,"a",null,true,[2,3],{"x":4}]', '$[*] ? (@ <> null)')
select jsonb_path_query_array('[1,"a",null,true,[2,3],{"x":4}]', '$[*] ? (@ == null)')
select jsonb_path_query_array('[1,"a",null,true,[2,3],{"x":4}]', '$[*] ? ((@ == 1) is unknown)')
select jsonb_path_query_array('[1,"a",null,true,[2,3],{"x":4}]', '$[*] ? (!(@ == 1))')
select jsonb_path_query_array('[1,"a",null,true,[2,3],{"x":4}]', 'strict $[*] ? (!(@ == 1))')
select jsonb_path_query_array('[{"x":1,"y":2},{"x":3,"y":3},{"x":5}]', '$[*] ? (@.x == @.y)')
select jsonb_path_query_array('[{"x":1,"y":2},{"x":3,"y":3},{"x":5}]', '$ ? (@.x > 1).x')
select jsonb_path_query_array('[{"x":1,"y":2},{"x":3,"y":3},{"x":5}]', '$[*] ? (@.x > 1 && @.y < 4 || @.x == 5) . x')
select jsonb_path_query_array('[{"x":1,"y":2},{"x":3,"y":3},{"x":5}]', '$[*] ? (exists(@.y)).x')
select jsonb_path_query_array('[{"x":1,"y":2},{"x":3,"y":3},{"x":5}]', '$[*] ? (exists(@.y ? (@ > 2))).x')
select jsonb_path_query_array('[{"x":1,"y":2},{"x":3,"y":3},{"x":5}]', '$[*] ? (!exists(@.y)).x')
select jsonb_path_query_array('[{"x":1,"y":2},{"x":3,"y":3},{"x":5}]', 'strict $[*] ? (!exists(@.y)).x')
select jsonb_path_query_array('["abc","abd","b"]', '$[*] ? (@ starts with "ab")')
select jsonb_path_query_array('["abc","abd","b"]', '$[*] ? (@ starts with $p)', '{"p":"ab"}')
select jsonb_path_query_array('["abc","ABd","b"]', '$[*] ? (@ like_regex "^ab")')
select jsonb_path_query_array('["abc","ABd","b"]', '$[*] ? (@ like_regex "^ab" flag "i")')
select jsonb_path_query_array('["a.c","abc"]', '$[*] ? (@ like_regex "a.c" flag "q")')
select jsonb_path_query_array('["a.c","abc"]', '$[*] ? (@ like_regex "a.c" flag "x")')
select jsonb_path_query_array('["a.c","abc"]', '$[*] ? (@ like_regex "a.c" flag "z")')
select jsonb_path_query_array('["a\nc","abc"]', '$[*] ? (@ like_regex "a.c")')
select jsonb_path_query_array('["a\nc","abc"]', '$[*] ? (@ like_regex "a.c" flag "s")')
select jsonb_path_query_array('["b\nac","abc"]', '$[*] ? (@ like_regex "^a" flag "m")')
select jsonb_path_exists('{"a":1}', '$.a ? (@ > $min)', '{"min":0}'), jsonb_path_exists('{"a":1}', '$.a ? (@ > $min)', '{"min":5}')
select jsonb_path_exists('{"a":1}', '$.a ? (@ > $min)', '{}')
select jsonb_path_exists('{"a":1}', '$.a ? (@ > $min)', '{}', true)
select jsonb_path_exists('{"a":1}', 'strict $.b')
select jsonb_path_exists('{"a":1}', 'strict $.b', '{}', true)
select jsonb_path_exists('{"a":1}', 'strict $.b', '{}', null), jsonb_path_exists(null, '$'), jsonb_path_exists('{}', null)
select jsonb_path_exists('{"a":1}', 'lax $.b'), jsonb_path_exists('[]', '$[*]'), jsonb_path_exists('[]', '$'), jsonb_path_exists('[1]', '$[5]'), jsonb_path_exists('[1]', 'strict $[5]', '{}', true)
select pg_typeof(jsonb_path_exists('{}', '$'))::text, jsonb_path_exists('{"a":null}', '$.a')
select jsonb_path_exists('{"a":1}'::text, '$.a')
select jsonb_path_exists('{"a":1}')
select jsonb_path_exists('{"a":1}', '$.a ? (@ > )')
select jsonb_path_exists('{"a":1}', '$.a ? @ > 1')
select jsonb_path_exists('{"a":1}', '@.a')
select jsonb_path_query_array('[1,2,3]', '$[*] ? (@ == 1 || @ == 3)'), jsonb_path_query_array('[1,2,3]', '$ ? (@ == 1)')
select jsonb_path_query_array('[[1,2],[3]]', '$[*] ? (@ == 1)'), jsonb_path_query_array('[[1,2],[3]]', '$ ? (@[*] == 1)')
select jsonb_path_query_array('[1.50, 2.00]', '$[*] ? (@ == 1.5)'), jsonb_path_query_array('[1.50, 2.00]', '$[*] ? (@ >= 1.50)')
select jsonb_path_query_array('[true,false]', '$[*] ? (@ == true)'), jsonb_path_query_array('[true,false]', '$[*] ? (@ > false)')
select jsonb_path_query_array('["b","a"]', '$[*] ? (@ < "b")'), jsonb_path_query_array('[1,2]', '$[*] ? (1 < @)')
select jsonb_path_query_array('[[{"x": 1}], [[{"x": 2}]]]', 'lax $.x'), jsonb_path_query_array('[{"x": 1}, [{"x": 2}]]', 'lax $.x'), jsonb_path_query_array('[[{"x": 1}]]', 'lax $.*'), jsonb_path_query_array('[{"x": 1}]', 'lax $.*')
select jsonb_path_query('{"a":[1,2,3]}', '$.a[*] ? (@ >= 2)')
select jsonb_path_query_first('{"a":[1,2,3]}', '$.a[*] ? (@ >= 2)'), jsonb_path_query_first('{"a":[1,2,3]}', '$.a[*] ? (@ >= 9)')
select jsonb_path_exists('{"a":{"b":"x"}}', '$.a ? (@.b == "x" && $.a.b == "x")')
select jsonb_path_query_array('{"a":1,"b":[1,2]}', '$.b[*] ? (@ == $.a)')
select jsonb_path_query_array('[{"a":1.0},{"a":"1"}]', '$[*] ? (@.a == 1)')
select jsonb_path_query_array('[{"a":{"b":1}},{"a":2}]', 'strict $[*] ? (@.a.b == 1)')
select jsonb_path_query_array('[{"a":{"b":1}},{"a":2}]', 'strict $[*] ? ((@.a.b == 1) is unknown)')
select jsonb_path_query_array('[0,1]', '$[*] ? (@ == 1 && (@ > 0 || @ < 0))')
select x, jsonb_path_exists(x, '$.k ? (@ > 0)') from (values ('{"k":1}'::jsonb),('{"k":-1}'),(null),('[{"k":-1},{"k":3}]')) t(x)
select '3.00'::jsonb, to_jsonb(3.00), to_jsonb(1.10), '{"a":1.50}'::jsonb->'a', '{"a":1.50}'::jsonb->>'a', ('{"a":1.50}'::jsonb->'a')::numeric, ('{"a":1.50}'::jsonb->'a')::int
select '1.50'::jsonb = '1.5'::jsonb, '3.00'::jsonb = '3'::jsonb, '3.00'::jsonb < '3.01', '{"a":1.0}'::jsonb @> '{"a":1.00}', '[1.50]'::jsonb @> '1.5', '3.00'::jsonb @> '3', '{"a":{"b":1}}'::jsonb @> '{"a":2.00}'
select jsonb_typeof('3.00'), jsonb_build_object('a', 3.00, 'b', array[1.10,2.0]), jsonb_agg(x), jsonb_object_agg(x, x) from (values (1.10),(2.00)) t(x)
select to_jsonb('NaN'::numeric), to_jsonb(1e30::numeric), '1e30'::jsonb, '1.0e2'::jsonb, '-0'::jsonb, '-0.0'::jsonb, '-0.00'::jsonb, '1E-5'::jsonb, '1.10e1'::jsonb
select distinct x from (values ('1.50'::jsonb),('1.5'),('1.500')) t(x)
select count(*), count(distinct x) from (values ('1.50'::jsonb),('1.5'),('3'),('3.00')) t(x)
select jsonb_set('{"a":3.00}', '{a,x}', '1'), jsonb_set('3.00', '{a}', '1')
select jsonb_set('{"a":3.00}', '{a}', '4.50'), '{"a":3.00}'::jsonb || '{"b":1.10}', '3.00'::jsonb || '4.00', '[3.00]'::jsonb - 0, '{"a":3.00,"b":2.0}'::jsonb - 'b'
select '3.00'::jsonb - 'a'
select '3.00'::jsonb || '{"a":1}', '3.00'::jsonb -> 0, '3.00'::jsonb -> 'a', '3.00'::jsonb ? 'a', '{"a":3.00}'::jsonb #> '{a}', '{"a":3.00}'::jsonb #>> '{a}'
select * from jsonb_object_keys('3.00')
select * from jsonb_array_elements('3.00')
select * from jsonb_each_text('{"a":3.00,"b":[1.10]}')
select * from jsonb_array_elements_text('[3.00,1.2]')
select jsonb_pretty('{"a":3.00}'), jsonb_strip_nulls('{"a":3.00,"b":null}')
select to_tsvector('simple', '{"a":3.00,"b":"x"}'::jsonb)
create table jt (id int primary key, j jsonb unique)
insert into jt values (1, '1.50'), (2, '{"a": 3.00, "b": "3.00 \" 4.0"}'), (3, '[1.0, 2.10]')
insert into jt values (4, '1.5')
select * from jt order by id
select id from jt where j = '1.5'
select id from jt where j = '[1, 2.1]'
create index jg on jt using gin (j)
select id from jt where j @> '{"a":3}'
select id from jt where j @> '[2.100]'
select id, jsonb_path_query_array(j, '$[*] ? (@ > 1)') from jt order by id
insert into jt values (5, '{"a": 3.000, "b": "3.00 \" 4.0"}')
update jt set j = '1.5000' where id = 1 returning j

-- Very large numbers.
select length('1e400'::jsonb::text), length(repeat('9',400)::jsonb::text), '[1e400]'::jsonb = to_jsonb(array[('1' || repeat('0', 400))::numeric]), to_jsonb(repeat('9',400)::numeric)::text::jsonb = repeat('9',400)::jsonb
select '{"a": 1e400, "b": "\u0000"}'::jsonb
select '{"\u0000": "1"}'::jsonb

-- The same number in other digits has the same key.
create table jk (id int primary key, j jsonb unique)
insert into jk values (1, '3.0'), (2, '{"price": 10.0}'), (3, '100000000000000000000'), (4, '0.0000001'), (5, '1e400'), (6, '0.30')
insert into jk values (10, '3.00')
insert into jk values (10, '{"price": 10.00}')
insert into jk values (10, '100000000000000000000.0')
insert into jk values (10, '0.00000010')
insert into jk values (10, '1.0e400')
insert into jk values (10, '0.3')
insert into jk values (11, '{"price": 10.00}') on conflict do nothing
select id from jk where j = '0.00000010'
select id from jk where j = '3.000'
select id from jk where j = '3'
select id from jk where j = '100000000000000000000.00'

-- Long filters, and filters in filters.
select jsonb_path_exists('1', ('$' || repeat(' ? (@', 50) || ' == 1' || repeat(') == 1', 49) || ')')::jsonpath)
select jsonb_path_query_array('[1,2,3]', ('$[*] ? (@ == 9' || repeat(' || @ == 2', 150) || ')')::jsonpath)
select jsonb_array_length(jsonb_path_query_array((select jsonb_agg(i) from generate_series(1, 90000) i), '$[*] ? (@ > 1 && @ < 90000)'))
