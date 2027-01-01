-- exact
-- `jsonb @? jsonpath`, which hides errors of the document
select '{"a":1}'::jsonb @? '$.a', '{"a":1}' @? '$.b', '{"a":1}'::jsonb @? 'strict $.b', '{"a":1}'::jsonb @? '$.a == 5'
select '[{"email":"a@example.com"}]'::jsonb @? '$[*].email ? (@ == "a@example.com")', '[{"email":"a@example.com"}]'::jsonb @? '$[*].email ? (@ == "b")'::jsonpath
select ('{"a":1}'::jsonb @? jsonpath '$.a'), '{"a":1}'::jsonb @? 'strict $[*]', '[]'::jsonb @? '$[*]', '[]'::jsonb @? '$'
-- `jsonb @@ jsonpath`
select '[{"email":"a@example.com"}]'::jsonb @@ '$[*].email == "a@example.com"'::jsonpath, '[{"email":"a@example.com"}]'::jsonb @@ '$[*].email == "b"'
select '{"a":1}'::jsonb @@ '$.a == 1', '{"a":1}'::jsonb @@ '$.a == 2', '{"a":1}'::jsonb @@ '$.a', '{"a":1}'::jsonb @@ 'strict $.b == 1', '{"a":1}'::jsonb @@ '$.a == "x"'
select '{"a":true}'::jsonb @@ '$.a', '{"a":null}'::jsonb @@ '$.a', '[true,true]'::jsonb @@ '$[*]', '{"a":true}'::jsonb @@ 'strict $.b', '{"a":false}' @@ '$.a'::jsonpath
select '[{"a":true},2,{"a":true}]' @@ 'strict $[*].a'::jsonpath
-- NULL, invalid paths and variables
select null::jsonb @? '$', '{}'::jsonb @? null, null::jsonb @@ '$', '{}'::jsonb @@ null
select null::jsonb @? '$.'
select '{}'::jsonb @@ '$.a =='
select '{}'::jsonb @@ '$.a == 1 garbage'
select '{}'::jsonb @? '@.a == 1'
select 1 where '{}'::jsonb @? '$ ? (@.a' and false
select '$.a ? '::jsonpath
select jsonb_path_exists(null, '$.')
select '{"a":1}'::jsonb @? '$.a ? (@ > $min)'
select '{"a":1}'::jsonb @@ '$.a > $min'
-- Other types
select '{"a":1}'::jsonb @@ 'a'::tsquery
-- Precedence
select '{"a":{"b":1}}'::jsonb -> 'a' @? '$.b', '{"a":1}'::jsonb || '{"b":2}' @? '$.b', '{"a":1}'::jsonb || '{"b":2}' @@ '$.b == 2'
select not '{"a":1}'::jsonb @? '$.b', '{"a":1}'::jsonb @? '$.a' = true, '{"a":1}'::jsonb @@ '$.a == 1' and '{"a":1}'::jsonb @? '$.a'
select '{"a":1}'::jsonb operator(pg_catalog.@?) '$.a', '{"a":1}'::jsonb operator(pg_catalog.@@) '$.a == 1'
select '{"a":1}'::jsonb @? any(array['$.a','$.b']::jsonpath[]), '{"a":1}'::jsonb @? all(array['$.a','$.b']::jsonpath[]), '{"a":1}'::jsonb @@ any('{$.a == 1,$.b}'::jsonpath[])
-- The type
select pg_typeof('$.a'::jsonpath)::text, format_type('jsonpath'::regtype, null), 'jsonpath[]'::regtype::oid, pg_typeof('{}'::jsonb @? '$')::text
select 1::jsonpath
select jsonb_path_exists('{"a":1}', '$.a'::jsonpath), jsonb_path_query('{"a":1}', '$.a'::jsonpath), jsonb_path_query_array('{"a":1}', '$.a'::text::jsonpath), jsonb_path_query_first('{"a":1}', jsonpath '$.a')
prepare has_path(jsonb, jsonpath) as select $1 @? $2, $1 @@ $2
execute has_path('{"a":true}', '$.a')
execute has_path('{"a":true}', 'strict $.b')
prepare untyped as select '{"a":1}'::jsonb @@ $1, $2 @? '$.a', $3 @@ '$.a == 1'::jsonpath
execute untyped('$.a == 1', '{"a":1}', '{"a":1}')
-- Rows
create table docs (id int primary key, payload jsonb)
insert into docs values (1, '[{"email":"a@example.com"}]'), (2, '{"email":"b"}'), (3, null), (4, '[]')
select id from docs where (payload @? '$[*].email ? (@ == "a@example.com")')
select id from docs where payload @? '$.email' order by id
select id, payload @? 'strict $.email', payload @@ '$.email == "b"' from docs order by id
select id from docs where not payload @@ '$.email == "b"' order by id
create index docs_payload on docs using gin (payload)
select id from docs where payload @? '$.email ? (@ == "b")' or payload @@ '$.email == "a@example.com"' order by id
select id from docs where payload @> '{"email":"b"}' and payload @@ '$.email == "b"'
create view mailed as select id from docs where payload @? '$.email' and payload @@ 'exists($.email)'
select * from mailed order by id
-- Text search has its own `@@`
select to_tsvector('english', 'the quick foxes') @@ to_tsquery('english', 'fox'), 'fox'::tsquery @@ 'a fox'::tsvector, 'a fox'::tsvector @@ 'cat'
select 'a fox' @@ 'fox', 'a fox'::text @@ 'fox'::tsquery, '{"a": true}' @@ 'true', '{"a": true}'::text @@ 'false'
select null::tsvector @@ 'fox'::tsquery, 'fox'::tsvector @@ null::tsquery
-- jsonb_path_match
select jsonb_path_match('{"a":1}', '$.a == 1'), jsonb_path_match('{"a":1}', '$.a == 2'), jsonb_path_match('{"a":1}', '$.a == "x"'), jsonb_path_match('{"a":1}', '$.a == $x', '{"x":1}'), jsonb_path_match('{"a":1}', 'strict $.b == 1')
select jsonb_path_match('{"a":1}', '$.a')
select jsonb_path_match('{"a":1}', '$.b')
select jsonb_path_match('[true,true]', '$[*]')
select jsonb_path_match('{"a":1}', 'strict $.b')
select jsonb_path_match('{"a":1}', '$.a', '{}', true), jsonb_path_match('{"a":1}', 'strict $.b', '{}', true), jsonb_path_match(null, '$'), jsonb_path_match('{"a":1}', '$', null)
select jsonb_path_match('{"a":1}', '$.a == 1', '[]')
select jsonb_path_match('{"a":1}')
select jsonb_path_match('{"a":1}'::text, '$.a')
-- Conditions on the whole document
select jsonb_path_query('{"a":1}', '$.a == 1'), jsonb_path_query_array('{"a":1}', '$.a == "x"'), jsonb_path_query_first('{"a":1}', '!($.a == 1)'), jsonb_path_exists('{"a":1}', 'exists($.b)')
select jsonb_path_query_array('{"a":1}', '($.a == 1 || $.b == 2) && !exists($.c)'), jsonb_path_query_array('{"a":1}', '($.a == "x") is unknown'), jsonb_path_query_array('{"a":1}', ' ( $.a == 1 ) ')
select jsonb_path_query_array('{"a":"xy"}', '$.a starts with "x"'), jsonb_path_query_array('{"a":"xy"}', '$.a like_regex "^X" flag "i"'), jsonb_path_query_array('{"a":"xy"}', '1 < 2'), jsonb_path_query_array('[1,2]', 'strict $[*] ? (@ > 1) == 2')
select jsonb_path_query_array('{"a":1}', '$.a == 1 == true')
select jsonb_path_query_array('{"a":1}', '$.a ? (@ == 1) && 1')
select jsonb_path_query_array('{"a":1}', 'exists($.a ? (@ == 1)) && @ == 1')
-- After `.**`, `strict` skips what the rest of the path does not fit
create table tree (j jsonb)
insert into tree values ('{"a": 1, "name": "root", "children": [{"a": 2, "name": "child"}]}')
select jsonb_path_query_array(j, 'strict $.**.a'), jsonb_path_query_array(j, 'lax $.**.a'), jsonb_path_query_array(j, 'strict $.**.zz') from tree
select jsonb_path_query_array('{"name": "root", "children": [{"a": 2}]}', 'strict $.**.a'), jsonb_path_exists('{"name": "root"}', 'strict $.**.a')
select jsonb_path_query_array(j, 'strict $.**{0}.a'), jsonb_path_query_array(j, 'strict $.**{0}.zz'), jsonb_path_query_array(j, 'strict $.**{1}.a'), jsonb_path_query_array(j, 'strict $.**{1 to last}.a'), jsonb_path_query_array(j, 'strict $.**{2 to 3}.a') from tree
select jsonb_path_query_array(j, 'strict $.**{last}'), jsonb_path_query_array(j, 'strict $.**{last}.a'), jsonb_path_query_array(j, 'strict $.**{last to last}'), jsonb_path_query_array(j, 'strict $.**{last to 1}'), jsonb_path_query_array(j, 'strict $.**{3 to 1}.a') from tree
select jsonb_path_query_array('5', 'strict $.**{last}'), jsonb_path_query_array('[[], {}, 1]', 'strict $.**{last}'), jsonb_path_query_array('5', 'strict $.**.a'), jsonb_path_query_array('[]', 'strict $.**.a')
select jsonb_path_query_array(j, 'strict $.**[*].a'), jsonb_path_query_array(j, 'strict $.**[0].a'), jsonb_path_query_array(j, 'strict $.**[5]'), jsonb_path_query_array(j, 'strict $.**[3 to 1]'), jsonb_path_query_array(j, 'strict $.**[0 to 5]'), jsonb_path_query_array(j, 'strict $.**[last]') from tree
select jsonb_path_query_array(j, 'strict $.**.*'), jsonb_path_query_array(j, 'strict $.**.a.b.c'), jsonb_path_query_array(j, 'strict $.**.children.a') from tree
select jsonb_path_query_array('[[1,2],[3,[4]]]', 'strict $.**[0]'), jsonb_path_query_array('[[1,2],[3,[4]]]', 'lax $.**[0]'), jsonb_path_query_array('[[1,2],[3,[4]]]', 'strict $.** ? (@ == 1)'), jsonb_path_query_array('[[1,2],[3,[4]]]', 'lax $.** ? (@ == 1)')
select jsonb_path_query_array(j, 'strict $.**[$x]', '{"x":"s"}') from tree
-- The same goes for conditions after it
select jsonb_path_query_array(j, 'strict $.** ? (@.a == 1)'), jsonb_path_query_array(j, 'strict $.** ? (@.a == 2).name') from tree
select jsonb_path_query_array(j, 'strict $.** ? ((@.a == 1) is unknown)'), jsonb_path_query_array(j, 'strict $.** ? (!(@.a == 1))') from tree
select jsonb_path_query_array(j, 'strict $.** ? (!exists(@.a))'), jsonb_path_query_array(j, 'strict $.** ? (exists(@.a)).a'), jsonb_path_query_array(j, 'strict $.** ? (exists($.zz))') from tree
select jsonb_path_query_array(j, 'strict $.**.a == 2'), j @@ 'strict $.**.a == 2', j @? 'strict $.**.a ? (@ == 2)', j @? 'strict $.**.zz' from tree
-- It ends with the path that has the `.**`
select jsonb_path_query_array(j, 'strict $ ? (@.**.a == 2).name') from tree
select jsonb_path_query_array(j, 'strict $ ? (@.**.a == 2).zz') from tree
select jsonb_path_query_array(j, 'strict $ ? ((@.**.a == 2 && @.zz == 1) is unknown).a'), jsonb_path_query_array(j, 'strict $ ? (exists(@.** ? (@.a == 2)) && (@.zz == 1) is unknown).a') from tree
-- Without it, and before it, `strict` still fails
select jsonb_path_query_array(j, 'strict $.zz') from tree
select jsonb_path_query_array(j, 'strict $.zz.**') from tree
select jsonb_path_query_array(j, 'strict $.children.a') from tree
select jsonb_path_query_array(j, 'strict $.children.a.**') from tree
select jsonb_path_query_array(j, 'strict $.children[4]') from tree
select jsonb_path_query_array(j, 'strict $.name[*]') from tree
select jsonb_path_query_array(j, 'strict $.name[0]') from tree
select jsonb_path_query_array(j, 'strict $.name.*') from tree
select jsonb_path_query_array('[{"a":1},2,{"a":3}]', 'strict $[*] ? (@.a >= 1)'), jsonb_path_query_array('[{"a":1},2,{"a":3}]', 'strict $[*] ? ((@.a >= 1) is unknown)')
-- A hidden error ends the search, with what was found before
select jsonb_path_query_array('[{"a":1},2,{"a":3}]', 'strict $[*].a', '{}', true), jsonb_path_query_array('[[1],2,[3]]', 'strict $[*][*]', '{}', true), jsonb_path_query_array('[[1],[],[3]]', 'strict $[*][0]', '{}', true)
select jsonb_path_query_array('[{"a":{"b":1}},{"a":2},{"c":3}]', 'strict $[*].a.b', '{}', true), jsonb_path_query_array('[1,2,3]', 'strict $[0,7,1]', '{}', true)
