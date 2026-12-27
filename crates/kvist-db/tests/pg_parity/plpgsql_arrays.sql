-- Adding to an array in a variable. An error leaves it as it was.
CREATE FUNCTION grow() RETURNS text LANGUAGE plpgsql AS $$ DECLARE s int[] := '{}'; r text; BEGIN
   s := s || 1; s := array_append(s, 2); s := array_prepend(0, s); s := s || NULL::int; s := 9 || s; s := s || s; s := s || s[2];
   r := s::text;
   BEGIN s := s || (1 / 0); EXCEPTION WHEN division_by_zero THEN r := r || ' ' || s::text; END;
   BEGIN s := s || 3000000000; EXCEPTION WHEN OTHERS THEN r := r || ' ' || SQLSTATE || s::text; END;
   BEGIN s := array_append(s, s[1] / 0); EXCEPTION WHEN OTHERS THEN r := r || ' ' || SQLSTATE || s::text; END;
   RETURN r || coalesce(s[100]::text, ' none') || coalesce(s[NULL]::text, ' none'); END $$
SELECT grow()
CREATE FUNCTION kinds() RETURNS text LANGUAGE plpgsql AS $$ DECLARE a int[]; b int[] NOT NULL := '{1}'; t text[] := '{}'; n numeric(5,2)[] := '{}'; m int[] := '{{1,2},{3,4}}'; s smallint[] := '{}'; f float8[] := '{}'; v varchar(3)[] := '{}'; r text; BEGIN
   a := a || 1; a := array_append(a, 5); b := b || 2; t := t || 'x'::text; t := array_append(t, 'z'); t := array_append(t, NULL); n := n || 1.239; n := n || 1::numeric; m := m || ARRAY[5,6]; s := s || 4::smallint; f := f || 1; f := f || 2.5::float8; v := v || 'ab'::varchar;
   r := concat_ws(' ', a, b, t, n, m, s, f, v);
   BEGIN s := s || 40000; EXCEPTION WHEN OTHERS THEN r := r || ' ' || SQLSTATE || s::text; END;
   BEGIN n := n || 12345.6; EXCEPTION WHEN OTHERS THEN r := r || ' ' || SQLSTATE || n::text; END;
   BEGIN v := v || 'abcdef'::varchar; EXCEPTION WHEN OTHERS THEN r := r || ' ' || SQLSTATE || v::text; END;
   RETURN r; END $$
SELECT kinds()
CREATE FUNCTION add_to(x int[], i int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN x := x || i; IF i > 3 THEN RAISE EXCEPTION 'too much'; END IF; RETURN array_length(x, 1); END $$
CREATE FUNCTION calls() RETURNS text LANGUAGE plpgsql AS $$ DECLARE s int[] := '{1}'; r text := ''; BEGIN
   FOR i IN 1..5 LOOP BEGIN s := s || add_to(s, i); EXCEPTION WHEN raise_exception THEN r := r || i || s::text; END; END LOOP;
   PERFORM add_to(s, 1); SELECT s || 7 INTO s; s[3] := 99; s[10] := 5;
   r := r || s::text || (s[2:3])::text || cardinality(s) || array_upper(s, 1) || array_position(s, 99);
   FOR i IN 1..3 LOOP s := s || (SELECT count(*)::int FROM unnest(s)); END LOOP;
   RETURN r || s::text; END $$
SELECT calls()
CREATE FUNCTION lists() RETURNS text LANGUAGE plpgsql AS $$ DECLARE s int[] := '{}'; e int[] := '{}'; b bigint[] := '{1}'; n numeric(5,2)[] := '{}'; f float8[] := '{}'; t text[] := '{a}'; r text; BEGIN
   s := s || ARRAY[1,2]; s := ARRAY[0,NULL] || s; s := s || '{}'::int[]; s := s || NULL::int[]; s := s || s; b := b || ARRAY[2,3]; b := b || 4; n := n || 1; n := n || 2.345; n := ARRAY[0.125] || n; f := f || 1; f := 0.5::float8 || f; t := t || ARRAY['b','{c}']; t := ARRAY['z'] || t;
   e := e || ARRAY[[1,2],[3,4]];
   r := concat_ws(' ', s, b, n, f, t, e, array_length(s, 1), cardinality(e));
   BEGIN s := s || ARRAY[ARRAY[1,2],ARRAY[1/(s[1]),2]]; EXCEPTION WHEN division_by_zero THEN r := r || s::text; END;
   BEGIN n := n || ARRAY[1.5,99999.5]; EXCEPTION WHEN numeric_value_out_of_range THEN r := r || n::text; END;
   RETURN r; END $$
SELECT lists()
CREATE TYPE pt AS (a int, b int)
CREATE FUNCTION points() RETURNS text LANGUAGE plpgsql AS $$ DECLARE p pt[] := '{}'; r record; q pt; BEGIN p := p || ROW(1,2)::pt; q := ROW(3,4); p := p || q; p := array_append(p, q); SELECT p AS z INTO r; r.z := r.z || q; RETURN p::text || r.z::text || p[2].a; END $$
SELECT points()
