//! Integration tests for:
//! 1. PostgreSQL `inet` and `cidr` network address types (parsing, formatting, total order,
//!    B-Tree indexing, arrays, casts, `pg_catalog.pg_type`, and built-in functions)
//! 2. Unqualified foreign key `REFERENCES` resolution via `search_path` across schemas

mod common;

use common::*;
use kvist_sql::{DataType, TableSchema};

// ---- 1. inet and cidr ----

#[test]
fn inet_and_cidr_parsing_formatting_and_validation() {
    let st = store();
    let mut s = sess(&st);

    // Canonical inet formatting (omits /32 for IPv4 and /128 for IPv6)
    assert_eq!(q(&mut s, "SELECT '192.168.1.1'::inet"), "192.168.1.1");
    assert_eq!(q(&mut s, "SELECT '192.168.1.1/32'::inet"), "192.168.1.1");
    assert_eq!(q(&mut s, "SELECT '192.168.1.1/24'::inet"), "192.168.1.1/24");
    assert_eq!(q(&mut s, "SELECT '10/8'::inet"), "10.0.0.0/8");
    assert_eq!(q(&mut s, "SELECT '::1'::inet"), "::1");
    assert_eq!(q(&mut s, "SELECT '::1/128'::inet"), "::1");
    assert_eq!(
        q(&mut s, "SELECT '2001:0db8:0000::1/64'::inet"),
        "2001:db8::1/64"
    );
    assert_eq!(q(&mut s, "SELECT INET '10.0.0.1'"), "10.0.0.1");

    // Canonical cidr formatting (always includes /prefixlen)
    assert_eq!(q(&mut s, "SELECT '192.168.1.0/24'::cidr"), "192.168.1.0/24");
    assert_eq!(q(&mut s, "SELECT '192.168.1.1'::cidr"), "192.168.1.1/32");
    assert_eq!(q(&mut s, "SELECT '192.168.1'::cidr"), "192.168.1.0/24");
    assert_eq!(q(&mut s, "SELECT '192.168'::cidr"), "192.168.0.0/24");
    assert_eq!(q(&mut s, "SELECT '192'::cidr"), "192.0.0.0/24");
    assert_eq!(q(&mut s, "SELECT '128'::cidr"), "128.0.0.0/16");
    assert_eq!(q(&mut s, "SELECT '10'::cidr"), "10.0.0.0/8");
    assert_eq!(q(&mut s, "SELECT '0.0.0.0/0'::cidr"), "0.0.0.0/0");
    assert_eq!(q(&mut s, "SELECT '::1'::cidr"), "::1/128");
    assert_eq!(q(&mut s, "SELECT '2001:db8::/64'::cidr"), "2001:db8::/64");
    assert_eq!(q(&mut s, "SELECT CIDR '10.20.0.0/16'"), "10.20.0.0/16");

    // Reject non-zero host bits in cidr with SQLSTATE 22P02
    assert_eq!(code(&mut s, "SELECT '192.168.1.1/24'::cidr"), "22P02");
    assert_eq!(code(&mut s, "SELECT '10.0.0.1/8'::cidr"), "22P02");
    assert_eq!(code(&mut s, "SELECT '2001:db8::1/64'::cidr"), "22P02");
    assert_eq!(code(&mut s, "SELECT '::1/0'::cidr"), "22P02");

    // Reject invalid syntax / out-of-range prefix lengths with SQLSTATE 22P02
    for bad in [
        "SELECT ''::inet",
        "SELECT 'not-an-ip'::inet",
        "SELECT '192.168.1'::inet",
        "SELECT '192.168.1.256'::inet",
        "SELECT '192.168.01.1'::inet",
        "SELECT '192.168.1.1/33'::inet",
        "SELECT '192.168.1.1/-1'::inet",
        "SELECT '192.168.1.1/'::inet",
        "SELECT '192.168.1.1/08'::inet",
        "SELECT '::1/129'::inet",
        "SELECT 'fe80::1%eth0'::inet",
        "SELECT ' 192.168.1.1 '::inet",
        "SELECT '192.168.1.1/33'::cidr",
        "SELECT '::1/129'::cidr",
    ] {
        assert_eq!(code(&mut s, bad), "22P02", "{bad}");
    }
}

#[test]
fn inet_and_cidr_casts_equality_sorting_and_btree_indexes() {
    let st = store();
    let mut s = sess(&st);

    // Casts between text, inet, and cidr
    assert_eq!(
        q(&mut s, "SELECT '192.168.1.5/24'::inet::cidr"),
        "192.168.1.0/24"
    );
    assert_eq!(
        q(&mut s, "SELECT '2001:db8::1/64'::inet::cidr"),
        "2001:db8::/64"
    );
    assert_eq!(q(&mut s, "SELECT '192.168.1.1'::cidr::inet"), "192.168.1.1");
    assert_eq!(
        q(&mut s, "SELECT '192.168.1.0/24'::cidr::inet"),
        "192.168.1.0/24"
    );
    assert_eq!(
        q(&mut s, "SELECT '192.168.1.1'::inet::text"),
        "192.168.1.1/32"
    );
    assert_eq!(q(&mut s, "SELECT '::1'::inet::text"), "::1/128");
    assert_eq!(
        q(&mut s, "SELECT '192.168.1.1'::cidr::text"),
        "192.168.1.1/32"
    );
    assert_eq!(q(&mut s, "SELECT pg_typeof('10.0.0.1'::inet)"), "inet");
    assert_eq!(q(&mut s, "SELECT pg_typeof('10.0.0.0/8'::cidr)"), "cidr");

    // Cross-type equality & comparison (inet vs cidr)
    assert_eq!(
        q(
            &mut s,
            "SELECT '192.168.1.0/24'::inet = '192.168.1.0/24'::cidr"
        ),
        "t"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT '192.168.1.5/24'::inet = '192.168.1.0/24'::cidr"
        ),
        "f"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT '192.168.1.0/24'::cidr < '192.168.1.5/24'::inet"
        ),
        "t"
    );

    // Table with inet and cidr columns + B-Tree indexes
    run(
        &mut s,
        "CREATE TABLE hosts (
            id INT PRIMARY KEY,
            ip INET NOT NULL,
            subnet CIDR NOT NULL
        );
        CREATE INDEX hosts_ip_idx ON hosts (ip);
        CREATE INDEX hosts_subnet_idx ON hosts (subnet);
        INSERT INTO hosts VALUES
            (1, '2001:db8::1/64', '2001:db8::/64'),
            (2, '10.1.0.0/16', '10.1.0.0/16'),
            (3, '10.0.0.1/8', '10.0.0.0/8'),
            (4, '10.0.0.0/16', '10.0.0.0/16'),
            (5, '::1', '::1/128'),
            (6, '192.168.1.5/24', '192.168.1.0/24'),
            (7, '10.0.0.0/8', '0.0.0.0/0'),
            (8, '192.168.1.1', '192.168.1.1/32');",
    );

    // PostgreSQL total order: IPv4 < IPv6, network, masklen, host address
    assert_eq!(
        q(&mut s, "SELECT id, ip FROM hosts ORDER BY ip ASC"),
        "7|10.0.0.0/8;3|10.0.0.1/8;4|10.0.0.0/16;2|10.1.0.0/16;6|192.168.1.5/24;8|192.168.1.1;5|::1;1|2001:db8::1/64"
    );

    // B-Tree index point and range queries
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM hosts WHERE ip = '192.168.1.5/24'::inet"
        ),
        "6"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM hosts WHERE ip >= '10.0.0.0/16'::inet AND ip < '::1'::inet ORDER BY ip"
        ),
        "4;2;6;8"
    );
    // Comparing indexed cidr column against an inet with non-zero host bits must NOT falsely match
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM hosts WHERE subnet = '192.168.1.5/24'::inet"
        ),
        ""
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id FROM hosts WHERE subnet < '192.168.1.5/24'::inet ORDER BY subnet"
        ),
        "7;3;4;2;6"
    );

    // Hash join between inet and cidr columns
    assert_eq!(
        q(
            &mut s,
            "SELECT a.id, b.id FROM hosts a JOIN hosts b ON a.ip = b.subnet ORDER BY a.id, b.id"
        ),
        "2|2;4|4;5|5;7|3;8|8"
    );

    // Persistence across fresh session (decodes stored row tag 22 and index keys)
    let mut s2 = sess(&st);
    assert_eq!(
        q(&mut s2, "SELECT ip, subnet FROM hosts WHERE id = 6"),
        "192.168.1.5/24|192.168.1.0/24"
    );
}

#[test]
fn inet_and_cidr_arrays_pg_type_and_builtin_functions() {
    let st = store();
    let mut s = sess(&st);

    // Arrays
    run(
        &mut s,
        "CREATE TABLE acls (id INT PRIMARY KEY, ips INET[], cidrs CIDR[]);
         INSERT INTO acls VALUES (
             1,
             ARRAY['192.168.1.1'::inet, '2001:db8::1/64'::inet, NULL],
             '{10.0.0.0/8,2001:db8::/64}'::cidr[]
         );",
    );
    assert_eq!(
        q(&mut s, "SELECT ips, cidrs FROM acls WHERE id = 1"),
        "{192.168.1.1,2001:db8::1/64,NULL}|{10.0.0.0/8,2001:db8::/64}"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT pg_typeof(ips), pg_typeof(cidrs) FROM acls WHERE id = 1"
        ),
        "inet[]|cidr[]"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT '192.168.1.1'::inet = ANY(ips) FROM acls WHERE id = 1"
        ),
        "t"
    );

    // CIDR[] PK lookup and UPDATE with inet[] parameter must not false-match on host bits
    run(
        &mut s,
        "CREATE TABLE cidr_pk (nets CIDR[] PRIMARY KEY, note TEXT);
         INSERT INTO cidr_pk VALUES ('{192.168.1.0/24}'::cidr[], 'orig');",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT note FROM cidr_pk WHERE nets = ARRAY['192.168.1.5/24'::inet]"
        ),
        ""
    );
    run(
        &mut s,
        "UPDATE cidr_pk SET note = 'wrong' WHERE nets = ARRAY['192.168.1.5/24'::inet];",
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT note FROM cidr_pk WHERE nets = ARRAY['192.168.1.0/24'::inet]"
        ),
        "orig"
    );

    // pg_catalog.pg_type and format_type
    assert_eq!(
        q(
            &mut s,
            "SELECT oid, typname, typcategory, typelem, typarray
             FROM pg_catalog.pg_type
             WHERE oid IN (650, 651, 869, 1041)
             ORDER BY oid"
        ),
        "650|cidr|I|0|651;651|_cidr|A|650|0;869|inet|I|0|1041;1041|_inet|A|869|0"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT format_type(869, -1), format_type(1041, -1), format_type(650, -1), format_type(651, -1)"
        ),
        "inet|inet[]|cidr|cidr[]"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT column_name, data_type, udt_name
             FROM information_schema.columns
             WHERE table_name = 'acls'
             ORDER BY ordinal_position"
        ),
        "id|integer|int4;ips|ARRAY|_inet;cidrs|ARRAY|_cidr"
    );

    // Built-in functions: host, family, masklen, network, abbrev, set_masklen, netmask, hostmask
    assert_eq!(
        q(&mut s, "SELECT host('192.168.1.5/24'::inet)"),
        "192.168.1.5"
    );
    assert_eq!(
        q(&mut s, "SELECT host('2001:db8::1/64'::inet)"),
        "2001:db8::1"
    );
    assert_eq!(q(&mut s, "SELECT family('192.168.1.1'::inet)"), "4");
    assert_eq!(q(&mut s, "SELECT family('::1'::inet)"), "6");
    assert_eq!(q(&mut s, "SELECT masklen('192.168.1.5/24'::inet)"), "24");
    assert_eq!(q(&mut s, "SELECT masklen('192.168.1.5'::inet)"), "32");
    assert_eq!(q(&mut s, "SELECT masklen('::1'::inet)"), "128");
    assert_eq!(
        q(
            &mut s,
            "SELECT network('192.168.1.5/24'::inet), pg_typeof(network('192.168.1.5/24'::inet))"
        ),
        "192.168.1.0/24|cidr"
    );
    assert_eq!(
        q(&mut s, "SELECT network('2001:db8::1/64'::inet)"),
        "2001:db8::/64"
    );
    assert_eq!(
        q(&mut s, "SELECT abbrev('10.1.0.0/16'::inet)"),
        "10.1.0.0/16"
    );
    assert_eq!(q(&mut s, "SELECT abbrev('10.1.0.0/16'::cidr)"), "10.1/16");
    assert_eq!(q(&mut s, "SELECT abbrev('10.0.0.0/8'::cidr)"), "10/8");
    assert_eq!(q(&mut s, "SELECT abbrev('0.0.0.0/0'::cidr)"), "0/0");
    assert_eq!(
        q(&mut s, "SELECT abbrev('2001:db8::/64'::cidr)"),
        "2001:db8::/64"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT set_masklen('192.168.1.5/24'::inet, 16), pg_typeof(set_masklen('192.168.1.5/24'::inet, 16))"
        ),
        "192.168.1.5/16|inet"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT set_masklen('192.168.1.0/24'::cidr, 16), pg_typeof(set_masklen('192.168.1.0/24'::cidr, 16))"
        ),
        "192.168.0.0/16|cidr"
    );
    assert_eq!(
        q(&mut s, "SELECT set_masklen('192.168.1.5/24'::inet, '16')"),
        "192.168.1.5/16"
    );
    assert_eq!(
        q(&mut s, "SELECT set_masklen('192.168.1.5/24'::inet, -1)"),
        "192.168.1.5"
    );
    // Parameter type inference for prepared statements (Describe / Bind)
    let stmt = kvist_sql::parse_one("SELECT host($1)").unwrap();
    assert_eq!(
        s.parameter_types(&stmt, &[]).unwrap(),
        vec![Some(DataType::Inet)]
    );
    let stmt = kvist_sql::parse_one("SELECT set_masklen($1, $2)").unwrap();
    assert_eq!(
        s.parameter_types(&stmt, &[]).unwrap(),
        vec![Some(DataType::Inet), Some(DataType::Int4)]
    );
    assert_eq!(
        code(&mut s, "SELECT set_masklen('192.168.1.5/24'::inet, 33)"),
        "22023"
    );
    assert_eq!(
        code(&mut s, "SELECT set_masklen('::1/64'::inet, 129)"),
        "22023"
    );
    assert_eq!(
        q(&mut s, "SELECT netmask('192.168.1.5/24'::inet)"),
        "255.255.255.0"
    );
    assert_eq!(q(&mut s, "SELECT netmask('0.0.0.0/0'::inet)"), "0.0.0.0");
    assert_eq!(
        q(&mut s, "SELECT netmask('2001:db8::1/64'::inet)"),
        "ffff:ffff:ffff:ffff::"
    );
    assert_eq!(
        q(&mut s, "SELECT hostmask('192.168.23.20/30'::inet)"),
        "0.0.0.3"
    );
    assert_eq!(
        q(&mut s, "SELECT hostmask('2001:db8::1/64'::inet)"),
        "::ffff:ffff:ffff:ffff"
    );
    assert_eq!(q(&mut s, "SELECT host(NULL::inet)"), "NULL");
    assert_eq!(q(&mut s, "SELECT set_masklen(NULL::inet, 24)"), "NULL");
    assert_eq!(
        q(&mut s, "SELECT set_masklen('10.0.0.1'::inet, NULL)"),
        "NULL"
    );
}

// ---- 2. Cross-schema FK search_path resolution ----

#[test]
fn unqualified_fk_resolves_via_search_path_across_schemas() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE TABLE public.users (id INT PRIMARY KEY, name TEXT);
         INSERT INTO public.users VALUES (1, 'Ada'), (2, 'Grace'), (3, 'Linus');
         CREATE SCHEMA s1;
         CREATE TABLE s1.child_cascade (
             id INT PRIMARY KEY,
             user_id INT REFERENCES users (id) ON DELETE CASCADE ON UPDATE CASCADE
         );
         CREATE TABLE s1.child_set_null (
             id INT PRIMARY KEY,
             user_id INT,
             CONSTRAINT csn_user_fk FOREIGN KEY (user_id) REFERENCES users (id) ON DELETE SET NULL
         );
         CREATE TABLE s1.child_restrict (
             id INT PRIMARY KEY,
             user_id INT REFERENCES users (id) ON DELETE RESTRICT
         );",
    );

    // Enforcement on INSERT / UPDATE
    run(
        &mut s,
        "INSERT INTO s1.child_cascade VALUES (10, 1), (20, 2);
         INSERT INTO s1.child_set_null VALUES (20, 2);
         INSERT INTO s1.child_restrict VALUES (30, 3);",
    );
    assert_eq!(
        code(&mut s, "INSERT INTO s1.child_cascade VALUES (99, 999)"),
        "23503"
    );
    assert_eq!(
        code(
            &mut s,
            "UPDATE s1.child_cascade SET user_id = 999 WHERE id = 10"
        ),
        "23503"
    );

    // Parent UPDATE CASCADE and DELETE CASCADE / SET NULL / RESTRICT / NO ACTION across schemas
    assert_eq!(
        code(&mut s, "UPDATE public.users SET id = 22 WHERE id = 2"),
        "23503"
    );
    run(&mut s, "UPDATE public.users SET id = 11 WHERE id = 1;");
    assert_eq!(
        q(
            &mut s,
            "SELECT id, user_id FROM s1.child_cascade ORDER BY id"
        ),
        "10|11;20|2"
    );
    run(&mut s, "DELETE FROM public.users WHERE id = 2;");
    assert_eq!(
        q(
            &mut s,
            "SELECT id, user_id FROM s1.child_cascade ORDER BY id"
        ),
        "10|11"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT id, user_id FROM s1.child_set_null ORDER BY id"
        ),
        "20|NULL"
    );
    assert_eq!(
        code(&mut s, "DELETE FROM public.users WHERE id = 3"),
        "23001"
    );

    // pg_constraint & information_schema introspection
    assert_eq!(
        q(
            &mut s,
            "SELECT c.conname, rn.nspname || '.' || rc.relname, pg_get_constraintdef(c.oid)
             FROM pg_constraint c
             JOIN pg_class tc ON tc.oid = c.conrelid
             JOIN pg_namespace tn ON tn.oid = tc.relnamespace
             JOIN pg_class rc ON rc.oid = c.confrelid
             JOIN pg_namespace rn ON rn.oid = rc.relnamespace
             WHERE tn.nspname = 's1' AND c.contype = 'f'
             ORDER BY c.conname"
        ),
        "child_cascade_user_id_fkey|public.users|FOREIGN KEY (user_id) REFERENCES users(id) ON UPDATE CASCADE ON DELETE CASCADE;child_restrict_user_id_fkey|public.users|FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE RESTRICT;csn_user_fk|public.users|FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE SET NULL"
    );
    assert_eq!(
        q(
            &mut s,
            "SELECT constraint_schema, constraint_name, unique_constraint_schema, delete_rule
             FROM information_schema.referential_constraints
             WHERE constraint_schema = 's1'
             ORDER BY constraint_name"
        ),
        "s1|child_cascade_user_id_fkey|public|CASCADE;s1|child_restrict_user_id_fkey|public|RESTRICT;s1|csn_user_fk|public|SET NULL"
    );

    // Persistence across fresh session (new References cache load)
    let mut s2 = sess(&st);
    assert_eq!(
        code(&mut s2, "INSERT INTO s1.child_cascade VALUES (99, 999)"),
        "23503"
    );
    assert_eq!(
        code(&mut s2, "DELETE FROM public.users WHERE id = 3"),
        "23001"
    );
}

#[test]
fn cross_schema_fk_search_path_precedence_alter_drop_rename_and_truncate() {
    let st = store();
    let mut s = sess(&st);

    run(
        &mut s,
        "CREATE SCHEMA s1;
         CREATE SCHEMA s2;
         CREATE TABLE public.items (id INT PRIMARY KEY);
         CREATE TABLE s1.items (id INT PRIMARY KEY);
         CREATE TABLE s2.items (id INT PRIMARY KEY);
         INSERT INTO public.items VALUES (1);
         INSERT INTO s1.items VALUES (2);
         INSERT INTO s2.items VALUES (3);",
    );

    // With search_path = public, unqualified REFERENCES in s1 resolves to public.items
    run(
        &mut s,
        "SET search_path = public;
         CREATE TABLE s1.ref_pub (id INT PRIMARY KEY, item_id INT REFERENCES items(id));",
    );
    run(&mut s, "INSERT INTO s1.ref_pub VALUES (1, 1);");
    assert_eq!(
        code(&mut s, "INSERT INTO s1.ref_pub VALUES (2, 2)"),
        "23503"
    );

    // With search_path = s1, public, unqualified REFERENCES in s1 resolves to s1.items
    run(
        &mut s,
        "SET search_path = s1, public;
         CREATE TABLE s1.ref_s1 (id INT PRIMARY KEY, item_id INT REFERENCES items(id));
         CREATE TABLE s1.tree (id INT PRIMARY KEY, parent_id INT REFERENCES tree(id) ON DELETE CASCADE);",
    );
    run(&mut s, "INSERT INTO s1.ref_s1 VALUES (1, 2);");
    assert_eq!(code(&mut s, "INSERT INTO s1.ref_s1 VALUES (2, 1)"), "23503");
    run(
        &mut s,
        "INSERT INTO s1.tree VALUES (1, NULL), (2, 1);
         DELETE FROM s1.tree WHERE id = 1;",
    );
    assert_eq!(q(&mut s, "SELECT COUNT(*) FROM s1.tree"), "0");

    // Changing search_path later does NOT change already-resolved FK targets
    run(&mut s, "SET search_path = s2;");
    assert_eq!(
        code(&mut s, "INSERT INTO s1.ref_pub VALUES (3, 3)"),
        "23503"
    );
    assert_eq!(code(&mut s, "INSERT INTO s1.ref_s1 VALUES (3, 3)"), "23503");

    // Unqualified self-reference when schema is NOT on search_path fails with 42P01 (PostgreSQL behavior)
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE s1.bad_tree (id INT PRIMARY KEY, parent_id INT REFERENCES bad_tree(id))"
        ),
        "42P01"
    );
    // Explicit schema qualification works regardless of search_path
    run(
        &mut s,
        "CREATE TABLE s1.ref_s2 (id INT PRIMARY KEY, item_id INT REFERENCES s2.items(id) ON DELETE CASCADE);
         INSERT INTO s1.ref_s2 VALUES (1, 3);",
    );

    // ALTER TABLE ADD FOREIGN KEY and ADD COLUMN ... REFERENCES use search_path
    run(
        &mut s,
        "SET search_path = s2, public;
         CREATE TABLE s1.late (id INT PRIMARY KEY, item_id INT);
         INSERT INTO s1.late VALUES (1, 3);
         ALTER TABLE s1.late ADD CONSTRAINT late_fk FOREIGN KEY (item_id) REFERENCES items(id) ON DELETE CASCADE;
         SET search_path = public;
         ALTER TABLE s1.late ADD COLUMN pub_id INT REFERENCES items(id);",
    );
    run(&mut s, "UPDATE s1.late SET pub_id = 1 WHERE id = 1;");
    assert_eq!(
        code(&mut s, "UPDATE s1.late SET pub_id = 3 WHERE id = 1"),
        "23503"
    );

    // ALTER TABLE RENAME updates cross-schema FK references
    run(&mut s, "ALTER TABLE s2.items RENAME TO renamed_items;");
    assert_eq!(
        code(&mut s, "INSERT INTO s1.ref_s2 VALUES (2, 999)"),
        "23503"
    );
    run(&mut s, "DELETE FROM s2.renamed_items WHERE id = 3;");
    assert_eq!(q(&mut s, "SELECT COUNT(*) FROM s1.ref_s2"), "0");
    assert_eq!(q(&mut s, "SELECT COUNT(*) FROM s1.late"), "0");

    // Referencing a view (explicitly or shadowed via search_path) fails with 42809
    run(
        &mut s,
        "CREATE VIEW s1.items_view AS SELECT id FROM public.items;
         SET search_path = s1, public;",
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE s1.ref_view (id INT PRIMARY KEY, item_id INT REFERENCES items_view(id))"
        ),
        "42809"
    );
    assert_eq!(
        code(
            &mut s,
            "CREATE TABLE s2.ref_view_q (id INT PRIMARY KEY, item_id INT REFERENCES s1.items_view(id))"
        ),
        "42809"
    );

    // TRUNCATE and DROP TABLE dependency checks across schemas
    assert_eq!(code(&mut s, "TRUNCATE public.items"), "0A000");
    run(&mut s, "TRUNCATE public.items CASCADE;");
    assert_eq!(q(&mut s, "SELECT COUNT(*) FROM s1.ref_pub"), "0");
    assert_eq!(code(&mut s, "DROP TABLE public.items"), "2BP01");
    run(&mut s, "DROP TABLE public.items CASCADE;");
    // After CASCADE drop, s1.ref_pub no longer has the FK
    run(&mut s, "INSERT INTO s1.ref_pub VALUES (99, 999);");
}

#[test]
fn legacy_catalog_without_ref_schema_defaults_compatibly() {
    let legacy_json = r#"{
        "id": 10,
        "schema": "public",
        "name": "orders",
        "columns": [
            {"name":"id","data_type":"Int4","nullable":false,"primary_key":true,"unique":false,"auto_increment":false,"default_expr":null,"references":null,"check_expr":null},
            {"name":"user_id","data_type":"Int4","nullable":true,"primary_key":false,"unique":false,"auto_increment":false,"default_expr":null,"references":null,"check_expr":null}
        ],
        "primary_key": [0],
        "unique_constraints": [],
        "foreign_keys": [
            {"columns":[1],"ref_table":"users","ref_columns":["id"]}
        ],
        "check_constraints": [],
        "indexes": []
    }"#;
    let tbl: TableSchema = serde_json::from_str(legacy_json).unwrap();
    assert_eq!(tbl.foreign_keys.len(), 1);
    assert_eq!(tbl.foreign_keys[0].ref_schema, "public");
    assert_eq!(tbl.foreign_keys[0].ref_table, "users");
}
