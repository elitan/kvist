//! Tests for GitHub issue #535 (`pg_partition_root`) and `@supabase/pg-delta`
//! catalog, function, setting, and per-branch `pg_database.oid` compatibility.

mod common;

use common::*;
use kvist_sql::Session;
use kvist_sql::types::{DataType, Value};

#[test]
fn issue_535_pg_partition_root_direct_and_zero_row_cte() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SCHEMA app;
         CREATE TABLE items (id INT PRIMARY KEY, name TEXT);
         CREATE TABLE app.orders (id INT PRIMARY KEY);
         CREATE INDEX items_name_idx ON items (name);",
    );

    // 1. Direct calls with regclass, schema-qualified regclass, catalog regclass, OID, ints, NULL.
    assert_eq!(
        rows(&mut s, "SELECT pg_partition_root('items'::regclass)"),
        "items"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_catalog.pg_partition_root('items'::regclass)"
        ),
        "items"
    );
    assert_eq!(
        rows(&mut s, "SELECT pg_partition_root('app.orders'::regclass)"),
        "app.orders"
    );
    assert_eq!(
        rows(&mut s, "SELECT pg_partition_root('pg_class'::regclass)"),
        "pg_class"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_partition_root(12345::oid), pg_partition_root(12345),
                    pg_partition_root(12345::int8), pg_partition_root(0::oid),
                    pg_partition_root(NULL)"
        ),
        "~|~|~|~|~"
    );

    // OID coercion, text cast, equality comparisons, nested calls, and search_path visibility.
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_partition_root('items'::regclass) = 'items'::regclass,
                    pg_partition_root('items'::regclass)::oid = 'items'::regclass::oid,
                    pg_partition_root('items'::regclass)::text,
                    pg_partition_root(to_regclass('items')),
                    pg_partition_root(to_regclass('no_such_table')),
                    pg_partition_root(pg_partition_root('items'::regclass))
             "
        ),
        "t|t|items|items|~|items"
    );

    // Column name defaults to `pg_partition_root`.
    let direct = s
        .execute_sql("SELECT pg_partition_root('items'::regclass)")
        .unwrap()
        .remove(0);
    assert_eq!(direct.columns[0].name, "pg_partition_root");

    // Passing `c.oid::regclass` still works when `search_path` excludes `public`.
    run(&mut s, "SET search_path = app");
    assert_eq!(
        rows(
            &mut s,
            "SELECT pg_partition_root(c.oid), pg_partition_root(c.oid::regclass)
             FROM pg_class c
             WHERE c.relname IN ('items', 'orders')
             ORDER BY c.relname"
        ),
        "public.items|public.items\norders|orders"
    );
    run(&mut s, "SET search_path = public");

    // 2. Exact #535 0-row CTE repro: `root` must NOT infer `text` (OID 25),
    //    so `COALESCE(pr.root, i.inhparent)` succeeds.
    let cte_sql = "WITH proot AS (
                     SELECT c.oid, pg_partition_root(c.oid) AS root
                     FROM pg_class c
                     WHERE c.relispartition
                   )
                   SELECT COALESCE(pr.root, i.inhparent) AS parent_oid
                   FROM pg_class c
                   LEFT JOIN proot pr ON pr.oid = c.oid
                   LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
                   LIMIT 1";
    let res = s.execute_sql(cte_sql).unwrap().remove(0);
    assert_eq!(res.columns.len(), 1);
    assert_eq!(res.columns[0].data_type, DataType::Oid);
    assert_eq!(res.rows.len(), 1);
    assert_eq!(res.rows[0][0], Value::Null);

    // Same pattern via derived subquery and explicit `pr.root` projection from 0-row CTE.
    let subq_sql = "SELECT COALESCE(pr.root, i.inhparent) AS parent_oid
                    FROM pg_class c
                    LEFT JOIN (
                      SELECT c.oid, pg_partition_root(c.oid) AS root
                      FROM pg_class c
                      WHERE c.relispartition
                    ) pr ON pr.oid = c.oid
                    LEFT JOIN pg_inherits i ON i.inhrelid = c.oid
                    LIMIT 1";
    let res2 = s.execute_sql(subq_sql).unwrap().remove(0);
    assert_eq!(res2.columns[0].data_type, DataType::Oid);
    assert_eq!(res2.rows, vec![vec![Value::Null]]);

    let cte_root_only = "WITH proot AS (
                           SELECT c.oid, pg_partition_root(c.oid) AS root
                           FROM pg_class c
                           WHERE c.relispartition
                         )
                         SELECT pr.root FROM proot pr";
    let res3 = s.execute_sql(cte_root_only).unwrap().remove(0);
    assert_eq!(res3.columns[0].data_type, DataType::Oid);
    assert!(res3.rows.is_empty());

    // Comparison against `pg_class.oid` in WHERE works.
    assert_eq!(
        rows(
            &mut s,
            "SELECT relname FROM pg_class WHERE relkind = 'r' AND pg_partition_root(oid) = oid ORDER BY relname"
        ),
        "items\norders"
    );

    // Non-existent relation string errors like regclass cast (42P01).
    assert_eq!(
        code(&mut s, "SELECT pg_partition_root('does_not_exist')"),
        "42P01"
    );
}

#[test]
fn distinct_per_branch_pg_database_oid_and_pg_control_system() {
    let st = store();
    st.create_branch("dev", "main").unwrap();
    st.create_branch("staging", "dev").unwrap();

    let mut s_main = Session::new(st.clone(), "main");
    let mut s_main_2 = Session::new(st.clone(), "main");
    let mut s_dev = Session::new(st.clone(), "dev");
    let mut s_dev_2 = Session::new(st.clone(), "dev");
    let mut s_staging = Session::new(st.clone(), "staging");

    let fingerprint_sql = "SELECT s.system_identifier, d.oid, sd.datid
                           FROM pg_catalog.pg_control_system() s,
                                pg_catalog.pg_database d,
                                pg_catalog.pg_stat_database sd
                           WHERE d.datname = current_database()
                             AND sd.datname = current_database()";

    let fp = |s: &mut Session| -> (i64, i64, i64) {
        let res = s.execute_sql(fingerprint_sql).unwrap().remove(0);
        assert_eq!(res.rows.len(), 1);
        let r = &res.rows[0];
        let Value::Int64(sys_id) = r[0] else {
            panic!("expected int8 system_identifier, got {:?}", r[0]);
        };
        let Value::Int64(db_oid) = r[1] else {
            panic!("expected int4 pg_database.oid, got {:?}", r[1]);
        };
        let Value::Int64(stat_datid) = r[2] else {
            panic!("expected int4 pg_stat_database.datid, got {:?}", r[2]);
        };
        assert!(sys_id > 0);
        assert!(db_oid > 0 && db_oid <= i64::from(i32::MAX));
        assert_eq!(
            db_oid, stat_datid,
            "pg_stat_database.datid must match pg_database.oid"
        );
        (sys_id, db_oid, stat_datid)
    };

    let (sys_main, oid_main, _) = fp(&mut s_main);
    let (sys_main_2, oid_main_2, _) = fp(&mut s_main_2);
    let (sys_dev, oid_dev, _) = fp(&mut s_dev);
    let (sys_dev_2, oid_dev_2, _) = fp(&mut s_dev_2);
    let (sys_staging, oid_staging, _) = fp(&mut s_staging);

    // Same cluster system_identifier across branches of the same store.
    assert_eq!(sys_main, sys_dev);
    assert_eq!(sys_dev, sys_staging);

    // Deterministic within a branch.
    assert_eq!(sys_main, sys_main_2);
    assert_eq!(sys_dev, sys_dev_2);
    assert_eq!(oid_main, oid_main_2);
    assert_eq!(oid_dev, oid_dev_2);

    // Distinct across branches!
    assert_ne!(oid_main, oid_dev);
    assert_ne!(oid_main, oid_staging);
    assert_ne!(oid_dev, oid_staging);

    // User databases on each branch also get distinct deterministic OIDs.
    run(&mut s_main, "CREATE DATABASE app");
    run(&mut s_dev, "CREATE DATABASE app");
    let main_app_oid = rows(
        &mut s_main,
        "SELECT oid FROM pg_database WHERE datname = 'app'",
    );
    let dev_app_oid = rows(
        &mut s_dev,
        "SELECT oid FROM pg_database WHERE datname = 'app'",
    );
    assert_ne!(main_app_oid, dev_app_oid);
    assert_ne!(main_app_oid, oid_main.to_string());
    assert_ne!(dev_app_oid, oid_dev.to_string());

    // pg_stat_database.datid matches pg_database.oid for non-default database too.
    let mut s_dev_app = Session::new_for_database(st.clone(), "dev", "app");
    let (_, dev_app_fp_oid, dev_app_stat_id) = fp(&mut s_dev_app);
    assert_eq!(dev_app_fp_oid.to_string(), dev_app_oid);
    assert_eq!(dev_app_fp_oid, dev_app_stat_id);
}

#[test]
fn pg_delta_catalog_tables_functions_and_settings() {
    let st = store();
    let mut s = sess(&st);
    run(
        &mut s,
        "CREATE SCHEMA app;
         CREATE TABLE app.accounts (
             id INT PRIMARY KEY,
             email TEXT NOT NULL UNIQUE
         );
         CREATE VIEW app.active_accounts AS SELECT id, email FROM app.accounts;",
    );

    // Required settings & SET LOCAL search_path TO 'pg_catalog' + set_config('jit', 'off', true).
    assert_eq!(
        rows(
            &mut s,
            "SELECT current_setting('max_locks_per_transaction')::int,
                    current_setting('max_connections')::int,
                    current_setting('max_prepared_transactions')::int"
        ),
        "64|100|0"
    );
    assert_eq!(code(&mut s, "SET max_locks_per_transaction = 128"), "55P02");
    assert_eq!(code(&mut s, "SET max_prepared_transactions = 10"), "55P02");

    run(&mut s, "BEGIN");
    assert_eq!(rows(&mut s, "SELECT set_config('jit', 'off', true)"), "off");
    run(&mut s, "SET LOCAL search_path TO 'pg_catalog'");
    assert_eq!(
        rows(&mut s, "SELECT current_setting('search_path')"),
        "pg_catalog"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) > 0 FROM pg_class WHERE relname = 'accounts'"
        ),
        "t"
    );
    run(&mut s, "COMMIT");
    assert_eq!(
        rows(&mut s, "SELECT current_setting('search_path')"),
        "public"
    );

    // Partitioning, rule, and ACL functions.
    let fn_res = s
        .execute_sql(
            "SELECT pg_get_partkeydef('app.accounts'::regclass),
                    pg_get_ruledef(0),
                    pg_get_ruledef(0, true),
                    COALESCE(c.relacl, acldefault('r', c.relowner))
             FROM pg_class c
             WHERE c.oid = 'app.accounts'::regclass",
        )
        .unwrap()
        .remove(0);
    assert_eq!(fn_res.rows.len(), 1);
    assert_eq!(fn_res.columns[0].data_type, DataType::Text);
    assert_eq!(fn_res.columns[1].data_type, DataType::Text);
    assert_eq!(fn_res.columns[2].data_type, DataType::Text);
    assert_eq!(
        fn_res.columns[3].data_type,
        DataType::Array(Box::new(DataType::Text))
    );
    assert!(fn_res.rows[0].iter().all(Value::is_null));

    // pg_proc lists all pg-delta catalog helpers.
    assert_eq!(
        rows(
            &mut s,
            "SELECT proname, count(*)
             FROM pg_proc
             WHERE proname IN (
                 'pg_partition_root',
                 'pg_partition_tree',
                 'pg_get_partkeydef',
                 'pg_get_ruledef',
                 'pg_control_system',
                 'aclexplode',
                 'acldefault'
             )
             GROUP BY proname
             ORDER BY proname"
        ),
        "acldefault|1\naclexplode|1\npg_control_system|1\npg_get_partkeydef|1\npg_get_ruledef|2\npg_partition_root|1\npg_partition_tree|1"
    );

    // Every virtual catalog table pg-delta queries unconditionally must exist with PG 17 columns.
    for (table, cols) in [
        (
            "pg_partitioned_table",
            "partrelid, partstrat, partnatts, partdefid, partattrs, partclass, partcollation, partexprs",
        ),
        (
            "pg_init_privs",
            "objoid, classoid, objsubid, privtype, initprivs",
        ),
        (
            "pg_default_acl",
            "oid, defaclrole, defaclnamespace, defaclobjtype, defaclacl",
        ),
        (
            "pg_auth_members",
            "oid, roleid, member, grantor, admin_option, inherit_option, set_option",
        ),
        ("pg_db_role_setting", "setdatabase, setrole, setconfig"),
        (
            "pg_event_trigger",
            "oid, evtname, evtevent, evtowner, evtfoid, evtenabled, evttags",
        ),
        (
            "pg_foreign_data_wrapper",
            "oid, fdwname, fdwowner, fdwhandler, fdwvalidator, fdwacl, fdwoptions",
        ),
        (
            "pg_foreign_server",
            "oid, srvname, srvowner, srvfdw, srvtype, srvversion, srvacl, srvoptions",
        ),
        ("pg_foreign_table", "ftrelid, ftserver, ftoptions"),
        ("pg_user_mapping", "oid, umuser, umserver, umoptions"),
        (
            "pg_user_mappings",
            "umid, srvid, srvname, umuser, usename, umoptions",
        ),
        (
            "pg_publication",
            "oid, pubname, pubowner, puballtables, pubinsert, pubupdate, pubdelete, pubtruncate, pubviaroot",
        ),
        ("pg_publication_namespace", "oid, pnpubid, pnnspid"),
        (
            "pg_publication_rel",
            "oid, prpubid, prrelid, prqual, prattrs",
        ),
        (
            "pg_subscription",
            "oid, subdbid, subskiplsn, subname, subowner, subenabled, subbinary, substream, subtwophasestate, subdisableonerr, subpasswordrequired, subrunasowner, subfailover, subconninfo, subslotname, subsynccommit, subpublications, suborigin",
        ),
        (
            "pg_subscription_rel",
            "srsubid, srrelid, srsubstate, srsublsn",
        ),
        ("pg_seclabel", "objoid, classoid, objsubid, provider, label"),
        ("pg_shseclabel", "objoid, classoid, provider, label"),
        (
            "pg_rewrite",
            "oid, rulename, ev_class, ev_type, ev_enabled, is_instead, ev_qual, ev_action",
        ),
        (
            "pg_operator",
            "oid, oprname, oprnamespace, oprowner, oprkind, oprcanmerge, oprcanhash, oprleft, oprright, oprresult, oprcom, oprnegate, oprcode, oprrest, oprjoin",
        ),
        (
            "pg_aggregate",
            "aggfnoid, aggkind, aggnumdirectargs, aggtransfn, aggfinalfn",
        ),
        (
            "pg_statistic_ext",
            "oid, stxrelid, stxname, stxnamespace, stxowner, stxstattarget, stxkeys, stxkind, stxexprs",
        ),
        (
            "pg_prepared_xacts",
            "transaction, gid, prepared, owner, database",
        ),
    ] {
        let sql = format!("SELECT {cols} FROM pg_catalog.{table}");
        let res = s
            .execute_sql(&sql)
            .unwrap_or_else(|e| panic!("failed {sql}: {e}"))
            .remove(0);
        assert!(res.rows.is_empty(), "expected empty catalog {table}");
    }

    // Populated core catalogs expose the extra PG 17 columns pg-delta selects.
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) > 0 FROM pg_am WHERE amname = 'btree' AND amhandler = '-'"
        ),
        "t"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) > 0 FROM pg_opclass WHERE opcname = 'int4_ops'"
        ),
        "t"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT rolname, rolvaliduntil, rolconfig FROM pg_roles WHERE rolname = 'postgres'"
        ),
        "postgres|~|~"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT rolname, rolvaliduntil FROM pg_authid WHERE rolname = 'postgres'"
        ),
        "postgres|~"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT spcname, spcacl, spcoptions FROM pg_tablespace WHERE spcname = 'pg_default'"
        ),
        "pg_default|~|~"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT collname, colllocale, collicurules, collversion FROM pg_collation WHERE collname = 'C'"
        ),
        "C|~|~|~"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT lanname, lanplcallfoid, laninline, lanvalidator, lanacl FROM pg_language WHERE lanname = 'sql'"
        ),
        "sql|0|0|0|~"
    );
    assert_eq!(
        rows(
            &mut s,
            "SELECT count(*) > 0 FROM pg_available_extensions JOIN pg_available_extension_versions USING (name)"
        ),
        "t"
    );

    // Catalog regclass OIDs used in pg_depend / pg_description / pg_seclabel filters.
    assert_eq!(
        rows(
            &mut s,
            "SELECT 'pg_policy'::regclass::oid,
                    'pg_authid'::regclass::oid,
                    'pg_database'::regclass::oid,
                    'pg_partitioned_table'::regclass::oid,
                    'pg_foreign_data_wrapper'::regclass::oid,
                    'pg_subscription'::regclass::oid"
        ),
        "3256|1260|1262|3350|2328|6100"
    );

    // Representative pg-delta table + partition + dependency extraction query.
    let extract_tables = "WITH proot AS (
                            SELECT c.oid, pg_partition_root(c.oid) AS root
                            FROM pg_catalog.pg_class c
                            WHERE c.relispartition
                          )
                          SELECT n.nspname,
                                 c.relname,
                                 c.relkind,
                                 pt.partstrat,
                                 pg_catalog.pg_get_partkeydef(c.oid) AS partkey,
                                 COALESCE(pr.root, i.inhparent) AS parent_oid,
                                 sl.label AS seclabel
                          FROM pg_catalog.pg_class c
                          JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                          LEFT JOIN pg_catalog.pg_partitioned_table pt ON pt.partrelid = c.oid
                          LEFT JOIN proot pr ON pr.oid = c.oid
                          LEFT JOIN pg_catalog.pg_inherits i ON i.inhrelid = c.oid
                          LEFT JOIN pg_catalog.pg_seclabel sl
                                 ON sl.objoid = c.oid AND sl.classoid = 'pg_class'::regclass
                          LEFT JOIN pg_catalog.pg_foreign_table ft ON ft.ftrelid = c.oid
                          WHERE n.nspname = 'app' AND c.relkind IN ('r', 'p')
                          ORDER BY c.relname";
    assert_eq!(rows(&mut s, extract_tables), "app|accounts|r|~|~|~|~");
}
