//! Bugs that the fuzzer found and that are not fixed yet.
//!
//! Random scripts leave out what is here, as they would find it again and again. After fixing one,
//! delete it here: then they use it too.

pub struct Bug {
    /// What random scripts look for with [`works`]. Here also the SQL of an expression in
    /// `expressions.rs`.
    pub name: &'static str,
    pub script: &'static str,
    /// The last answer of PostgreSQL. Only the SQLSTATE if it is an error.
    pub expected: &'static str,
}

const fn bug(name: &'static str, script: &'static str, expected: &'static str) -> Bug {
    Bug {
        name,
        script,
        expected,
    }
}

pub const BUGS: &[Bug] = &[
    // Functions that are missing.
    bug(
        "mod($1, -3)",
        "SELECT mod(7, -3) AS c",
        "c:23\n 1\nSELECT 1\n",
    ),
    bug(
        "sign($1)::int",
        "SELECT sign(-5) AS c",
        "c:701\n -1\nSELECT 1\n",
    ),
    bug(
        "initcap($1)",
        "SELECT initcap('b aB') AS c",
        "c:25\n B Ab\nSELECT 1\n",
    ),
    bug(
        "reverse($1)",
        "SELECT reverse('ab') AS c",
        "c:25\n ba\nSELECT 1\n",
    ),
    bug(
        "translate($1, 'ab', 'x')",
        "SELECT translate('abc', 'ab', 'x') AS c",
        "c:25\n xc\nSELECT 1\n",
    ),
    bug(
        "to_hex($1)",
        "SELECT to_hex(255) AS c",
        "c:25\n ff\nSELECT 1\n",
    ),
    bug(
        "div($1, 0.3)",
        "SELECT div(1.0, 0.3) AS c",
        "c:1700\n 3\nSELECT 1\n",
    ),
    bug(
        "isfinite($1)",
        "SELECT isfinite(date '2024-01-01') AS c",
        "c:16\n t\nSELECT 1\n",
    ),
    bug(
        "jsonb_pretty($1)",
        "SELECT jsonb_pretty('{}') AS c",
        "c:25\n {\\n}\nSELECT 1\n",
    ),
    bug(
        "array_replace($1, 1, 5)",
        "SELECT array_replace(ARRAY[1, 2], 1, 5) AS c",
        "c:1007\n {5,2}\nSELECT 1\n",
    ),
    bug(
        "jsonb_path_exists($1, '$.k ? (@ > 0)')",
        "SELECT jsonb_path_exists('{\"k\": 1}', '$.k ? (@ > 0)') AS c",
        "c:16\n t\nSELECT 1\n",
    ),
    bug("bit_or", "SELECT bit_or(5) AS c", "c:23\n 5\nSELECT 1\n"),
    bug(
        "ascii($1)",
        "SELECT ascii('a') AS c",
        "c:23\n 97\nSELECT 1\n",
    ),
    bug(
        "array_remove(ARRAY[$1, 1], 1)",
        "SELECT array_remove(ARRAY[1, 2], 1) AS c",
        "c:1007\n {2}\nSELECT 1\n",
    ),
    bug("($1 # 5)", "SELECT 1 # 5 AS c", "c:23\n 4\nSELECT 1\n"),
    bug(
        "greatest of enums",
        "CREATE TYPE mood AS ENUM ('sad', 'ok');
         SELECT greatest('sad'::mood, 'ok'::mood) AS c",
        "c:own\n ok\nSELECT 1\n",
    ),
    bug(
        "types of varchar",
        "CREATE TABLE t (c varchar(5));
         SELECT c FROM t GROUP BY c",
        "c:1043\nSELECT 0\n",
    ),
    bug(
        "types of enums",
        "CREATE TYPE mood AS ENUM ('sad', 'ok');
         CREATE TABLE t (c mood);
         SELECT c FROM t GROUP BY c",
        "c:own\nSELECT 0\n",
    ),
    bug(
        "zeros of numbers in jsonb",
        "SELECT to_jsonb(3.00) AS c",
        "c:3802\n 3.00\nSELECT 1\n",
    ),
    bug(
        "infinity",
        "SELECT 'infinity'::date AS c, '-infinity'::timestamptz AS d",
        "c:1082|d:1184\n infinity|-infinity\nSELECT 1\n",
    ),
    bug(
        "inet contains",
        "SELECT '10.0.0.1'::inet << '10.0.0.0/8' AS c",
        "c:16\n t\nSELECT 1\n",
    ),
    bug(
        "compare arrays of arrays",
        "SELECT '{{1,2},{3,4}}'::int[] > '{2,1}'::int[] AS c",
        "c:16\n f\nSELECT 1\n",
    ),
    // Closes the connection.
    bug(
        "recursive query without columns",
        "CREATE TABLE t (id int);
         INSERT INTO t VALUES (1);
         WITH RECURSIVE r (id) AS (SELECT id FROM t UNION SELECT FROM r) SELECT id FROM r",
        "42601",
    ),
];

/// If random scripts can use what this bug is in.
pub fn works(name: &str) -> bool {
    BUGS.iter().all(|b| b.name != name)
}
