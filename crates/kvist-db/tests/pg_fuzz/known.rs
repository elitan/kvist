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
    bug(
        "greatest of enums",
        "CREATE TYPE mood AS ENUM ('sad', 'ok');
         SELECT greatest('sad'::mood, 'ok'::mood) AS c",
        "c:own\n ok\nSELECT 1\n",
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
