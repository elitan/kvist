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

/// Not used while there are no known bugs.
#[allow(dead_code)]
const fn bug(name: &'static str, script: &'static str, expected: &'static str) -> Bug {
    Bug {
        name,
        script,
        expected,
    }
}

pub const BUGS: &[Bug] = &[];

/// If random scripts can use what this bug is in.
pub fn works(name: &str) -> bool {
    BUGS.iter().all(|b| b.name != name)
}
