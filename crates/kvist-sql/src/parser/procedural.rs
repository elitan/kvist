//! `CALL`, `DO`, and `LOCK TABLE`.

use kvist_store::TableLockMode;

use super::*;
use crate::ast::{CallStmt, DoStmt, LockTablesStmt};

impl Parser {
    /// What follows `CALL`.
    pub(super) fn parse_call(&mut self) -> SqlResult<Statement> {
        match self.parse_expr()? {
            Expr::Function {
                name,
                function_id: None,
                args,
                distinct: false,
                over: None,
                filter: None,
                order_by,
            } if order_by.is_empty() => Ok(Statement::Call(CallStmt { name, args })),
            _ => Err(SqlError::syntax("expected a procedure after CALL")),
        }
    }

    /// What follows `DO`: `[LANGUAGE lang_name] code` in either order.
    pub(super) fn parse_do(&mut self) -> SqlResult<Statement> {
        let mut language: Option<String> = None;
        let mut body: Option<String> = None;
        while !self.at_eof() && !matches!(self.peek(), Token::Semi) {
            if self.eat_kw("LANGUAGE") {
                let given = self.parse_string_or_ident()?;
                set_once(&mut language, given)?;
            } else if matches!(self.peek(), Token::StringLit(_)) {
                let text = self.parse_string_lit()?;
                set_once(&mut body, text)?;
            } else {
                return Err(SqlError::syntax(format!(
                    "unexpected {:?} in DO statement",
                    self.peek()
                )));
            }
        }
        let body = body.ok_or_else(|| SqlError::syntax("no inline code specified"))?;
        Ok(Statement::Do(DoStmt { language, body }))
    }

    /// What follows `LOCK`.
    pub(super) fn parse_lock(&mut self) -> SqlResult<Statement> {
        let _ = self.eat_kw("TABLE");
        let mut tables = Vec::new();
        loop {
            // There are no tables that inherit from others.
            let _ = self.eat_kw("ONLY");
            tables.push(self.parse_object_name()?);
            let _ = self.eat(&Token::Star);
            if !self.eat(&Token::Comma) {
                break;
            }
        }
        let mut mode = TableLockMode::AccessExclusive;
        if self.eat_kw("IN") {
            mode = self.parse_lock_mode()?;
            self.expect_kw("MODE")?;
        }
        Ok(Statement::LockTables(LockTablesStmt {
            tables,
            mode,
            nowait: self.eat_kw("NOWAIT"),
        }))
    }

    fn parse_lock_mode(&mut self) -> SqlResult<TableLockMode> {
        use TableLockMode::*;
        let modes: [(&[&str], TableLockMode); 8] = [
            (&["ACCESS", "SHARE"], AccessShare),
            (&["ROW", "SHARE"], RowShare),
            (&["ROW", "EXCLUSIVE"], RowExclusive),
            (&["SHARE", "UPDATE", "EXCLUSIVE"], ShareUpdateExclusive),
            (&["SHARE", "ROW", "EXCLUSIVE"], ShareRowExclusive),
            // After the longer ones that start like it.
            (&["SHARE"], Share),
            (&["EXCLUSIVE"], Exclusive),
            (&["ACCESS", "EXCLUSIVE"], AccessExclusive),
        ];
        let is_next = |words: &[&str]| (0..words.len()).all(|i| self.is_kw_at(i, words[i]));
        let Some((words, mode)) = modes.into_iter().find(|(words, _)| is_next(words)) else {
            return Err(SqlError::syntax(format!(
                "expected a lock mode such as SHARE or ACCESS EXCLUSIVE, found {:?}",
                self.peek()
            )));
        };
        for word in words {
            self.expect_kw(word)?;
        }
        Ok(mode)
    }
}
