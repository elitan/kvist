//! `CALL` and `DO`: running a procedure or anonymous code block as a statement of its own.
//!
//! Procedures and `DO` blocks see what the transaction has done so far, and what they do stays if
//! the transaction commits. `COMMIT` and `ROLLBACK` inside them are not supported.

use super::*;
use crate::ast::{CallStmt, DoStmt, FunctionKind};
use crate::plpgsql::{Params, Returned};

/// The `OUT` and `INOUT` arguments after a call.
pub(super) struct CallResult {
    pub columns: Vec<ColumnInfo>,
    /// The position of each in the call (`None` if defaulted), and its value.
    pub values: Vec<(Option<usize>, Value)>,
}

impl Session {
    pub(super) fn exec_call(
        &mut self,
        call: &CallStmt,
        params: &[Value],
    ) -> SqlResult<QueryResult> {
        let params = Params {
            values: params.to_vec(),
            types: self.param_types.get_mut().clone(),
        };
        let done = match self.tx {
            Some(_) => self.call_procedure(call, &params)?,
            None => self.run_in_own_tx("CALL", |s| s.call_procedure(call, &params))?,
        };
        if done.columns.is_empty() {
            return Ok(QueryResult::empty("CALL"));
        }
        let row = done.values.into_iter().map(|(_, value)| value).collect();
        Ok(QueryResult {
            command_tag: "CALL".into(),
            ..QueryResult::rows(done.columns, vec![row])
        })
    }

    pub(super) fn exec_do(&mut self, do_stmt: &DoStmt) -> SqlResult<QueryResult> {
        let language = do_stmt.language.as_deref().unwrap_or("plpgsql");
        match language {
            "plpgsql" => {}
            "sql" | "internal" => {
                return Err(SqlError::feature_not_supported(format!(
                    "language \"{language}\" does not support inline code execution"
                )));
            }
            other => {
                return Err(SqlError::Pg {
                    code: "42704",
                    message: format!("language \"{other}\" does not exist"),
                });
            }
        }
        let block = crate::plpgsql::parse_do_block(&do_stmt.body)?;
        match self.tx {
            Some(_) => self.run_do_block(&block)?,
            None => self.run_in_own_tx("DO", |s| s.run_do_block(&block))?,
        }
        Ok(QueryResult::empty("DO"))
    }

    /// Run a `DO` block in the open transaction.
    #[inline(never)]
    pub(super) fn run_do_block(&mut self, block: &crate::plpgsql::Function) -> SqlResult<()> {
        self.end_functions(Ok(()))?;
        self.restart_budget();
        self.interrupted(|s| s.call_do_block(block))
    }

    /// Run a procedure in the open transaction.
    #[inline(never)]
    pub(super) fn call_procedure(
        &mut self,
        call: &CallStmt,
        params: &Params,
    ) -> SqlResult<CallResult> {
        let routine = self.bind_procedure(&call.name, &call.args, params)?;
        // What functions in the arguments have done comes first.
        self.end_functions(Ok(()))?;
        self.restart_budget();
        let returned = self.interrupted(|s| s.run_routine(&routine))?;
        let columns = self.procedure_columns(&routine.function().schema)?;
        let outputs = routine.outputs();
        let values = match returned {
            Returned::Void => Vec::new(),
            Returned::Value(value) => vec![value],
            Returned::Record(record) if outputs.len() == 1 => vec![record.to_value()?],
            Returned::Record(record) => record.values.unwrap_or_default(),
            Returned::Rows(_) => return Err(SqlError::internal("a procedure returned rows")),
        };
        let values = outputs.into_iter().zip(values).collect();
        Ok(CallResult { columns, values })
    }

    /// The columns of the result of `CALL`.
    pub(super) fn procedure_columns(
        &self,
        procedure: &FunctionSchema,
    ) -> SqlResult<Vec<ColumnInfo>> {
        match procedure.args.iter().any(|a| a.is_output()) {
            true => self.columns_of_function(procedure, ""),
            false => Ok(Vec::new()),
        }
    }

    /// The same before the call. Nothing if there is no such procedure, which the call will report.
    pub(super) fn describe_call(
        &self,
        call: &CallStmt,
        types: &[Option<DataType>],
    ) -> Vec<ColumnInfo> {
        (self
            .find_routine(&call.name, &call.args, types, FunctionKind::Procedure)
            .ok())
        .and_then(|procedure| self.procedure_columns(&procedure).ok())
        .unwrap_or_default()
    }
}

/// For a built-in function, all of which are only for expressions.
pub(super) fn not_a_procedure(name: &str) -> SqlError {
    SqlError::Pg {
        code: "42809",
        message: format!("{name} is not a procedure"),
    }
    .with_hint("To call a function, use SELECT.")
}

/// The other kind of routine has this name.
pub(super) fn wrong_kind(function: &FunctionSchema, wanted: FunctionKind) -> SqlError {
    let (is, hint) = match wanted {
        FunctionKind::Function => ("is a procedure", "To call a procedure, use CALL."),
        FunctionKind::Procedure => ("is not a procedure", "To call a function, use SELECT."),
    };
    SqlError::Pg {
        code: "42809",
        message: format!("{} {is}", function.signature()),
    }
    .with_hint(hint)
}
