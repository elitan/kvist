//! `CALL`: running a procedure as a statement of its own.
//!
//! Procedures are functions without a result, see [`super::functions`]. They see what the
//! transaction has done so far, and what they do stays if the transaction commits. `COMMIT` and
//! `ROLLBACK` in a procedure are not supported.

use super::*;
use crate::ast::{CallStmt, FunctionKind};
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
