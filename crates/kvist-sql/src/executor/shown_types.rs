//! Which columns of a result have a type of their own that Kvist stores as `text`: enums and
//! `varchar`. Also `int2vector` and `oidvector` in the catalog, which are arrays in Kvist. Clients see it in the description of the result.

use std::cell::OnceCell;

use super::*;
use crate::ctid::relations_in;
use crate::pg_catalog::{enum_array_type_oid, enum_type_oid};
use crate::types::ShownType;
use crate::typing::NamedTypes;

/// The types in the catalog, read once for all columns.
pub(super) struct ShownTypes<'a> {
    session: &'a Session,
    enums: OnceCell<Vec<EnumSchema>>,
}

impl<'a> ShownTypes<'a> {
    pub(super) fn new(session: &'a Session) -> Self {
        Self {
            session,
            enums: OnceCell::new(),
        }
    }

    /// The type of a column.
    pub(super) fn of_column(&self, c: &ColumnDef) -> DataType {
        let shown = match (&c.type_display, c.char_max_length) {
            _ if !is_text(&c.data_type) => None,
            (Some(name), _) => self.named(name),
            (None, Some(_)) => Some(ShownType::VARCHAR),
            (None, None) => None,
        };
        shown.map_or_else(|| c.data_type.clone(), |s| s.of(&c.data_type))
    }
}

impl NamedTypes for ShownTypes<'_> {
    fn named(&self, name: &str) -> Option<ShownType> {
        let found = self.session.find_enum(name).ok()??;
        let load = || {
            self.session
                .with_view(|v| list_enums(v))
                .unwrap_or_default()
        };
        let i = (self.enums.get_or_init(load).iter())
            .position(|e| e.schema == found.schema && e.name == found.name)?;
        Some(ShownType {
            oid: enum_type_oid(i) as i32,
            array: enum_array_type_oid(i) as i32,
        })
    }
}

fn is_text(t: &DataType) -> bool {
    match t {
        DataType::Text => true,
        DataType::Array(item) => **item == DataType::Text,
        _ => false,
    }
}

fn is_int_list(t: &DataType) -> bool {
    matches!(t, DataType::Array(item) if matches!(**item, DataType::Int2 | DataType::Int4))
}

impl Session {
    /// The columns that a statement returns, without running it. `params` has the types of its
    /// parameters.
    pub fn describe(&self, stmt: &Statement, params: &[Option<DataType>]) -> Vec<ColumnInfo> {
        let _zone_guard = self.use_time_zone();
        let mut columns = self.columns_of(stmt, params);
        self.name_types(stmt, params, &mut columns);
        columns
    }

    /// Set the `own_oid` of the columns that `stmt` returns.
    pub fn name_types(
        &self,
        stmt: &Statement,
        params: &[Option<DataType>],
        columns: &mut [ColumnInfo],
    ) {
        let reads_catalog = || match stmt {
            Statement::Query(q) => (relations_in(q).iter())
                .any(|(schema, name)| is_system_name(schema.as_deref(), name)),
            _ => false,
        };
        if !columns.iter().any(|c| is_text(&c.data_type))
            && !(columns.iter().any(|c| is_int_list(&c.data_type)) && reads_catalog())
        {
            return;
        }
        let shown = self.shown_columns(stmt, params);
        if shown.len() != columns.len() {
            return;
        }
        for (column, shown) in columns.iter_mut().zip(shown) {
            let oid = match &shown.data_type {
                DataType::Shown(t) if t.is_vector() => {
                    column.own_oid = is_int_list(&column.data_type).then_some(t.oid);
                    continue;
                }
                DataType::Shown(t) => Some(t.oid),
                DataType::Array(item) => match &**item {
                    DataType::Shown(t) => Some(t.array),
                    _ => None,
                },
                _ => None,
            };
            column.own_oid = oid.filter(|_| is_text(&column.data_type));
        }
    }
}
