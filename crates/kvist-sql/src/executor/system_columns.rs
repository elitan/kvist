//! System columns are only materialized for statements that mention them.
use super::*;

pub(super) use crate::ctid::SYSTEM_COLUMNS as COLUMNS;

pub(super) fn bind(
    names: &mut Vec<(Option<String>, String)>,
    types: &mut Vec<DataType>,
    qualifier: &str,
) {
    for (name, ty) in COLUMNS {
        names.push((Some(qualifier.into()), name.into()));
        types.push(ty);
    }
}

pub(super) fn append(row: &mut Vec<Value>, table: &TableSchema, xmin: u32, xmax: u32) {
    // Kvist does not store PostgreSQL command IDs or row-level lock marks.
    row.extend([
        Value::Int64(xmin.into()),
        Value::Int64(xmax.into()),
        Value::Int64(0),
        Value::Int64(0),
        Value::Int64(crate::pg_catalog::table_oid(table.id)),
    ]);
}

pub(super) fn ensure_xid(
    transaction_id: &OnceCell<u32>,
    store: &KvistStore,
    registration: Option<&kvist_store::SessionRegistration>,
) -> u32 {
    *transaction_id.get_or_init(|| {
        let id = store.next_sql_xid();
        if let Some(reg) = registration {
            reg.set_backend_xid(Some(id));
        }
        id
    })
}

impl Session {
    /// Commit IDs are allocated after RETURNING. Assign an independent SQL
    /// transaction ID on demand, shared by every row written by the transaction.
    pub(super) fn xid(&self) -> u32 {
        ensure_xid(
            &self.transaction_id,
            &self.store,
            self.registration.as_ref(),
        )
    }

    /// Rebuilding keys or indexes does not create a new logical row.
    pub(super) fn rewrite_version(
        view: &dyn KvView,
        key: &[u8],
        row: &[Value],
    ) -> SqlResult<Vec<u8>> {
        let mut raw = encode_row(row);
        if let Some(old) = view.kv_get(key)?
            && let Ok(old_len) = crate::types::row_payload_len(&old)
        {
            raw.extend_from_slice(&old[old_len..]);
        }
        Ok(raw)
    }

    pub(super) fn encode_version(&self, row: &[Value]) -> Vec<u8> {
        let mut raw = encode_row(row);
        crate::types::append_xmin(&mut raw, self.xid());
        raw
    }

    /// Encode a replacement row, preserving the existing row's version trailer if its column
    /// payload bytes did not change (so no-op UPDATEs do not advance `xmin`).
    /// Returns `(encoded_bytes, effective_xmin)`.
    pub(super) fn encode_updated_version(
        &self,
        old_raw: Option<&[u8]>,
        new_row: &[Value],
    ) -> SqlResult<(Vec<u8>, u32)> {
        let mut raw = encode_row(new_row);
        if let Some(old) = old_raw
            && let Ok(old_len) = crate::types::row_payload_len(old)
            && &old[..old_len] == raw.as_slice()
        {
            raw.extend_from_slice(&old[old_len..]);
            let xmin = crate::types::row_xmin(&raw)?;
            return Ok((raw, xmin));
        }
        let xid = self.xid();
        crate::types::append_xmin(&mut raw, xid);
        Ok((raw, xid))
    }

    pub(super) fn append_system_columns(
        &self,
        view: &dyn KvView,
        table: &TableSchema,
        key: &[u8],
        position: usize,
        row: &mut Vec<Value>,
    ) -> SqlResult<()> {
        row.push(ctid(key, table.has_implicit_rowid(), position));
        let xmin = if self.ctid_use.borrow().xmin {
            view.kv_get(key)?
                .as_deref()
                .map(crate::types::row_xmin)
                .transpose()?
                .unwrap_or(2)
        } else {
            2
        };
        append(row, table, xmin, 0);
        Ok(())
    }
}
