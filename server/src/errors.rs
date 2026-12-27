use kvist_core::KvistError;
use northstack::RpcError;

/// Convert a core/engine error cleanly into a `northstack::RpcError`.
pub fn map_kvist_err(err: KvistError) -> RpcError {
    match err {
        KvistError::InvalidInput(msg) => RpcError::bad_request(msg),
        KvistError::NotFound(msg) => RpcError::not_found(msg),
        KvistError::AlreadyExists(msg) | KvistError::Conflict(msg) => RpcError::conflict(msg),
        KvistError::Sql(err) | KvistError::ReadOnly(err) => RpcError::bad_request(*err),
        KvistError::Postgres(msg) => RpcError::bad_request(msg),
        other => RpcError::internal(other),
    }
}
