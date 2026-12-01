//! `GET /v1/tx/{chain}/{hash}`: what a payment's transaction paid, from the
//! journal instead of the chain's receipt.

use axum::{
    extract::State,
    Json,
};

use super::{
    model::TxEscrow,
    params::TxParams,
    ApiError,
    ApiPath,
    ApiQuery,
    AppState,
    Param,
};

/// `GET /v1/tx/{chain}/{hash}?before=&limit=` — the escrow payments the
/// transaction logged, `deposited` and `forwarded`, with the chain's last
/// indexed block. None up to that block is a 404: the transaction is later,
/// failed, or paid no escrow.
pub(crate) async fn escrow(
    State(state): State<AppState>,
    ApiPath((chain, hash)): ApiPath<(String, String)>,
    ApiQuery(params): ApiQuery<TxParams>,
) -> Result<Json<TxEscrow>, ApiError> {
    let page = params.on(&chain)?;
    let tx_hash = hash.parse_tx_hash()?;
    let chain_id = page.chain.unwrap_or_default();

    let read = state.store.tx_escrow(chain_id, tx_hash, page).await?;
    let block = read
        .cursor
        .ok_or_else(|| ApiError::not_synced(Some(chain_id)))?;
    if read.rows.rows.is_empty() && page.before.is_none() {
        return Err(ApiError::tx_not_indexed(chain_id, tx_hash, block));
    }
    let (entries, next) = state.entries(read.rows).await?;
    Ok(Json(TxEscrow {
        chain_id,
        tx_hash,
        block,
        entries,
        next,
    }))
}
