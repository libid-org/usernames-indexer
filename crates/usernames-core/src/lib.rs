//! The read model behind the usernames indexer and its read API.
//!
//! Two binaries stand on this crate and neither contains logic of its own:
//! `usernames-indexer` runs [`indexer`], the loop that indexes
//! `IdentityRegistry` and `HandleEscrow` storage into Postgres from their
//! events alone, polled from the chain, and
//! `usernames-api` serves [`api`], which answers resolution (handle ->
//! wallet, account id -> wallet, wallet -> identities), partial-handle
//! search, the histories of addresses and handles, what the escrow holds,
//! and the handles referral codes name, over what the loop wrote.
//!
//! They are separated because they scale and fail differently: one writer per
//! chain holds a lease, while readers are stateless and horizontal. The indexer
//! and the API stay here together because they share the read model and the
//! end-to-end test drives both — the split is a deployment boundary, not a
//! dependency one.

#![deny(missing_docs)]
#![deny(dead_code)]

pub mod api;
pub mod chain;
pub mod db;
pub mod ens;
pub mod events;
pub mod indexer;
pub mod lag;
pub mod nodes;
pub mod protocol;
pub mod referral;
pub mod stop;
