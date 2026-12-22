//! The history reads, planned.

use alloy::primitives::{
    Address,
    B256,
};
use usernames_core::{
    db::{
        page::Page,
        sql,
    },
    events::EventKind,
};

use sqlx::PgConnection;

use crate::{
    explain,
    Plan,
    CHAIN,
    RUN,
    TOUCH,
};
use usernames_core::db::history::*;
/// The histories' reads, planned.
pub(crate) trait HistoryPlans {
    /// The histories' lookups and the indexer's reads, in every shape they are
    /// asked in.
    async fn history_plans(&mut self) -> Vec<Plan>;
}

impl HistoryPlans for PgConnection {
    async fn history_plans(&mut self) -> Vec<Plan> {
        let (address, node) = (Address::repeat_byte(2), B256::repeat_byte(1));
        let cursor = Some(HistoryCursor {
            block_time: 1_700_000_000,
            chain_id: CHAIN,
            block_number: 10,
            log_index: 0,
        });
        let limit = 20;
        let page = |chain, before| Page {
            chain,
            before,
            limit,
        };
        let across: &[&str] = &["address_events_history_idx"];
        let one: &[&str] = &["address_events_pkey"];
        let handle: &[&str] = &["events_handle_history_idx"];
        let mut plans = Vec::new();
        for (name, seeks, statement) in [
            (
                "address history",
                across,
                page(None, None).address_lookup("EXPLAIN ", address),
            ),
            (
                "address history, past a cursor",
                across,
                page(None, cursor).address_lookup("EXPLAIN ", address),
            ),
            (
                "address history, one chain",
                one,
                page(Some(CHAIN), None).address_lookup("EXPLAIN ", address),
            ),
            (
                "address history, one chain, past a cursor",
                one,
                page(Some(CHAIN), cursor).address_lookup("EXPLAIN ", address),
            ),
            (
                "handle history",
                handle,
                page(None, None).node_lookup("EXPLAIN ", node),
            ),
            (
                "handle history, past a cursor",
                handle,
                page(None, cursor).node_lookup("EXPLAIN ", node),
            ),
            (
                "handle history, one chain",
                handle,
                page(Some(CHAIN), None).node_lookup("EXPLAIN ", node),
            ),
            (
                "handle history, one chain, past a cursor",
                handle,
                page(Some(CHAIN), cursor).node_lookup("EXPLAIN ", node),
            ),
        ] {
            plans.push(Plan::of(self, name, Some(seeks), statement).await);
        }
        // The volume's busy sender: a page reads its own rows and the one
        // that proves more exist, however many the address holds.
        let busy = Address::repeat_byte(0x5a);
        let midway = Some(HistoryCursor {
            block_time: 22_500,
            chain_id: 3,
            block_number: 22_500,
            log_index: 0,
        });
        for (name, seeks, statement) in [
            (
                "a busy address's history",
                across,
                page(None, None).address_lookup(RUN, busy),
            ),
            (
                "a busy address's history, past a cursor",
                across,
                page(None, midway).address_lookup(RUN, busy),
            ),
            (
                "a busy address's history, one chain",
                one,
                page(Some(CHAIN), None).address_lookup(RUN, busy),
            ),
            (
                "a busy address's history, one chain, past a cursor",
                one,
                page(Some(CHAIN), midway).address_lookup(RUN, busy),
            ),
        ] {
            plans.push(
                Plan::of(self, name, Some(seeks), statement)
                    .await
                    .reading_at_most("address_events_history_idx", limit + 1)
                    .reading_at_most("address_events_pkey", limit + 1),
            );
        }
        // The volume's lopsided sender, which the statistics have not seen:
        // its page on the chain where it holds few rows touches a few pages
        // of the key, not every entry it holds on the other chain.
        let lopsided = Address::repeat_byte(0x6c);
        let newest_few = Some(HistoryCursor {
            block_time: 30_005,
            chain_id: CHAIN,
            block_number: 30_005,
            log_index: 0,
        });
        for (name, statement) in [
            (
                "a lopsided address's history, one chain",
                page(Some(CHAIN), None).address_lookup(TOUCH, lopsided),
            ),
            (
                "a lopsided address's history, one chain, past a cursor",
                page(Some(CHAIN), newest_few).address_lookup(TOUCH, lopsided),
            ),
        ] {
            plans.push(
                Plan::of(self, name, Some(one), statement)
                    .await
                    .touching_at_most("address_events_pkey", 10)
                    .touching_at_most("address_events_history_idx", 10),
            );
        }

        let on_chain = ChainEvents {
            chain_id: CHAIN,
            day: None,
            kind: None,
            token: None,
        };
        let day = Some(0);
        let deposits = Some(EventKind::Deposited);
        let token = Some(Address::repeat_byte(5));
        let time: &[&str] = &["events_chain_time_idx"];
        let kind: &[&str] = &["events_chain_kind_time_idx"];
        let in_token: &[&str] = &["events_chain_token_time_idx"];
        let token_kind: &[&str] = &["events_chain_token_kind_time_idx"];
        for (name, past, seeks, events) in [
            (
                "chain history",
                "chain history, past a cursor",
                time,
                on_chain,
            ),
            (
                "chain history, one day",
                "chain history, one day, past a cursor",
                time,
                ChainEvents { day, ..on_chain },
            ),
            (
                "chain history, one kind",
                "chain history, one kind, past a cursor",
                kind,
                ChainEvents {
                    kind: deposits,
                    ..on_chain
                },
            ),
            (
                "chain history, one day, one kind",
                "chain history, one day, one kind, past a cursor",
                kind,
                ChainEvents {
                    day,
                    kind: deposits,
                    ..on_chain
                },
            ),
            (
                "chain history, one token",
                "chain history, one token, past a cursor",
                in_token,
                ChainEvents { token, ..on_chain },
            ),
            (
                "chain history, one day, one token",
                "chain history, one day, one token, past a cursor",
                in_token,
                ChainEvents {
                    day,
                    token,
                    ..on_chain
                },
            ),
            (
                "chain history, one kind, one token",
                "chain history, one kind, one token, past a cursor",
                token_kind,
                ChainEvents {
                    kind: deposits,
                    token,
                    ..on_chain
                },
            ),
            (
                "chain history, one day, one kind, one token",
                "chain history, one day, one kind, one token, past a cursor",
                token_kind,
                ChainEvents {
                    day,
                    kind: deposits,
                    token,
                    ..on_chain
                },
            ),
        ] {
            for (name, before) in [(name, None), (past, cursor)] {
                let statement = page(None, before).chain_lookup("EXPLAIN ", events);
                plans.push(Plan::of(self, name, Some(seeks), statement).await);
            }
        }

        // The volume's batch of 500 deposits in one transaction.
        let batch = B256::repeat_byte(0xab);
        let in_tx: &[&str] = &["events_tx_escrow_idx:chain_id,tx_hash"];
        let tx_cursor = Some(HistoryCursor {
            block_time: 7000,
            chain_id: CHAIN,
            block_number: 7000,
            log_index: 250,
        });
        for (name, before) in [
            ("a transaction's payments", None),
            ("a transaction's payments, past a cursor", tx_cursor),
        ] {
            let statement = page(Some(CHAIN), before).tx_lookup("EXPLAIN ", CHAIN, batch);
            plans.push(Plan::of(self, name, Some(in_tx), statement).await);
        }

        let reads = [
            (
                "previous holders",
                &[
                    "handles_pkey|handles_node_chain_idx",
                    "ids_pkey|ids_node_chain_idx",
                ][..],
                sqlx::query_scalar::<_, String>(&explain(sql::PREVIOUS_HOLDERS))
                    .bind(CHAIN)
                    .bind(node)
                    .bind(node)
                    .fetch_all(&mut *self)
                    .await,
            ),
            (
                "the senders a claim takes from",
                &["escrow_refundable_slot_idx"][..],
                sqlx::query_scalar(&explain(sql::CLAIMED_SENDERS))
                    .bind(CHAIN)
                    .bind(node)
                    .bind(address)
                    .fetch_all(&mut *self)
                    .await,
            ),
        ];
        for (name, seeks, text) in reads {
            let text: Vec<String> = text.unwrap_or_else(|e| panic!("{name}: {e}"));
            plans.push(Plan {
                name,
                seeks: Some(seeks),
                text: text.join("\n"),
            });
        }
        plans
    }
}
