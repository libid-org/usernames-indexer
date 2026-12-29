//! Every statement the store runs, one file each under `sql/`, named by
//! what it does. The Rust beside a use binds the parameters and says why;
//! the file says what. Read at compile time, so a missing file fails the
//! build rather than a request.

pub const CHAIN_STATE: &str = include_str!("../../sql/chain_state.sql");
pub const CHAIN_STATUSES: &str = include_str!("../../sql/chain_statuses.sql");
pub const CHAINS: &str = include_str!("../../sql/chains.sql");
pub const LOCK_CHAIN: &str = include_str!("../../sql/lock_chain.sql");
pub const CLAIM_CHAIN: &str = include_str!("../../sql/claim_chain.sql");
pub const RESET_CHAIN: &str = include_str!("../../sql/reset_chain.sql");
pub const HOLD_CHAIN: &str = include_str!("../../sql/hold_chain.sql");
pub const UNJOURNALED: &str = include_str!("../../sql/unjournaled.sql");
pub const SET_CURSOR: &str = include_str!("../../sql/set_cursor.sql");
pub const SET_CHAIN_HEAD: &str = include_str!("../../sql/set_chain_head.sql");
pub const SET_CHAIN_FINAL: &str = include_str!("../../sql/set_chain_final.sql");
pub const SET_WINDOW_FINAL: &str = include_str!("../../sql/set_window_final.sql");
pub const SET_WINDOW_TARGET: &str = include_str!("../../sql/set_window_target.sql");
pub const CLEAR_CHAIN_FINAL: &str = include_str!("../../sql/clear_chain_final.sql");
pub const SET_DEPLOY_BLOCK: &str = include_str!("../../sql/set_deploy_block.sql");
pub const SET_PROTOCOL: &str = include_str!("../../sql/set_protocol.sql");
pub const CLEAR_PROTOCOL: &str = include_str!("../../sql/clear_protocol.sql");
pub const SET_WINDOW_ERROR: &str = include_str!("../../sql/set_window_error.sql");
#[cfg(feature = "test-helpers")]
pub const SET_VALID_UNTIL: &str = include_str!("../../sql/set_valid_until.sql");
#[cfg(feature = "test-helpers")]
pub const FORGET_CURSOR: &str = include_str!("../../sql/forget_cursor.sql");
pub const FORGET_CHAIN: &str = include_str!("../../sql/forget_chain.sql");
/// The splitters a chain's rows were read from.
pub const CHAIN_SPLITTERS: &str = include_str!("../../sql/chain_splitters.sql");
/// Splitters listed beside a chain's rows, by a replay or a backfill.
pub const SET_SPLITTERS: &str = include_str!("../../sql/set_splitters.sql");
/// Every row an indexer wrote for one chain into the read model: what a
/// replay clears.
pub const CLEAR_CHAIN: &str = include_str!("../../sql/clear_chain.sql");
pub const ROLL_BACK_CHAIN: &str = include_str!("../../sql/roll_back_chain.sql");
pub const JOURNAL_PAGE: &str = include_str!("../../sql/journal_page.sql");
pub const RECORD_BLOCK: &str = include_str!("../../sql/record_block.sql");
/// What a transaction records of the rows its writes replace.
pub const UNDO_OFF: &str = include_str!("../../sql/undo_off.sql");
pub const UNDO_RECORD: &str = include_str!("../../sql/undo_record.sql");
pub const UNDO_DROP: &str = include_str!("../../sql/undo_drop.sql");
/// A rollback by that undo, one statement after the other.
pub const UNDO_COVERED: &str = include_str!("../../sql/undo_covered.sql");
pub const UNDO_DELETE: &str = include_str!("../../sql/undo_delete.sql");
pub const UNDO_PUT_BACK: &str = include_str!("../../sql/undo_put_back.sql");
pub const UNDO_WALLETS: &str = include_str!("../../sql/undo_wallets.sql");
pub const UNDO_FORGET: &str = include_str!("../../sql/undo_forget.sql");
pub const KEPT_BLOCKS: &str = include_str!("../../sql/kept_blocks.sql");
pub const WRITER_TRY_LOCK: &str = include_str!("../../sql/writer_try_lock.sql");
pub const WRITER_LOCK: &str = include_str!("../../sql/writer_lock.sql");
pub const WRITER_UNLOCK: &str = include_str!("../../sql/writer_unlock.sql");
pub const WRITER_ALIVE: &str = include_str!("../../sql/writer_alive.sql");
pub const SET_CHAIN_TARGET: &str = include_str!("../../sql/set_chain_target.sql");
pub const TOUCH_CHAIN_TARGET: &str = include_str!("../../sql/touch_chain_target.sql");
pub const RECORD_REFERRAL: &str = include_str!("../../sql/record_referral.sql");
/// The held shares of a slot's round, marked claimed.
pub const SETTLE_REFERRALS: &str = include_str!("../../sql/settle_referrals.sql");
/// The nodes a holder holds, once each, opening its referral and awaiting
/// reads; the caller names the holder and closes the set.
pub const HOLDER_NODES: &str = include_str!("../../sql/holder_nodes.sql");
/// One handle node in the shape of [`HOLDER_NODES`], opening the referrals
/// of a handle; the caller binds the node and closes the set.
pub const ONE_NODE: &str = include_str!("../../sql/one_node.sql");
/// The referrals of the nodes [`HOLDER_NODES`] or [`ONE_NODE`] opened, read
/// per node; the caller narrows and caps them, caps the page, then appends
/// [`REFERRALS_HOLDER`] and the referrer's [`HANDLE_TEXT`].
pub const REFERRALS_BY_NODE: &str = include_str!("../../sql/referrals_by_node.sql");
pub const REFERRALS_HOLDER: &str = include_str!("../../sql/referrals_holder.sql");
/// What waits for a holder where nobody holds its handles, read per node
/// after [`HOLDER_NODES`]; the caller narrows and caps the slots, then appends
/// each slot's [`HANDLE_TEXT`].
pub const ESCROW_AWAITING_SLOTS: &str =
    include_str!("../../sql/escrow_awaiting_slots.sql");
/// The text any chain disclosed for a handle node, read from the lowest chain
/// id that disclosed it, as a lateral join; `HandleText` names its node and
/// alias.
pub const HANDLE_TEXT: &str = include_str!("../../sql/handle_text.sql");
/// The referrals behind a history page's entries, by their keys; the caller
/// appends the referrer's [`HANDLE_TEXT`].
pub const HISTORY_REFERRAL_LINKS: &str =
    include_str!("../../sql/history_referral_links.sql");
pub const JOURNAL_EVENT: &str = include_str!("../../sql/journal_event.sql");
pub const UPSERT_ID: &str = include_str!("../../sql/upsert_id.sql");
pub const FILL_HANDLE_BLOCKS: &str = include_str!("../../sql/fill_handle_blocks.sql");
pub const UPSERT_HANDLE: &str = include_str!("../../sql/upsert_handle.sql");
pub const PUBLISH: &str = include_str!("../../sql/publish.sql");
pub const WITHDRAW_NAME: &str = include_str!("../../sql/withdraw_name.sql");
pub const PUBLISHED_NAME: &str = include_str!("../../sql/published_name.sql");
pub const RETIRE_HANDLE: &str = include_str!("../../sql/retire_handle.sql");
pub const ENS_ANSWER: &str = include_str!("../../sql/ens_answer.sql");
pub const CHAIN_NAMES_TAKEN: &str = include_str!("../../sql/chain_names_taken.sql");
/// The names the chain goes by in an ENS name.
pub const CLEAR_CHAIN_NAMES: &str = include_str!("../../sql/clear_chain_names.sql");
pub const INSERT_CHAIN_NAMES: &str = include_str!("../../sql/insert_chain_names.sql");
pub const CHAIN_NAMED: &str = include_str!("../../sql/chain_named.sql");
pub const SYNCED: &str = include_str!("../../sql/synced.sql");
/// The chains a final read withholds whatever their rows: their index has not
/// reached their final block. The caller narrows the chain and orders.
pub const LAGGING_CHAINS: &str = include_str!("../../sql/lagging_chains.sql");
pub const CHAIN_CURSOR: &str = include_str!("../../sql/chain_cursor.sql");
/// The projection every `names.ids` read shares: the row itself, the
/// handle it points at, and whether that pair is displayed. A caller
/// appends its own `WHERE`, the only part that differs.
pub const IDENTITY_PROJECTION: &str = include_str!("../../sql/identity_projection.sql");
/// The projection every `names.handles` read shares: the row and its
/// disclosed text. A caller appends its `WHERE`.
pub const HANDLE_PROJECTION: &str = include_str!("../../sql/handle_projection.sql");
/// A handle node's platform and disclosed text; the caller narrows the node
/// and the chain.
pub const HANDLE_NODE_PROJECTION: &str =
    include_str!("../../sql/handle_node_projection.sql");
/// A search page's head: its hits' rows, read for the keys the groups that
/// follow select; [`SEARCH_PAGE_END`] closes it.
pub const SEARCH_PAGE: &str = include_str!("../../sql/search_page.sql");
/// A search page's end: the join from its keys to their rows, in rank order.
pub const SEARCH_PAGE_END: &str = include_str!("../../sql/search_page_end.sql");
/// The keys of live, disclosed handles; a search group appends its filters.
pub const SEARCH_LIVE: &str = include_str!("../../sql/search_live.sql");
/// The longest live, disclosed handle's length: where a prefix group's walk
/// over lengths ends.
pub const SEARCH_LONGEST: &str = include_str!("../../sql/search_longest.sql");
pub const ESCROW_DEPOSIT: &str = include_str!("../../sql/escrow_deposit.sql");
pub const ESCROW_BOOK_REFUNDABLE: &str =
    include_str!("../../sql/escrow_book_refundable.sql");
pub const ESCROW_CLAIM: &str = include_str!("../../sql/escrow_claim.sql");
pub const ESCROW_CLOSE_ROUND: &str = include_str!("../../sql/escrow_close_round.sql");
pub const ESCROW_REFUND: &str = include_str!("../../sql/escrow_refund.sql");
pub const ESCROW_TAKE_REFUNDABLE: &str =
    include_str!("../../sql/escrow_take_refundable.sql");
pub const PREVIOUS_HOLDERS: &str = include_str!("../../sql/previous_holders.sql");
pub const CLAIMED_SENDERS: &str = include_str!("../../sql/claimed_senders.sql");
pub const RECORD_ADDRESS_EVENTS: &str =
    include_str!("../../sql/record_address_events.sql");
pub const RECORD_HANDLE_NODE: &str = include_str!("../../sql/record_handle_node.sql");
/// An address's history: the events it took part in, each with its
/// roles, the journal row and the handle the event concerns. The caller
/// names the address, narrows and pages.
pub const ADDRESS_HISTORY_PROJECTION: &str =
    include_str!("../../sql/address_history_projection.sql");
/// A handle's history, in the same shape without roles.
pub const HANDLE_HISTORY_PROJECTION: &str =
    include_str!("../../sql/handle_history_projection.sql");
/// Slots still holding something, with the handle and its holder; the
/// caller narrows, orders and pages.
pub const ESCROW_SLOT_PROJECTION: &str =
    include_str!("../../sql/escrow_slot_projection.sql");
/// The slots a holder may claim, read per handle; the caller narrows
/// and caps them.
pub const CLAIMABLE_SLOTS: &str = include_str!("../../sql/claimable_slots.sql");
/// The holder whose handles a claimable read walks, after each slot's
/// [`HANDLE_TEXT`]; the caller narrows the chain and the cursor.
pub const CLAIMABLE_HOLDER: &str = include_str!("../../sql/claimable_holder.sql");
/// One sender's contributions in the same shape, with their refund dates.
pub const REFUNDABLE_PROJECTION: &str =
    include_str!("../../sql/refundable_projection.sql");
/// Opens one read-only snapshot for reads that must agree with each other:
/// every `/v1/stats` number, and a final read's rows with its lagging chains.
pub const STATS_SNAPSHOT: &str = include_str!("../../sql/stats_snapshot.sql");
/// Bounds the next statement of that snapshot by the time its computation
/// has left.
pub const STATS_DEADLINE: &str = include_str!("../../sql/stats_deadline.sql");
pub const STATS_TAKEN_AT: &str = include_str!("../../sql/stats_taken_at.sql");
pub const STATS_HANDLES: &str = include_str!("../../sql/stats_handles.sql");
pub const STATS_ACCOUNTS: &str = include_str!("../../sql/stats_accounts.sql");
/// Every chain's totals, by measure and key.
pub const STATS_TOTALS: &str = include_str!("../../sql/stats_totals.sql");
/// The tokens worth a price, each with what it moved.
pub const STATS_CANDIDATES: &str = include_str!("../../sql/stats_candidates.sql");
/// Every referral splitter each chain lists, whose fees are collected.
pub const STATS_SPLITTERS: &str = include_str!("../../sql/stats_splitters.sql");
/// The referral shares each chain's escrow holds now.
pub const STATS_HELD_SHARES: &str = include_str!("../../sql/stats_held_shares.sql");
/// A page of one chain's days, and of the days across every chain.
pub const STATS_CHAIN_DAYS: &str = include_str!("../../sql/stats_chain_days.sql");
pub const STATS_ALL_DAYS: &str = include_str!("../../sql/stats_all_days.sql");
/// The rollups of a page's days.
pub const STATS_DAY_COUNTS: &str = include_str!("../../sql/stats_day_counts.sql");
/// The fold heads: the journal rows a window added, or a page of a journal
/// the rollups do not hold yet, as the CTE `fresh`.
pub const STATS_FOLD_WINDOW: &str = include_str!("../../sql/stats_fold_window.sql");
pub const STATS_FOLD_PAGE: &str = include_str!("../../sql/stats_fold_page.sql");
/// What the fresh rows count, as the CTE `facts`, after a head.
pub const STATS_FOLD_FACTS: &str = include_str!("../../sql/stats_fold_facts.sql");
/// The fold itself, after the facts.
pub const STATS_FOLD: &str = include_str!("../../sql/stats_fold.sql");
/// Folds run together, a clear alone, until the transaction ends.
pub const STATS_FOLD_LOCK: &str = include_str!("../../sql/stats_fold_lock.sql");
pub const STATS_CLEAR_LOCK: &str = include_str!("../../sql/stats_clear_lock.sql");
/// Where the next page of a journal ends.
pub const STATS_PAGE_END: &str = include_str!("../../sql/stats_page_end.sql");
/// How far a chain's journal is folded, and moving it on.
pub const STATS_BACKFILL: &str = include_str!("../../sql/stats_backfill.sql");
pub const STATS_BACKFILLED: &str = include_str!("../../sql/stats_backfilled.sql");
pub const STATS_FOLDED: &str = include_str!("../../sql/stats_folded.sql");
/// A chain's journal folded again under another fold rule.
pub const STATS_REFOLD: &str = include_str!("../../sql/stats_refold.sql");
/// One chain's rollups and the users across every chain, and the chains
/// whose journals count those users again.
pub const STATS_CLEAR: &str = include_str!("../../sql/stats_clear.sql");
pub const STATS_REFOLDS: &str = include_str!("../../sql/stats_refolds.sql");
/// One chain's own rollups, and the users across every chain corrected for
/// the wallets it took back.
pub const STATS_TAKE_BACK: &str = include_str!("../../sql/stats_take_back.sql");
pub const STATS_ACROSS_CORRECT: &str = include_str!("../../sql/stats_across_correct.sql");
pub const STATS_ACROSS_EMPTY: &str = include_str!("../../sql/stats_across_empty.sql");
/// The bound handle nodes; the caller bounds them by a referral code's prefix
/// and takes two.
pub const REFERRAL_CODE_OWNER: &str = include_str!("../../sql/referral_code_owner.sql");
/// A referrer's node on every chain that bound it; the caller appends the
/// node's [`HANDLE_TEXT`], binds the node and orders by chain.
pub const REFERRAL_CODE_REFERRER: &str =
    include_str!("../../sql/referral_code_referrer.sql");
/// An address's unclaimed totals per chain and named token.
pub const ESCROW_TOTALS: &str = include_str!("../../sql/escrow_totals.sql");
pub const CAMPAIGN_REACH: &str = include_str!("../../sql/campaign_reach.sql");
pub const CAMPAIGN_PAID: &str = include_str!("../../sql/campaign_paid.sql");
pub const CAMPAIGN_RECEIVED: &str = include_str!("../../sql/campaign_received.sql");
pub const CAMPAIGN_REFERRALS: &str = include_str!("../../sql/campaign_referrals.sql");
pub const CAMPAIGN_ACTS: &str = include_str!("../../sql/campaign_acts.sql");
/// Plans the rest of the campaign activity's snapshot for the values each
/// statement binds, never a generic plan its connection cached.
pub const CAMPAIGN_CUSTOM_PLANS: &str =
    include_str!("../../sql/campaign_custom_plans.sql");
