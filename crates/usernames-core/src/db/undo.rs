//! What a transaction records of the rows its writes replace: the undo of
//! `migrations/007_undo.sql`, whose trigger every write to a derived table
//! goes through.

use sqlx::PgConnection;

use super::{
    fold::Rollups,
    sql,
};

/// The startup setting of the indexer's connections: a write to a derived
/// table is refused until its transaction says what it records.
pub(crate) const UNSET: (&str, &str) = ("names.undo", "unset");

/// The startup setting beside it: the undo names a row by its key as text,
/// so bytes are written one way, whatever the server's default.
pub(crate) const HEX: (&str, &str) = ("bytea_output", "hex");

/// A chain's undo, on a connection inside a transaction. A write to a
/// derived table fails until the transaction has called [`Self::undo_off`]
/// or [`Self::undo_record`].
pub(crate) trait Undo {
    /// Record nothing for the rest of the transaction. A write outside block
    /// order also drops the chain's undo ([`Self::undo_drop`]).
    async fn undo_off(&mut self) -> Result<(), sqlx::Error>;

    /// Record the undo of chain `chain_id`'s window from its cursor through
    /// block `through` for the rest of the transaction.
    async fn undo_record(
        &mut self,
        chain_id: i64,
        through: i64,
    ) -> Result<(), sqlx::Error>;

    /// Drop chain `chain_id`'s undo.
    async fn undo_drop(&mut self, chain_id: i64) -> Result<(), sqlx::Error>;

    /// How many rows [`Self::undo_to`] would read to take chain `chain_id`
    /// back to block `to`, or `None` when its undo doesn't cover every block
    /// from there to the cursor.
    async fn undo_covered(
        &mut self,
        chain_id: i64,
        to: i64,
    ) -> Result<Option<i64>, sqlx::Error>;

    /// Give back every derived row of chain `chain_id` as it stood at block
    /// `to`, and drop the journal, the hashes and the undo of the blocks
    /// above it. Only where [`Self::undo_covered`] says so, in a transaction
    /// that records nothing. Holds the stats clear lock from here on.
    async fn undo_to(&mut self, chain_id: i64, to: i64) -> Result<(), sqlx::Error>;
}

impl Undo for PgConnection {
    async fn undo_off(&mut self) -> Result<(), sqlx::Error> {
        sqlx::query(sql::UNDO_OFF).execute(self).await?;
        Ok(())
    }

    async fn undo_record(
        &mut self,
        chain_id: i64,
        through: i64,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(sql::UNDO_RECORD)
            .bind(chain_id)
            .bind(through)
            .fetch_one(self)
            .await?;
        Ok(())
    }

    async fn undo_drop(&mut self, chain_id: i64) -> Result<(), sqlx::Error> {
        sqlx::query(sql::UNDO_DROP)
            .bind(chain_id)
            .execute(self)
            .await?;
        Ok(())
    }

    async fn undo_covered(
        &mut self,
        chain_id: i64,
        to: i64,
    ) -> Result<Option<i64>, sqlx::Error> {
        sqlx::query_scalar(sql::UNDO_COVERED)
            .bind(chain_id)
            .bind(to)
            .fetch_optional(self)
            .await
    }

    async fn undo_to(&mut self, chain_id: i64, to: i64) -> Result<(), sqlx::Error> {
        for statement in [sql::UNDO_DELETE, sql::UNDO_PUT_BACK] {
            sqlx::query(statement)
                .bind(chain_id)
                .bind(to)
                .execute(&mut *self)
                .await?;
        }
        // A statement of its own: the correction reads what the folds it
        // waited for committed.
        sqlx::query(sql::STATS_CLEAR_LOCK)
            .execute(&mut *self)
            .await?;
        let wallets: Vec<Vec<u8>> = sqlx::query_scalar(sql::UNDO_WALLETS)
            .bind(chain_id)
            .bind(to)
            .fetch_all(&mut *self)
            .await?;
        self.correct_across(chain_id, &wallets).await?;
        sqlx::query(sql::UNDO_FORGET)
            .bind(chain_id)
            .bind(to)
            .execute(self)
            .await?;
        Ok(())
    }
}
