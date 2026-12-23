//! What a transaction records of the rows its writes replace: the undo of
//! `migrations/007_undo.sql`, whose trigger every write to a derived table
//! goes through.

use sqlx::PgConnection;

use super::sql;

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
}
