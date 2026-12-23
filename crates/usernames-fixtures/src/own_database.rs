//! A database of one test's own, and every row a database holds.

use std::{
    collections::BTreeMap,
    future::Future,
    str::FromStr,
};

use sqlx::{
    postgres::PgConnectOptions,
    ConnectOptions,
    Executor,
    PgPool,
};

use crate::database_url;

/// A database of one test's own on the server at `DATABASE_URL`, created
/// empty.
pub struct OwnDatabase {
    server: PgPool,
    name: &'static str,
    options: PgConnectOptions,
}

impl OwnDatabase {
    /// The database `name`, emptied of what an earlier run left.
    pub async fn open(name: &'static str) -> Self {
        let url = database_url();
        let server = PgPool::connect(&url).await.expect("connecting");
        server
            .execute(format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)").as_str())
            .await
            .expect("dropping the earlier run's database");
        server
            .execute(format!("CREATE DATABASE {name}").as_str())
            .await
            .expect("creating the database");
        let options = PgConnectOptions::from_str(&url)
            .expect("DATABASE_URL")
            .database(name);
        Self {
            server,
            name,
            options,
        }
    }

    /// A new pool on the database.
    pub async fn pool(&self) -> PgPool {
        PgPool::connect_with(self.options.clone())
            .await
            .expect("connecting to the test's database")
    }

    /// Its connection URL, for what opens its own pool.
    pub fn url(&self) -> String {
        self.options.to_url_lossy().into()
    }

    /// Drop the database.
    pub async fn close(self) {
        let name = self.name;
        self.server
            .execute(format!("DROP DATABASE {name} WITH (FORCE)").as_str())
            .await
            .expect("dropping the database");
    }
}

/// Every table of the read model, as the catalog lists them.
pub trait Tables {
    /// Each table's rows by the table's name, without the columns `left_out`
    /// names, in an order that does not depend on the order the columns were
    /// added in.
    fn contents(
        &self,
        left_out: &[&str],
    ) -> impl Future<Output = BTreeMap<String, Vec<String>>> + Send;
}

impl Tables for PgPool {
    async fn contents(&self, left_out: &[&str]) -> BTreeMap<String, Vec<String>> {
        let tables: Vec<String> = sqlx::query_scalar(include_str!("names_tables.sql"))
            .fetch_all(self)
            .await
            .expect("the tables");
        let mut contents = BTreeMap::new();
        for table in tables {
            let rows = include_str!("table_rows.sql").replace("{table}", &table);
            let rows: Vec<String> = sqlx::query_scalar(&rows)
                .bind(left_out)
                .fetch_all(self)
                .await
                .expect("a table's rows");
            contents.insert(table, rows);
        }
        contents
    }
}
