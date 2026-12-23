use crate::traits::r#async::{AsyncMigrate, AsyncQuery, AsyncTransaction};
use crate::util::SchemaVersion;
use crate::Migration;

use mssql_rs::{Client, Error, QueryResult};
use std::future::Future;
use std::pin::Pin;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

// The futures of mssql-rs are deeply nested, box them so that crates awaiting a migration don't
// exceed the default recursion limit of the compiler
fn simple_query<'a>(
    client: &'a mut Client,
    query: &'a str,
) -> Pin<Box<dyn Future<Output = Result<QueryResult, Error>> + Send + 'a>> {
    Box::pin(client.simple_query(query))
}

async fn query_applied_migrations(
    client: &mut Client,
    query: &str,
) -> Result<Vec<Migration>, Error> {
    let rows = simple_query(client, query).await?.into_first_result();
    let mut applied = Vec::with_capacity(rows.len());
    // Unfortunately too many unwraps as `Row::get` maps to Option<T> instead of T
    for row in rows {
        let version = row.get::<SchemaVersion, usize>(0).unwrap();
        let applied_on: &str = row.get::<&str, usize>(2).unwrap();
        // Safe to call unwrap, as we stored it in RFC3339 format on the database
        let applied_on = OffsetDateTime::parse(applied_on, &Rfc3339).unwrap();
        let checksum: &str = row.get::<&str, usize>(3).unwrap();

        applied.push(Migration::applied(
            version,
            row.get::<&str, usize>(1).unwrap().to_string(),
            applied_on,
            checksum
                .parse::<u64>()
                .expect("checksum must be a valid u64"),
        ));
    }

    Ok(applied)
}

impl AsyncTransaction for Client {
    type Error = Error;

    async fn execute<'a, T: Iterator<Item = &'a str> + Send + 'a>(
        &'a mut self,
        queries: T,
    ) -> Result<usize, Self::Error> {
        // mssql-rs doesn't have a transaction API, so transactions are managed with plain queries
        let rows = simple_query(self, "BEGIN TRAN T1; SELECT @@TRANCOUNT;")
            .await?
            .into_first_result();
        // Greater than 1 if the caller already had a transaction open
        let transaction_count = rows[0].get::<i32, usize>(0).unwrap();

        // A migration can end the transaction without failing, e.g. with a ROLLBACK in a CATCH block,
        // and would then be recorded as applied outside of it. It can also leave another transaction
        // open, and would then never be committed
        let check_transaction = format!(
            "IF @@TRANCOUNT <> {transaction_count} THROW 50000, \
             'migrations must not end the transaction they run in, nor leave another one open', 1;"
        );

        let mut count = 0;
        for query in queries {
            let mut result = simple_query(self, query).await;
            if result.is_ok() {
                result = simple_query(self, &check_transaction).await;
            }
            if let Err(err) = result {
                if let Err(err) = simple_query(self, "IF @@TRANCOUNT > 0 ROLLBACK TRAN T1").await {
                    log::error!("could not ROLLBACK transaction, {}", err);
                }
                return Err(err);
            }
            count += 1;
        }
        simple_query(self, "COMMIT TRAN T1").await?;
        Ok(count as usize)
    }
}

impl AsyncQuery<Vec<Migration>> for Client {
    async fn query<'a>(
        &'a mut self,
        query: &'a str,
    ) -> Result<Vec<Migration>, <Self as AsyncTransaction>::Error> {
        let applied = query_applied_migrations(self, query).await?;
        Ok(applied)
    }
}

impl AsyncMigrate for Client {
    fn assert_migrations_table_query(migration_table_name: &str) -> String {
        let version_type = if cfg!(feature = "int8-versions") {
            "BIGINT"
        } else {
            "INT"
        };
        // OBJECT_ID resolves names like the queries do, including the ones qualified with a schema
        format!(
            "IF OBJECT_ID(N'{migration_table_name}', N'U') IS NULL
         BEGIN
           CREATE TABLE {migration_table_name}(
             version {version_type} PRIMARY KEY,
             name VARCHAR(255),
             applied_on VARCHAR(255),
             checksum VARCHAR(255));
         END"
        )
    }
}
