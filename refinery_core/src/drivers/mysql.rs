use crate::traits::sync::{Migrate, Query, Transaction};
use crate::Migration;
use mysql::{
    error::Error as MError, prelude::Queryable, Conn, IsolationLevel, PooledConn,
    Transaction as MTransaction, TxOpts,
};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

fn get_tx_opts() -> TxOpts {
    TxOpts::default()
        .set_with_consistent_snapshot(true)
        .set_access_mode(None)
        .set_isolation_level(Some(IsolationLevel::RepeatableRead))
}

fn query_applied_migrations(
    transaction: &mut MTransaction,
    query: &str,
) -> Result<Vec<Migration>, MError> {
    let rows = transaction.query_iter(query)?;
    let mut applied = Vec::new();
    for row in rows {
        let row = row?;
        let version = row.get(0).unwrap();
        let applied_on: String = row.get(2).unwrap();
        // Safe to call unwrap, as we stored it in RFC3339 format on the database
        let applied_on = OffsetDateTime::parse(&applied_on, &Rfc3339).unwrap();
        let checksum: String = row.get(3).unwrap();

        applied.push(Migration::applied(
            version,
            row.get(1).unwrap(),
            applied_on,
            checksum
                .parse::<u64>()
                .expect("checksum must be a valid u64"),
        ))
    }
    Ok(applied)
}

fn execute_queries<'a, T: Iterator<Item = &'a str>>(
    mut transaction: MTransaction,
    queries: T,
) -> Result<usize, MError> {
    let mut count = 0;
    for query in queries {
        // A query may consist of multiple statements, and the error of a
        // statement is only reported when its result set is read. Dropping
        // the result unread would discard the error of every statement
        // after the first one.
        let mut result = transaction.query_iter(query)?;
        let mut statement = 1;
        while let Some(result_set) = result.iter() {
            for row in result_set {
                if let Err(err) = row {
                    // The number is only exact without `CALL`, as a stored
                    // procedure may return more than one result set.
                    if statement > 1 {
                        log::error!(
                            "statement {statement} failed, the statements before it may already be committed: {err}"
                        );
                    }
                    return Err(err);
                }
            }
            statement += 1;
        }
        count += 1;
    }
    transaction.commit()?;
    Ok(count)
}

impl Transaction for Conn {
    type Error = MError;

    fn execute<'a, T: Iterator<Item = &'a str>>(
        &mut self,
        queries: T,
    ) -> Result<usize, Self::Error> {
        let transaction = self.start_transaction(get_tx_opts())?;
        execute_queries(transaction, queries)
    }
}

impl Transaction for PooledConn {
    type Error = MError;

    fn execute<'a, T: Iterator<Item = &'a str>>(
        &mut self,
        queries: T,
    ) -> Result<usize, Self::Error> {
        let transaction = self.start_transaction(get_tx_opts())?;
        execute_queries(transaction, queries)
    }
}

impl Query<Vec<Migration>> for Conn {
    fn query(&mut self, query: &str) -> Result<Vec<Migration>, Self::Error> {
        let mut transaction = self.start_transaction(get_tx_opts())?;
        let applied = query_applied_migrations(&mut transaction, query)?;
        transaction.commit()?;
        Ok(applied)
    }
}

impl Query<Vec<Migration>> for PooledConn {
    fn query(&mut self, query: &str) -> Result<Vec<Migration>, Self::Error> {
        let mut transaction = self.start_transaction(get_tx_opts())?;
        let applied = query_applied_migrations(&mut transaction, query)?;
        transaction.commit()?;
        Ok(applied)
    }
}

impl Migrate for Conn {}
impl Migrate for PooledConn {}
