use barrel::backend::MsSql as Sql;

#[cfg(feature = "mssql-rs-config")]
mod mssql_rs {
    use futures::FutureExt;
    use refinery::{
        config::Config, embed_migrations, error::Kind, AsyncMigrate, Migration, Runner, Target,
    };
    use refinery_core::mssql_rs::Client;
    use std::convert::TryInto;
    use std::panic::AssertUnwindSafe;
    use std::str::FromStr;
    use time::OffsetDateTime;

    const CONFIG: &str = "mssql://SA:Passw0rd@localhost:1433/refinery_test?trust_cert=true";
    const DEFAULT_TABLE_NAME: &str = "refinery_schema_history";

    fn get_migrations() -> Vec<Migration> {
        embed_migrations!("./tests/migrations");

        let migration1 =
            Migration::unapplied("V1__initial.rs", &migrations::V1__initial::migration()).unwrap();

        let migration2 = Migration::unapplied(
            "V2__add_cars_and_motos_table.sql",
            include_str!("./migrations/V1-2/V2__add_cars_and_motos_table.sql"),
        )
        .unwrap();

        let migration3 = Migration::unapplied(
            "V3__add_brand_to_cars_table",
            include_str!("./migrations/V3/V3__add_brand_to_cars_table.sql"),
        )
        .unwrap();

        let migration4 = Migration::unapplied(
            "V4__add_year_to_motos_table.rs",
            &migrations::V4__add_year_to_motos_table::migration(),
        )
        .unwrap();

        let migration5 = Migration::unapplied(
            "V5__add_year_field_to_cars",
            "ALTER TABLE cars ADD year INTEGER;",
        )
        .unwrap();

        vec![migration1, migration2, migration3, migration4, migration5]
    }

    mod embedded {
        use refinery::embed_migrations;
        embed_migrations!("./tests/migrations");
    }

    #[cfg(feature = "int8-versions")]
    mod int8 {
        use refinery::embed_migrations;
        embed_migrations!("./tests/migrations_int8");
    }

    mod broken {
        use refinery::embed_migrations;
        embed_migrations!("./tests/migrations_broken");
    }

    mod missing {
        use refinery::embed_migrations;
        embed_migrations!("./tests/migrations_missing");
    }

    async fn connect(config: &Config) -> Client {
        Client::connect(&config.try_into().unwrap()).await.unwrap()
    }

    async fn run_test<T: std::future::Future<Output = ()>>(t: T) {
        run_test_with_options("", t).await
    }

    async fn run_test_with_options<T: std::future::Future<Output = ()>>(options: &str, t: T) {
        let config = Config::from_str(CONFIG).unwrap().set_db_name("tempdb");

        let mut client = connect(&config).await;

        client
            .simple_query(format!("CREATE DATABASE refinery_test {options}"))
            .await
            .unwrap();

        client.simple_query("USE refinery_test").await.unwrap();

        let result = AssertUnwindSafe(t).catch_unwind().await;

        client.simple_query("USE tempdb").await.unwrap();

        client
            .simple_query("DROP DATABASE refinery_test")
            .await
            .unwrap();

        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn aborts_on_missing_migration_on_filesystem() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            embedded::migrations::runner()
                .run_async(&mut client)
                .await
                .unwrap();

            let migration = Migration::unapplied(
                "V4__add_year_field_to_cars",
                "ALTER TABLE cars ADD year INTEGER;",
            )
            .unwrap();
            let err = client
                .migrate(
                    &[migration],
                    true,
                    true,
                    false,
                    Target::Latest,
                    DEFAULT_TABLE_NAME,
                )
                .await
                .unwrap_err();

            match err.kind() {
                Kind::MissingVersion(missing) => {
                    assert_eq!(1, missing.version());
                    assert_eq!("initial", missing.name());
                }
                _ => panic!("failed test"),
            }
        })
        .await;
    }

    #[tokio::test]
    async fn aborts_on_divergent_migration() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            embedded::migrations::runner()
                .run_async(&mut client)
                .await
                .unwrap();

            let migration = Migration::unapplied(
                "V2__add_year_field_to_cars",
                "ALTER TABLE cars ADD year INTEGER;",
            )
            .unwrap();
            let err = client
                .migrate(
                    std::slice::from_ref(&migration),
                    true,
                    false,
                    false,
                    Target::Latest,
                    DEFAULT_TABLE_NAME,
                )
                .await
                .unwrap_err();

            match err.kind() {
                Kind::DivergentVersion(applied, divergent) => {
                    assert_eq!(&migration, divergent);
                    assert_eq!(2, applied.version());
                    assert_eq!("add_cars_and_motos_table", applied.name());
                }
                _ => panic!("failed test"),
            }
        })
        .await;
    }

    #[tokio::test]
    async fn aborts_on_missing_migration_on_database() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            missing::migrations::runner()
                .run_async(&mut client)
                .await
                .unwrap();

            let migration1 = Migration::unapplied(
                "V1__initial",
                concat!(
                    "CREATE TABLE persons (",
                    "id int,",
                    "name varchar(255),",
                    "city varchar(255)",
                    ");"
                ),
            )
            .unwrap();

            let migration2 = Migration::unapplied(
                "V2__add_cars_table",
                include_str!("./migrations_missing/V2__add_cars_table.sql"),
            )
            .unwrap();
            let err = client
                .migrate(
                    &[migration1, migration2],
                    true,
                    true,
                    false,
                    Target::Latest,
                    DEFAULT_TABLE_NAME,
                )
                .await
                .unwrap_err();
            match err.kind() {
                Kind::MissingVersion(missing) => {
                    assert_eq!(1, missing.version());
                    assert_eq!("initial", missing.name());
                }
                _ => panic!("failed test"),
            }
        })
        .await;
    }

    #[tokio::test]
    async fn creates_migration_table() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            embedded::migrations::runner()
                .run_async(&mut client)
                .await
                .unwrap();

            let row = client
                .simple_query(&format!(
                    "SELECT table_name FROM information_schema.tables WHERE table_name='{DEFAULT_TABLE_NAME}'",
                ))
                .await
                .unwrap()
                .into_first_result()
.remove(0);

            let name: &str = row.get(0).unwrap();
            assert_eq!(DEFAULT_TABLE_NAME, name);
        })
        .await;
    }

    #[tokio::test]
    async fn creates_migration_table_grouped() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            embedded::migrations::runner()
                .set_grouped(true)
                .run_async(&mut client)
                .await
                .unwrap();

            let row = client
                .simple_query(&format!(
                    "SELECT table_name FROM information_schema.tables WHERE table_name='{DEFAULT_TABLE_NAME}'",
                ))
                .await
                .unwrap()
                .into_first_result()
.remove(0);

            let name: &str = row.get(0).unwrap();
            assert_eq!(DEFAULT_TABLE_NAME, name);
        })
        .await;
    }

    #[tokio::test]
    async fn report_contains_applied_migrations() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            let report = embedded::migrations::runner()
                .run_async(&mut client)
                .await
                .unwrap();

            let migrations = get_migrations();
            let applied_migrations = report.applied_migrations();

            assert_eq!(4, applied_migrations.len());

            assert_eq!(migrations[0].version(), applied_migrations[0].version());
            assert_eq!(migrations[1].version(), applied_migrations[1].version());
            assert_eq!(migrations[2].version(), applied_migrations[2].version());
            assert_eq!(migrations[3].version(), applied_migrations[3].version());

            assert_eq!(migrations[0].name(), migrations[0].name());
            assert_eq!(migrations[1].name(), applied_migrations[1].name());
            assert_eq!(migrations[2].name(), applied_migrations[2].name());
            assert_eq!(migrations[3].name(), applied_migrations[3].name());

            assert_eq!(migrations[0].checksum(), applied_migrations[0].checksum());
            assert_eq!(migrations[1].checksum(), applied_migrations[1].checksum());
            assert_eq!(migrations[2].checksum(), applied_migrations[2].checksum());
            assert_eq!(migrations[3].checksum(), applied_migrations[3].checksum());
        })
        .await;
    }

    #[tokio::test]
    async fn applies_migration() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            embedded::migrations::runner()
                .run_async(&mut client)
                .await
                .unwrap();

            client
                .simple_query("INSERT INTO persons (name, city) VALUES ('John Legend', 'New York')")
                .await
                .unwrap();

            let row = client
                .simple_query("SELECT name, city FROM persons")
                .await
                .unwrap()
                .into_first_result()
                .remove(0);

            let name: &str = row.get(0).unwrap();
            let city: &str = row.get(1).unwrap();

            assert_eq!("John Legend", name);
            assert_eq!("New York", city);
        })
        .await
    }

    #[tokio::test]
    async fn applies_migration_grouped_transaction() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            embedded::migrations::runner()
                .set_grouped(true)
                .run_async(&mut client)
                .await
                .unwrap();

            client
                .simple_query("INSERT INTO persons (name, city) VALUES ('John Legend', 'New York')")
                .await
                .unwrap();

            let row = client
                .simple_query("SELECT name, city FROM persons")
                .await
                .unwrap()
                .into_first_result()
                .remove(0);

            let name: &str = row.get(0).unwrap();
            let city: &str = row.get(1).unwrap();

            assert_eq!("John Legend", name);
            assert_eq!("New York", city);
        })
        .await
    }

    #[tokio::test]
    async fn applies_new_migration() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            embedded::migrations::runner()
                .run_async(&mut client)
                .await
                .unwrap();

            let migrations = get_migrations();
            let mchecksum = migrations[4].checksum();

            client
                .migrate(
                    &migrations,
                    true,
                    true,
                    false,
                    Target::Latest,
                    DEFAULT_TABLE_NAME,
                )
                .await
                .unwrap();

            let current = client
                .get_last_applied_migration(DEFAULT_TABLE_NAME)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(5, current.version());
            assert_eq!(mchecksum, current.checksum());
        })
        .await;
    }

    #[tokio::test]
    async fn updates_schema_history() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            embedded::migrations::runner()
                .run_async(&mut client)
                .await
                .unwrap();

            let current = client
                .get_last_applied_migration(DEFAULT_TABLE_NAME)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(4, current.version());
            assert_eq!(
                OffsetDateTime::now_utc().date(),
                current.applied_on().unwrap().date()
            );
        })
        .await
    }

    #[tokio::test]
    async fn updates_schema_history_grouped_transaction() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            embedded::migrations::runner()
                .set_grouped(true)
                .run_async(&mut client)
                .await
                .unwrap();

            let current = client
                .get_last_applied_migration(DEFAULT_TABLE_NAME)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(4, current.version());
            assert_eq!(
                OffsetDateTime::now_utc().date(),
                current.applied_on().unwrap().date()
            );
        })
        .await
    }

    #[tokio::test]
    async fn updates_to_last_working_if_not_grouped_transaction() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            let result = broken::migrations::runner().run_async(&mut client).await;

            let current = client
                .get_last_applied_migration(DEFAULT_TABLE_NAME)
                .await
                .unwrap()
                .unwrap();

            let err = result.unwrap_err();
            let migrations = get_migrations();
            let applied_migrations = err.report().unwrap().applied_migrations();

            assert_eq!(
                OffsetDateTime::now_utc().date(),
                current.applied_on().unwrap().date()
            );
            assert_eq!(2, current.version());
            assert_eq!(2, applied_migrations.len());

            assert_eq!(1, applied_migrations[0].version());
            assert_eq!(2, applied_migrations[1].version());

            assert_eq!("initial", migrations[0].name());
            assert_eq!("add_cars_table", applied_migrations[1].name());

            #[cfg(not(feature = "int8-versions"))]
            assert_eq!(2959965718684201605, applied_migrations[0].checksum());
            #[cfg(feature = "int8-versions")]
            assert_eq!(13938959368620441626, applied_migrations[0].checksum());

            #[cfg(not(feature = "int8-versions"))]
            assert_eq!(8238603820526370208, applied_migrations[1].checksum());
            #[cfg(feature = "int8-versions")]
            assert_eq!(5394706226941044339, applied_migrations[1].checksum());
        })
        .await
    }

    #[tokio::test]
    async fn doesnt_update_to_last_working_if_grouped() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            let result = broken::migrations::runner()
                .set_grouped(true)
                .run_async(&mut client)
                .await;

            let current = client
                .get_last_applied_migration(DEFAULT_TABLE_NAME)
                .await
                .unwrap();

            assert!(current.is_none());
            // matches!(current, None);

            result.unwrap_err();

            let rows = client
                .simple_query("SELECT version FROM refinery_schema_history")
                .await
                .unwrap()
                .into_first_result();

            assert!(rows.is_empty());
        })
        .await
    }

    #[tokio::test]
    async fn gets_applied_migrations() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            embedded::migrations::runner()
                .run_async(&mut client)
                .await
                .unwrap();

            let applied_migrations = client
                .get_applied_migrations(DEFAULT_TABLE_NAME)
                .await
                .unwrap();
            let migrations = get_migrations();
            assert_eq!(4, applied_migrations.len());

            assert_eq!(migrations[0].version(), applied_migrations[0].version());
            assert_eq!(migrations[1].version(), applied_migrations[1].version());
            assert_eq!(migrations[2].version(), applied_migrations[2].version());
            assert_eq!(migrations[3].version(), applied_migrations[3].version());

            assert_eq!(migrations[0].name(), migrations[0].name());
            assert_eq!(migrations[1].name(), applied_migrations[1].name());
            assert_eq!(migrations[2].name(), applied_migrations[2].name());
            assert_eq!(migrations[3].name(), applied_migrations[3].name());

            assert_eq!(migrations[0].checksum(), applied_migrations[0].checksum());
            assert_eq!(migrations[1].checksum(), applied_migrations[1].checksum());
            assert_eq!(migrations[2].checksum(), applied_migrations[2].checksum());
            assert_eq!(migrations[3].checksum(), applied_migrations[3].checksum());
        })
        .await;
    }

    #[tokio::test]
    async fn migrates_from_config() {
        run_test(async {
            let mut config = Config::from_str(CONFIG).unwrap();

            let migrations = get_migrations();
            let runner = Runner::new(&migrations)
                .set_grouped(false)
                .set_abort_divergent(true)
                .set_abort_missing(true);

            runner.run_async(&mut config).await.unwrap();

            let applied_migrations = runner
                .get_applied_migrations_async(&mut config)
                .await
                .unwrap();
            assert_eq!(5, applied_migrations.len());

            assert_eq!(migrations[0].version(), applied_migrations[0].version());
            assert_eq!(migrations[1].version(), applied_migrations[1].version());
            assert_eq!(migrations[2].version(), applied_migrations[2].version());
            assert_eq!(migrations[3].version(), applied_migrations[3].version());
            assert_eq!(migrations[4].version(), applied_migrations[4].version());

            assert_eq!(migrations[0].name(), migrations[0].name());
            assert_eq!(migrations[1].name(), applied_migrations[1].name());
            assert_eq!(migrations[2].name(), applied_migrations[2].name());
            assert_eq!(migrations[3].name(), applied_migrations[3].name());
            assert_eq!(migrations[4].name(), applied_migrations[4].name());

            assert_eq!(migrations[0].checksum(), applied_migrations[0].checksum());
            assert_eq!(migrations[1].checksum(), applied_migrations[1].checksum());
            assert_eq!(migrations[2].checksum(), applied_migrations[2].checksum());
            assert_eq!(migrations[3].checksum(), applied_migrations[3].checksum());
            assert_eq!(migrations[4].checksum(), applied_migrations[4].checksum());
        })
        .await;
    }

    #[tokio::test]
    async fn migrate_from_config_report_contains_migrations() {
        run_test(async {
            let mut config = Config::from_str(CONFIG).unwrap();

            let migrations = get_migrations();
            let runner = Runner::new(&migrations)
                .set_grouped(false)
                .set_abort_divergent(true)
                .set_abort_missing(true);

            let report = runner.run_async(&mut config).await.unwrap();

            let applied_migrations = report.applied_migrations();
            assert_eq!(5, applied_migrations.len());

            assert_eq!(migrations[0].version(), applied_migrations[0].version());
            assert_eq!(migrations[1].version(), applied_migrations[1].version());
            assert_eq!(migrations[2].version(), applied_migrations[2].version());
            assert_eq!(migrations[3].version(), applied_migrations[3].version());
            assert_eq!(migrations[4].version(), applied_migrations[4].version());

            assert_eq!(migrations[0].name(), migrations[0].name());
            assert_eq!(migrations[1].name(), applied_migrations[1].name());
            assert_eq!(migrations[2].name(), applied_migrations[2].name());
            assert_eq!(migrations[3].name(), applied_migrations[3].name());
            assert_eq!(migrations[4].name(), applied_migrations[4].name());

            assert_eq!(migrations[0].checksum(), applied_migrations[0].checksum());
            assert_eq!(migrations[1].checksum(), applied_migrations[1].checksum());
            assert_eq!(migrations[2].checksum(), applied_migrations[2].checksum());
            assert_eq!(migrations[3].checksum(), applied_migrations[3].checksum());
            assert_eq!(migrations[4].checksum(), applied_migrations[4].checksum());
        })
        .await;
    }

    #[tokio::test]
    async fn migrate_from_config_report_returns_last_applied_migration() {
        run_test(async {
            let mut config = Config::from_str(CONFIG).unwrap();

            let migrations = get_migrations();
            let runner = Runner::new(&migrations)
                .set_grouped(false)
                .set_abort_divergent(true)
                .set_abort_missing(true);

            runner.run_async(&mut config).await.unwrap();

            let applied_migration = runner
                .get_last_applied_migration_async(&mut config)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(5, applied_migration.version());

            assert_eq!(migrations[4].version(), applied_migration.version());
            assert_eq!(migrations[4].name(), applied_migration.name());
            assert_eq!(migrations[4].checksum(), applied_migration.checksum());
        })
        .await;
    }

    #[tokio::test]
    async fn migrates_to_target_migration() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            let report = embedded::migrations::runner()
                .set_target(Target::Version(3))
                .run_async(&mut client)
                .await
                .unwrap();

            let current = client
                .get_last_applied_migration(DEFAULT_TABLE_NAME)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(3, current.version());

            let migrations = get_migrations();
            let applied_migrations = report.applied_migrations();

            assert_eq!(3, applied_migrations.len());

            assert_eq!(migrations[0].version(), applied_migrations[0].version());
            assert_eq!(migrations[1].version(), applied_migrations[1].version());
            assert_eq!(migrations[2].version(), applied_migrations[2].version());

            assert_eq!(migrations[0].name(), migrations[0].name());
            assert_eq!(migrations[1].name(), applied_migrations[1].name());
            assert_eq!(migrations[2].name(), applied_migrations[2].name());

            assert_eq!(migrations[0].checksum(), applied_migrations[0].checksum());
            assert_eq!(migrations[1].checksum(), applied_migrations[1].checksum());
            assert_eq!(migrations[2].checksum(), applied_migrations[2].checksum());
        })
        .await;
    }

    #[tokio::test]
    async fn migrates_to_target_migration_grouped() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            let report = embedded::migrations::runner()
                .set_target(Target::Version(3))
                .set_grouped(true)
                .run_async(&mut client)
                .await
                .unwrap();

            let current = client
                .get_last_applied_migration(DEFAULT_TABLE_NAME)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(3, current.version());

            let migrations = get_migrations();
            let applied_migrations = report.applied_migrations();

            assert_eq!(3, applied_migrations.len());

            assert_eq!(migrations[0].version(), applied_migrations[0].version());
            assert_eq!(migrations[1].version(), applied_migrations[1].version());
            assert_eq!(migrations[2].version(), applied_migrations[2].version());

            assert_eq!(migrations[0].name(), migrations[0].name());
            assert_eq!(migrations[1].name(), applied_migrations[1].name());
            assert_eq!(migrations[2].name(), applied_migrations[2].name());

            assert_eq!(migrations[0].checksum(), applied_migrations[0].checksum());
            assert_eq!(migrations[1].checksum(), applied_migrations[1].checksum());
            assert_eq!(migrations[2].checksum(), applied_migrations[2].checksum());
        })
        .await;
    }

    #[tokio::test]
    async fn doesnt_run_migrations_if_fake() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            let report = embedded::migrations::runner()
                .set_target(Target::Fake)
                .run_async(&mut client)
                .await
                .unwrap();

            let applied_migrations = report.applied_migrations();

            assert!(applied_migrations.is_empty());

            let current = client
                .get_last_applied_migration(DEFAULT_TABLE_NAME)
                .await
                .unwrap()
                .unwrap();
            let migrations = get_migrations();
            let mchecksum = migrations[3].checksum();

            assert_eq!(4, current.version());
            assert_eq!(mchecksum, current.checksum());

            let rows = client
                .simple_query(
                    "SELECT table_name FROM information_schema.tables WHERE table_name='persons'",
                )
                .await
                .unwrap()
                .into_first_result();

            assert!(rows.is_empty());
        })
        .await;
    }

    #[tokio::test]
    async fn doesnt_run_migrations_if_fake_version() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();

            let mut client = connect(&config).await;

            let report = embedded::migrations::runner()
                .set_target(Target::FakeVersion(2))
                .run_async(&mut client)
                .await
                .unwrap();

            let applied_migrations = report.applied_migrations();

            assert!(applied_migrations.is_empty());

            let current = client
                .get_last_applied_migration(DEFAULT_TABLE_NAME)
                .await
                .unwrap()
                .unwrap();
            let migrations = get_migrations();
            let mchecksum = migrations[1].checksum();

            assert_eq!(2, current.version());
            assert_eq!(mchecksum, current.checksum());

            let rows = client
                .simple_query(
                    "SELECT table_name FROM information_schema.tables WHERE table_name='persons'",
                )
                .await
                .unwrap()
                .into_first_result();

            assert!(rows.is_empty());
        })
        .await;
    }

    #[tokio::test]
    #[cfg(feature = "int8-versions")]
    async fn applies_migration_int8() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();
            let mut client = connect(&config).await;

            let report = int8::migrations::runner()
                .run_async(&mut client)
                .await
                .unwrap();
            let applied = client
                .get_applied_migrations(DEFAULT_TABLE_NAME)
                .await
                .unwrap();

            assert!(applied.last().unwrap().version() > i64::from(i32::MAX));
            assert_eq!(report.applied_migrations(), &applied);
        })
        .await;
    }

    #[tokio::test]
    async fn rolls_back_failed_migration() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();
            let mut client = connect(&config).await;

            // the error is in the last statement of the batch, after a result set
            let migration = Migration::unapplied(
                "V1__broken",
                "CREATE TABLE broken (id int); SELECT 1; INSERT INTO broken VALUES (1 / 0);",
            )
            .unwrap();
            client
                .migrate(
                    &[migration],
                    true,
                    true,
                    false,
                    Target::Latest,
                    DEFAULT_TABLE_NAME,
                )
                .await
                .unwrap_err();

            assert!(client
                .get_applied_migrations(DEFAULT_TABLE_NAME)
                .await
                .unwrap()
                .is_empty());

            let rows = client
                .simple_query(
                    "SELECT table_name FROM information_schema.tables WHERE table_name='broken'",
                )
                .await
                .unwrap()
                .into_first_result();
            assert!(rows.is_empty());
        })
        .await;
    }
    #[tokio::test]
    async fn errors_if_migration_ends_transaction() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();
            let mut client = connect(&config).await;

            // the migration handles its own error, so the query itself succeeds
            let migration = Migration::unapplied(
                "V1__rolled_back",
                concat!(
                    "BEGIN TRY ",
                    "CREATE TABLE rolled_back (id int); INSERT INTO rolled_back VALUES (1 / 0); ",
                    "END TRY BEGIN CATCH ROLLBACK; END CATCH"
                ),
            )
            .unwrap();

            for grouped in [false, true] {
                let err = client
                    .migrate(
                        std::slice::from_ref(&migration),
                        true,
                        true,
                        grouped,
                        Target::Latest,
                        DEFAULT_TABLE_NAME,
                    )
                    .await
                    .unwrap_err();
                assert!(err.to_string().contains("must not end the transaction"));

                // otherwise the next run would skip it
                assert!(client
                    .get_applied_migrations(DEFAULT_TABLE_NAME)
                    .await
                    .unwrap()
                    .is_empty());
            }
        })
        .await;
    }

    #[tokio::test]
    async fn errors_if_migration_leaves_transaction_open() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();
            let mut client = connect(&config).await;

            let left_open =
                Migration::unapplied("V1__test", "BEGIN TRAN; CREATE TABLE test (id int);")
                    .unwrap();
            let err = Runner::new(&[left_open])
                .run_async(&mut client)
                .await
                .unwrap_err();
            assert!(err.to_string().contains("nor leave another one open"));

            // everything was rolled back, so the client can still be used to apply the fixed migration
            let fixed = Migration::unapplied(
                "V1__test",
                "BEGIN TRAN; CREATE TABLE test (id int); COMMIT;",
            )
            .unwrap();
            Runner::new(&[fixed]).run_async(&mut client).await.unwrap();
            drop(client);

            let applied_migrations = connect(&config)
                .await
                .get_applied_migrations(DEFAULT_TABLE_NAME)
                .await
                .unwrap();
            assert_eq!(1, applied_migrations.len());
        })
        .await;
    }

    #[tokio::test]
    async fn migrates_inside_transaction_of_the_caller() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();
            let mut client = connect(&config).await;

            client.simple_query("BEGIN TRAN").await.unwrap();
            let report = embedded::migrations::runner()
                .run_async(&mut client)
                .await
                .unwrap();
            assert_eq!(4, report.applied_migrations().len());
            client.simple_query("ROLLBACK").await.unwrap();

            let rows = client
                .simple_query("SELECT name FROM sys.tables")
                .await
                .unwrap()
                .into_first_result();
            assert!(rows.is_empty());
        })
        .await;
    }

    #[tokio::test]
    async fn runs_with_schema_qualified_table_name() {
        run_test(async {
            let config = Config::from_str(CONFIG).unwrap();
            let mut client = connect(&config).await;

            // a table with the same name on another schema is a different table
            client
                .simple_query(format!("CREATE TABLE {DEFAULT_TABLE_NAME} (id int)"))
                .await
                .unwrap();
            client.simple_query("CREATE SCHEMA other").await.unwrap();

            let mut runner = embedded::migrations::runner();
            runner.set_migration_table_name(format!("other.{DEFAULT_TABLE_NAME}"));

            let report = runner.run_async(&mut client).await.unwrap();
            assert_eq!(4, report.applied_migrations().len());

            let report = runner.run_async(&mut client).await.unwrap();
            assert!(report.applied_migrations().is_empty());
        })
        .await;
    }

    #[tokio::test]
    async fn migrates_database_with_case_sensitive_collation() {
        run_test_with_options("COLLATE Latin1_General_CS_AS", async {
            let config = Config::from_str(CONFIG).unwrap();
            let mut client = connect(&config).await;

            for expected in [4, 0] {
                let report = embedded::migrations::runner()
                    .run_async(&mut client)
                    .await
                    .unwrap();
                assert_eq!(expected, report.applied_migrations().len());
            }
        })
        .await;
    }
}
