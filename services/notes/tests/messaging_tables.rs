//! The outbox of `schema.sql` is the table that `ratatoskr-service-runtime` reads and writes. The
//! crate never applies its definition, so a new revision of it must be copied.

use ratatoskr_notes_persistence::test_support::TestDatabase;
use ratatoskr_service_runtime::SchemaName;
use sqlx::AssertSqlSafe;
use sqlx::postgres::PgPool;

type Failure = Box<dyn std::error::Error + Send + Sync>;

/// The columns, the constraints and the indexes of the outbox in `schema`, without the name of
/// the schema.
async fn definition(pool: &PgPool, schema: &str) -> Result<Vec<String>, Failure> {
    let lines: Vec<String> = sqlx::query_scalar(
        "select format('column %s.%s %s null=%s default=%s identity=%s', table_name, column_name, \
         data_type, is_nullable, column_default, is_identity) from information_schema.columns \
         where table_schema = $1 and table_name = 'outbox' \
         union all \
         select format('constraint %s.%s %s', r.relname, c.conname, pg_get_constraintdef(c.oid)) \
         from pg_constraint c join pg_class r on r.oid = c.conrelid \
         where r.relnamespace = $1::regnamespace and r.relname = 'outbox' \
         union all \
         select indexdef from pg_indexes where schemaname = $1 \
         and tablename = 'outbox' \
         order by 1",
    )
    .bind(schema)
    .fetch_all(pool)
    .await?;
    Ok(lines
        .into_iter()
        .map(|line| line.replace(&format!("{schema}."), ""))
        .collect())
}

#[tokio::test]
async fn schema_holds_the_outbox_of_the_runtime_crate() -> Result<(), Failure> {
    let database = TestDatabase::create().await?;
    let reference = SchemaName::parse("reference")?;
    sqlx::raw_sql(AssertSqlSafe(format!(
        "create schema {reference}; {}",
        reference.table_definitions()
    )))
    .execute(database.pool())
    .await?;

    let mut stored = definition(database.pool(), "notes").await?;
    let own = stored.len();
    // The one addition of this service: the closed list of its subjects.
    stored.retain(|line| !line.starts_with("constraint outbox.outbox_subject_is_known "));
    assert_eq!(own, stored.len() + 1, "the closed list of subjects exists");
    let wanted = definition(database.pool(), "reference").await?;
    assert!(wanted.len() > 10, "the reference outbox exists: {wanted:?}");
    assert_eq!(stored, wanted);
    database.cleanup().await?;
    Ok(())
}
