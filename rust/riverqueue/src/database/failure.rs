//! What a failed statement's error says about trying it again.

#[cfg(feature = "sqlite")]
use sqlx::sqlite::SqliteError;

use crate::Error;

/// Why a statement failed, for code that doesn't know either database's errors.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FailureKind {
    /// The pool is closed, so nothing can be written anymore.
    PoolClosed,
    /// The database can't store a value that it was given, such as a NUL
    /// character in JSON on Postgres. Trying again can't help.
    RejectedValue,
    /// Postgres gave up on the statement because of its `statement_timeout` or
    /// `lock_timeout`. One locked row can cause this, and waiting can help.
    StatementTimeout,
    /// Anything else, like a lost connection, which may be temporary but isn't
    /// about what was written.
    Other,
}

impl FailureKind {
    /// Classifies an error by the SQLx error that caused it, if one did.
    pub(crate) fn of(error: &Error) -> Self {
        match sqlx_cause(error) {
            Some(sqlx::Error::Database(error)) => Self::of_database_error(error.as_ref()),
            Some(sqlx::Error::Encode(_)) => Self::RejectedValue,
            Some(sqlx::Error::PoolClosed) => Self::PoolClosed,
            None if matches!(error, Error::Json(_)) => Self::RejectedValue,
            _ => Self::Other,
        }
    }

    fn of_database_error(error: &dyn sqlx::error::DatabaseError) -> Self {
        let code = error.code().unwrap_or_default();
        #[cfg(feature = "sqlite")]
        if error.try_downcast_ref::<SqliteError>().is_some() {
            return Self::of_sqlite(code.parse().unwrap_or_default(), error.message());
        }
        Self::of_postgres(&code)
    }

    fn of_postgres(sqlstate: &str) -> Self {
        match sqlstate {
            // Lock not available, and query canceled.
            "55P03" | "57014" => Self::StatementTimeout,
            // Classes for data exceptions, integrity constraints, check options,
            // program limits, and errors raised by a trigger or function.
            _ if ["22", "23", "44", "54", "P0"]
                .iter()
                .any(|class| sqlstate.starts_with(class)) =>
            {
                Self::RejectedValue
            }
            _ => Self::Other,
        }
    }

    #[cfg(feature = "sqlite")]
    fn of_sqlite(code: i32, message: &str) -> Self {
        // Extended codes keep the primary code in their lowest byte.
        match code & 0xff {
            // ERROR is used for malformed JSON, but also for a missing table or
            // column.
            1 if !message.starts_with("no such ") => Self::RejectedValue,
            // TOOBIG, CONSTRAINT, and MISMATCH.
            18..=20 => Self::RejectedValue,
            _ => Self::Other,
        }
    }
}

/// Returns the SQLx error that caused `error`, if one did.
fn sqlx_cause(error: &Error) -> Option<&sqlx::Error> {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(mut current) = source {
        // A database error is transparent, so its driver error appears in
        // the chain only through the variant.
        if let Some(Error::Database(inner)) = current.downcast_ref::<Error>() {
            current = inner;
        }
        if let Some(cause) = current.downcast_ref::<sqlx::Error>() {
            return Some(cause);
        }
        source = current.source();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::FailureKind::{self, Other, PoolClosed, RejectedValue, StatementTimeout};
    use crate::{Error, ExtensionPhase};

    #[test]
    fn postgres_codes() {
        for (sqlstate, kind) in [
            ("22P05", RejectedValue), // a NUL character
            ("23514", RejectedValue), // a check constraint
            ("44000", RejectedValue), // a view's check option
            ("54001", RejectedValue), // JSON that's nested too deeply
            ("P0001", RejectedValue), // raised by a trigger
            ("55P03", StatementTimeout),
            ("57014", StatementTimeout),
            ("40P01", Other), // a deadlock
            ("55006", Other), // an object in use
            ("57P01", Other), // the server is shutting down
            ("", Other),
        ] {
            assert_eq!(FailureKind::of_postgres(sqlstate), kind, "{sqlstate}");
        }
    }

    #[cfg(feature = "sqlite")]
    #[test]
    fn sqlite_codes() {
        for (code, message, kind) in [
            (1, "malformed JSON", RejectedValue),
            (18, "string or blob too big", RejectedValue),
            (275, "CHECK constraint failed", RejectedValue), // an extended code
            (1, "no such table: river_job", Other),
            (5, "database is locked", Other),
        ] {
            assert_eq!(FailureKind::of_sqlite(code, message), kind, "{message}");
        }
    }

    #[test]
    fn values_that_cannot_be_encoded_are_rejected() {
        let json = serde_json::from_str::<()>("{").unwrap_err();
        assert_eq!(FailureKind::of(&json.into()), RejectedValue);
        let encode = sqlx::Error::Encode("unencodable".into());
        assert_eq!(FailureKind::of(&encode.into()), RejectedValue);
    }

    #[test]
    fn causes_are_found_in_extension_errors() {
        let phase = ExtensionPhase::AddOn { operation: "test" };
        let closed = Error::extension(phase, sqlx::Error::PoolClosed);
        assert_eq!(FailureKind::of(&closed), PoolClosed);
        assert_eq!(FailureKind::of(&Error::extension(phase, "other")), Other);
    }

    #[cfg(feature = "sqlite")]
    #[tokio::test]
    async fn sqlite_rejects_malformed_json_but_not_missing_tables() {
        let pool = sqlx::SqlitePool::connect_lazy("sqlite::memory:").unwrap();
        for (sql, kind) in [
            ("SELECT jsonb('{')", RejectedValue),
            ("SELECT * FROM missing", Other),
        ] {
            let error = sqlx::query(sql).execute(&pool).await.unwrap_err();
            assert_eq!(FailureKind::of(&error.into()), kind, "{sql}");
        }
    }

    #[cfg(all(feature = "postgres", river_postgres_tests))]
    mod postgres {
        use super::*;

        fn connect(settings: &[(&str, &str)]) -> sqlx::PgPool {
            let url = std::env::var("RIVER_RUST_DATABASE_URL")
                .expect("RIVER_RUST_DATABASE_URL must point at a disposable test database");
            let options: sqlx::postgres::PgConnectOptions = url.parse().unwrap();
            sqlx::PgPool::connect_lazy_with(options.options(settings.iter().copied()))
        }

        #[tokio::test]
        async fn nul_characters_are_rejected() {
            let pool = connect(&[]);
            let error = sqlx::query(r#"SELECT '"\u0000"'::jsonb"#)
                .execute(&pool)
                .await
                .unwrap_err();
            assert_eq!(FailureKind::of(&error.into()), RejectedValue);
        }

        #[tokio::test]
        async fn lock_timeouts_are_statement_timeouts() {
            let pool = connect(&[("lock_timeout", "10ms")]);
            let lock = "SELECT pg_advisory_xact_lock($1)";
            let key: i64 = rand::random();
            let mut holder = pool.begin().await.unwrap();
            sqlx::query(lock)
                .bind(key)
                .execute(&mut *holder)
                .await
                .unwrap();
            let error = sqlx::query(lock)
                .bind(key)
                .execute(&pool)
                .await
                .unwrap_err();
            assert_eq!(FailureKind::of(&error.into()), StatementTimeout);
        }

        #[tokio::test]
        async fn slow_statements_are_statement_timeouts() {
            let pool = connect(&[("statement_timeout", "10ms")]);
            let error = sqlx::query("SELECT pg_sleep(10)")
                .execute(&pool)
                .await
                .unwrap_err();
            assert_eq!(FailureKind::of(&error.into()), StatementTimeout);
        }
    }
}
