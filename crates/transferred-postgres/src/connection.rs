//! Shared connect path: libpq `sslmode` semantics on top of rustls.

use log::warn;
use tokio_postgres::{Client, Config};
use transferred_core::AnyError;

use crate::tls::{encrypting_connector, verifying_connector};

/// libpq's strictest `sslmode`, spelled the same in URL and key=value DSNs; `Config` rejects it.
const VERIFY_FULL: &str = "sslmode=verify-full";

/// Connects to Postgres, reading `sslmode` out of the DSN the way libpq does.
pub(crate) async fn connect(dsn: &str) -> Result<Client, AnyError> {
    let (rewritten, verify) = split_verify_full(dsn);
    // libpq's own "unexpected EOF" names no shape, and the dsn cannot be echoed back: it holds the password.
    let config: Config = rewritten.parse().map_err(|_err| {
        "invalid dsn: expected `postgres://user:password@host:port/database` or `key=value` pairs"
    })?;
    let connector = if verify {
        verifying_connector()?
    } else {
        encrypting_connector()?
    };
    let (client, connection) = config.connect(connector).await?;

    drop(tokio::spawn(async move {
        if let Err(error) = connection.await {
            warn!(target: "postgres::connection", "postgres connection closed: {error}");
        }
    }));

    Ok(client)
}

/// Rewrites `sslmode=verify-full` to the `require` `Config` understands, and reports the intent.
fn split_verify_full(dsn: &str) -> (String, bool) {
    (
        dsn.replace(VERIFY_FULL, "sslmode=require"),
        dsn.contains(VERIFY_FULL),
    )
}

#[cfg(test)]
mod tests {
    use super::split_verify_full;

    #[test]
    fn rewrites_verify_full_to_require() {
        let (dsn, verify) =
            split_verify_full("postgresql://u:p@h/db?sslmode=verify-full&application_name=x");

        assert_eq!(
            dsn,
            "postgresql://u:p@h/db?sslmode=require&application_name=x"
        );
        assert!(verify);
    }

    #[test]
    fn rewrites_verify_full_in_key_value_form() {
        let (dsn, verify) = split_verify_full("host=h user=u sslmode=verify-full dbname=db");

        assert_eq!(dsn, "host=h user=u sslmode=require dbname=db");
        assert!(verify);
    }

    #[test]
    fn leaves_other_modes_untouched() {
        for dsn in [
            "postgresql://u:p@h/db?sslmode=require",
            "postgresql://u:p@h/db",
            "host=h user=u sslmode=require",
        ] {
            assert_eq!(split_verify_full(dsn), (dsn.to_owned(), false));
        }
    }
}
