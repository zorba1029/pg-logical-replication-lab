use anyhow::{bail, Context, Result};
use std::{env, time::Duration};

#[derive(Debug, Clone)]
pub struct Config {
    pub database_url: String,
    pub slot_name: String,
    pub publication_name: String,
    pub consumer_name: String,
    pub poll_interval: Duration,
    pub peek_batch_size: i64,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let slot_name = env_or("SLOT_NAME", "orders_lab_slot");
        let publication_name = env_or("PUBLICATION_NAME", "orders_lab_publication");
        validate_identifier("SLOT_NAME", &slot_name)?;
        validate_identifier("PUBLICATION_NAME", &publication_name)?;

        let poll_interval_ms = env_or("POLL_INTERVAL_MS", "500")
            .parse::<u64>()
            .context("POLL_INTERVAL_MS must be an unsigned integer")?;
        let peek_batch_size = env_or("PEEK_BATCH_SIZE", "1000")
            .parse::<i64>()
            .context("PEEK_BATCH_SIZE must be an integer")?;
        if peek_batch_size <= 0 {
            bail!("PEEK_BATCH_SIZE must be greater than zero");
        }

        Ok(Self {
            database_url: env_or(
                "DATABASE_URL",
                "postgres://postgres:postgres@localhost:5432/replication_lab",
            ),
            slot_name,
            publication_name,
            consumer_name: env_or("CONSUMER_NAME", "orders_projection"),
            poll_interval: Duration::from_millis(poll_interval_ms),
            peek_batch_size,
        })
    }
}

fn env_or(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

fn validate_identifier(name: &str, value: &str) -> Result<()> {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        bail!("{name} cannot be empty");
    };
    if !(first.is_ascii_lowercase() || first == '_')
        || !chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_')
    {
        bail!("{name} must match [a-z_][a-z0-9_]*");
    }
    Ok(())
}

