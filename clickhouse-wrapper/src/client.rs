//! Queries the wrapper runs against its own server, over loopback HTTP.

use anyhow::{bail, Context, Result};
use std::time::Duration;

#[derive(Clone)]
pub struct Client {
    http_port: u16,
    user: String,
    password: String,
    http: reqwest::Client,
}

impl Client {
    pub fn new(http_port: u16, user: &str, password: &str) -> Self {
        Self {
            http_port,
            user: user.to_string(),
            password: password.to_string(),
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(120))
                // No connection is kept between two queries: a server told
                // to stop waits for every open connection, an idle one too.
                .pool_max_idle_per_host(0)
                .build()
                .expect("a plain HTTP client always builds"),
        }
    }

    /// The body of the answer, or the first line of the server's error.
    pub async fn query(&self, sql: &str) -> Result<String> {
        let url = format!("http://127.0.0.1:{}/?database=system", self.http_port);
        let response = self
            .http
            .post(url)
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Key", &self.password)
            .body(sql.to_string())
            .send()
            .await
            .context("the server did not answer")?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!("{}", body.lines().next().unwrap_or("query failed"));
        }
        Ok(body)
    }
}
