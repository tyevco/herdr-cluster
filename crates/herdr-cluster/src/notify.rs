//! Done/blocked notifications: when a session's agent finishes its turn
//! (`done`) or waits for an answer (`blocked`), POST a small JSON message to
//! its owner's webhook. Off unless `HERDR_NOTIFY_WEBHOOKS_FILE` names a file
//! (mount it from a Secret) mapping logins to URLs:
//!
//! ```json
//! {"alice@example.com": "https://hooks.example.com/services/..."}
//! ```
//!
//! The file is read at each notification, so a Secret update applies without
//! a restart. The message carries the session's address, name, status and
//! owner, never its screen; `text` makes it readable as a Slack-style
//! incoming webhook as is.

use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::Full;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use serde_json::{json, Value};

type Https = hyper_rustls::HttpsConnector<hyper_util::client::legacy::connect::HttpConnector>;

/// How long one POST may take.
const POST_TIMEOUT: Duration = Duration::from_secs(10);

/// Statuses worth telling the owner about.
pub fn worth_telling(status: &str) -> bool {
    matches!(status, "done" | "blocked")
}

pub struct Notifier {
    file: Option<PathBuf>,
    client: Option<Client<Https, Full<Bytes>>>,
}

impl Notifier {
    pub fn new(file: Option<PathBuf>) -> Self {
        let client = file.as_ref().and_then(|_| {
            let https = hyper_rustls::HttpsConnectorBuilder::new()
                .with_native_roots()
                .map_err(|e| tracing::error!("webhooks: no TLS roots: {e}"))
                .ok()?
                .https_or_http()
                .enable_http1()
                .build();
            Some(Client::builder(TokioExecutor::new()).build(https))
        });
        Notifier { file, client }
    }

    /// Whether notifications are on.
    pub fn enabled(&self) -> bool {
        self.client.is_some()
    }

    /// `login`'s webhook URL, if the file has one.
    fn url_for(&self, login: &str) -> Option<String> {
        let path = self.file.as_ref()?;
        let text = match std::fs::read_to_string(path) {
            Ok(t) => t,
            Err(e) => {
                tracing::warn!(file = %path.display(), "webhooks: {e}");
                return None;
            }
        };
        let map: Value = serde_json::from_str(&text)
            .map_err(|e| tracing::warn!(file = %path.display(), "webhooks: not JSON: {e}"))
            .ok()?;
        let url = map.get(login)?.as_str()?;
        if !(url.starts_with("https://") || url.starts_with("http://")) {
            tracing::warn!("webhooks: the URL for {login} is not http(s); skipped");
            return None;
        }
        Some(url.to_string())
    }

    /// Tell `owner` that `terminal` (`pod/tN`, named `name`) is now `status`.
    /// Fire and forget: failures are logged, never retried.
    pub fn tell(
        &self,
        cluster: &str,
        owner: &str,
        terminal: &str,
        name: Option<&str>,
        status: &str,
    ) {
        let (Some(client), Some(url)) = (self.client.clone(), self.url_for(owner)) else {
            return;
        };
        let what = name.unwrap_or(terminal);
        let text = match status {
            "blocked" => format!("{what} on {cluster} is waiting for you ({terminal})"),
            _ => format!("{what} on {cluster} is done ({terminal})"),
        };
        let body = json!({
            "event": status,
            "terminal": terminal,
            "name": name,
            "owner": owner,
            "cluster": cluster,
            "ts": crate::store::now_ms(),
            "text": text,
        });
        let terminal = terminal.to_string();
        tokio::spawn(async move {
            let req = match hyper::Request::post(&url)
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(body.to_string())))
            {
                Ok(r) => r,
                Err(e) => {
                    tracing::warn!("webhook for {terminal}: {e}");
                    return;
                }
            };
            match tokio::time::timeout(POST_TIMEOUT, client.request(req)).await {
                Ok(Ok(r)) if r.status().is_success() => {
                    tracing::debug!(%terminal, "webhook sent")
                }
                Ok(Ok(r)) => tracing::warn!(%terminal, status = %r.status(), "webhook refused"),
                Ok(Err(e)) => tracing::warn!(%terminal, "webhook: {e}"),
                Err(_) => tracing::warn!(%terminal, "webhook timed out"),
            }
        });
    }
}
