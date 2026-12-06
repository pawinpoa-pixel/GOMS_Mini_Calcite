//! A client for the coordinator's HTTP API, as used by the command-line client.

use crate::server::{QueryRequest, STAGES_HEADER};

pub enum Reply {
    /// The result rows as an Arrow IPC stream, and how many tasks each stage ran.
    Rows { ipc: Vec<u8>, stages: String },
    /// The answer to an EXPLAIN query.
    Explain(String),
}

/// Sends `sql` to the coordinator at `url` (for example `http://127.0.0.1:7000`). Errors
/// are the coordinator's own message, or why it could not be reached.
pub async fn send_query(url: &str, sql: &str) -> Result<Reply, String> {
    let url = format!("{}/query", url.trim_end_matches('/'));
    let request = QueryRequest {
        sql: sql.to_string(),
    };
    let response = reqwest::Client::new()
        .post(&url)
        .json(&request)
        .send()
        .await
        .map_err(|e| format!("cannot reach the coordinator at {url}: {e}"))?;
    let status = response.status();
    let stages = response
        .headers()
        .get(STAGES_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let body = response.bytes().await.map_err(|e| e.to_string())?;
    let text = || String::from_utf8_lossy(&body).into_owned();
    match stages {
        // The coordinator always explains a failure. An empty answer comes from some other
        // server on that port: on macOS the AirPlay Receiver also listens on port 7000.
        _ if !status.is_success() && text().trim().is_empty() => Err(format!(
            "{url} answered {status} with no message; is the coordinator running there? \
             (On macOS, the AirPlay Receiver also answers on port 7000.)"
        )),
        _ if !status.is_success() => Err(text()),
        Some(stages) => Ok(Reply::Rows {
            ipc: body.to_vec(),
            stages,
        }),
        None => Ok(Reply::Explain(text())),
    }
}
