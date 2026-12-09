//! The coordinator's HTTP API.
//!
//! `POST /query` with `{"sql": "..."}` answers with the result as an Arrow IPC stream, and
//! an `x-stages` header saying how many tasks each stage ran. For `EXPLAIN ...` it answers
//! with the distributed plan as text.
//!
//! `GET /` serves the front page and `GET /console` the query console, from the repository's
//! `frontend/` folder, with their stylesheets and scripts. They are compiled into the binary,
//! so the coordinator needs no files at run time. The console talks to `POST /api/query`,
//! `GET /api/tables`, `GET /api/examples` and `GET /api/cluster` (see [`crate::console`]);
//! the front page only reads `GET /api/cluster`.

use std::sync::Arc;

use axum::Router;
use axum::extract::{Json, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{MethodRouter, get, post};
use common::task::ARROW_STREAM;
use serde::{Deserialize, Serialize};

use crate::console;
use crate::error::CoordinatorError;
use crate::schedule::{Coordinator, QueryResult};

/// The response header that lists how many tasks each stage ran.
pub const STAGES_HEADER: &str = "x-stages";

#[derive(Debug, Serialize, Deserialize)]
pub struct QueryRequest {
    pub sql: String,
}

/// The frontend's files: the front page, and the query console it links to.
const HOME_HTML: &str = include_str!("../../../frontend/home.html");
const HOME_CSS: &str = include_str!("../../../frontend/home.css");
const HOME_JS: &str = include_str!("../../../frontend/home.js");
const CONSOLE_HTML: &str = include_str!("../../../frontend/console.html");
const STYLE_CSS: &str = include_str!("../../../frontend/style.css");
const APP_JS: &str = include_str!("../../../frontend/app.js");

pub fn router(coordinator: Arc<Coordinator>) -> Router {
    Router::new()
        .route("/", frontend_file("text/html", HOME_HTML))
        .route("/home.css", frontend_file("text/css", HOME_CSS))
        .route("/home.js", frontend_file("text/javascript", HOME_JS))
        .route("/console", frontend_file("text/html", CONSOLE_HTML))
        .route("/style.css", frontend_file("text/css", STYLE_CSS))
        .route("/app.js", frontend_file("text/javascript", APP_JS))
        .route("/api/query", post(console::query))
        .route("/api/tables", get(console::tables))
        .route("/api/examples", get(console::examples))
        .route("/api/cluster", get(console::cluster))
        .route("/query", post(query))
        .route("/health", get(|| async { "ok" }))
        .with_state(coordinator)
}

/// Serves one of the frontend's files. `no-cache` makes browsers check for a newer copy each
/// time, so a rebuilt coordinator's page is never mixed with an old cached stylesheet.
fn frontend_file<S: Clone + Send + Sync + 'static>(
    content_type: &'static str,
    body: &'static str,
) -> MethodRouter<S> {
    let content_type = format!("{content_type}; charset=utf-8");
    get(move || async move {
        let headers = [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "no-cache".to_string()),
        ];
        (headers, body)
    })
}

/// The HTTP status for a failed query: the client's fault, a full cluster, or the server's
/// fault.
pub(crate) fn error_status(error: &CoordinatorError) -> StatusCode {
    match error {
        CoordinatorError::Sql(_)
        | CoordinatorError::Unsupported(_)
        | CoordinatorError::Limit(_) => StatusCode::BAD_REQUEST,
        CoordinatorError::Busy(_) => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

async fn query(
    State(coordinator): State<Arc<Coordinator>>,
    Json(request): Json<QueryRequest>,
) -> Response {
    match coordinator.query(&request.sql).await {
        Ok(QueryResult::Rows(output, _)) => {
            let stages: Vec<String> = output.stages.iter().map(|s| s.to_string()).collect();
            let headers = [
                (header::CONTENT_TYPE, ARROW_STREAM.to_string()),
                (
                    header::HeaderName::from_static(STAGES_HEADER),
                    stages.join(", "),
                ),
            ];
            (headers, output.ipc).into_response()
        }
        Ok(QueryResult::Explain(explain)) => explain.text.into_response(),
        Err(e) => (error_status(&e), e.to_string()).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use adapters::{Catalog, MemTable};
    use common::{DataType, Field, Schema};
    use serde_json::Value;

    use super::*;

    /// Serves a coordinator without workers, over one empty table `t(k)`, on a free port.
    async fn serve() -> String {
        let mut catalog = Catalog::new();
        let schema = Schema::new(vec![Field::qualified("t", "k", DataType::Int64)]);
        catalog.register(Arc::new(
            MemTable::try_new("t", schema, vec![vec![]]).unwrap(),
        ));
        let coordinator = Arc::new(Coordinator::new(catalog, vec![]));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router(coordinator)).await.unwrap() });
        base
    }

    #[tokio::test]
    async fn serves_the_frontend_files() {
        let base = serve().await;
        for (path, content_type, body) in [
            ("/", "text/html", HOME_HTML),
            ("/home.css", "text/css", HOME_CSS),
            ("/home.js", "text/javascript", HOME_JS),
            ("/console", "text/html", CONSOLE_HTML),
            ("/style.css", "text/css", STYLE_CSS),
            ("/app.js", "text/javascript", APP_JS),
        ] {
            let response = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            let served = response.headers()[header::CONTENT_TYPE].to_str().unwrap();
            assert!(served.starts_with(content_type), "{path}: {served}");
            assert_eq!(
                response.headers()[header::CACHE_CONTROL],
                "no-cache",
                "{path}"
            );
            assert_eq!(response.text().await.unwrap(), body, "{path}");
        }
    }

    #[tokio::test]
    async fn the_console_api_answers_in_json() {
        let base = serve().await;
        let ask = |sql: &str| {
            let request = reqwest::Client::new()
                .post(format!("{base}/api/query"))
                .json(&QueryRequest { sql: sql.into() });
            async move {
                let response = request.send().await.unwrap();
                (response.status(), response.json::<Value>().await.unwrap())
            }
        };

        let (status, reply) = ask("EXPLAIN SELECT k FROM t").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(reply["kind"], "explain");
        assert!(
            reply["plan"]["text"]
                .as_str()
                .unwrap()
                .starts_with("Planner:"),
            "{reply}"
        );
        assert!(reply["elapsed_ms"].is_f64());
        // Without workers the plan is the fallback: one stage that scans `t`.
        let stages = reply["plan"]["stages"].as_array().unwrap();
        assert_eq!(stages.len(), 1, "{reply}");
        assert_eq!(stages[0]["output"], Value::Null);
        assert_eq!(stages[0]["plan"]["name"], "Scan", "{reply}");

        let (status, reply) = ask("SELECT nope FROM t").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(reply["error"].as_str().unwrap().contains("nope"), "{reply}");

        let tables: Value = reqwest::get(format!("{base}/api/tables"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(
            tables,
            serde_json::json!([
                { "name": "t", "rows": 0, "columns": [{ "name": "k", "type": "BIGINT" }] }
            ])
        );

        let examples: Value = reqwest::get(format!("{base}/api/examples"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(examples.as_array().unwrap().len(), 5, "{examples}");
        assert_eq!(examples[0]["name"], "TPC-H Q1");

        // This coordinator has no workers to check.
        let cluster: Value = reqwest::get(format!("{base}/api/cluster"))
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(cluster, serde_json::json!([]));

        // A body that is not a query request is refused in JSON too.
        let response = reqwest::Client::new()
            .post(format!("{base}/api/query"))
            .header(header::CONTENT_TYPE, "application/json")
            .body(r#"{"query": "SELECT 1"}"#)
            .send()
            .await
            .unwrap();
        assert!(response.status().is_client_error());
        let reply: Value = response.json().await.unwrap();
        assert!(reply["error"].as_str().unwrap().contains("sql"), "{reply}");

        // Running needs workers, and this coordinator has none.
        let (status, reply) = ask("SELECT k FROM t").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            reply["error"].as_str().unwrap().contains("without workers"),
            "{reply}"
        );
    }

    #[test]
    fn a_full_cluster_is_unavailable_and_a_query_over_its_limits_is_refused() {
        let busy = CoordinatorError::Busy(4);
        assert_eq!(error_status(&busy), StatusCode::SERVICE_UNAVAILABLE);
        let limit = CoordinatorError::Limit("the query ran past its time limit".into());
        assert_eq!(error_status(&limit), StatusCode::BAD_REQUEST);
    }
}
