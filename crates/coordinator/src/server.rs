//! The coordinator's HTTP API.
//!
//! `POST /query` with `{"sql": "..."}` answers with the result as an Arrow IPC stream, and
//! an `x-stages` header saying how many tasks each stage ran. For `EXPLAIN ...` it answers
//! with the distributed plan as text.
//!
//! `GET /` serves the web frontend from the repository's `frontend/` folder, and
//! `GET /style.css` its stylesheet. Both are compiled into the binary, so the coordinator
//! needs no files at run time.

use std::sync::Arc;

use axum::Router;
use axum::extract::{Json, State};
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use common::task::ARROW_STREAM;
use serde::{Deserialize, Serialize};

use crate::error::CoordinatorError;
use crate::schedule::{Coordinator, QueryResult};

/// The response header that lists how many tasks each stage ran.
pub const STAGES_HEADER: &str = "x-stages";

#[derive(Debug, Serialize, Deserialize)]
pub struct QueryRequest {
    pub sql: String,
}

/// The frontend's start page and its stylesheet.
const INDEX_HTML: &str = include_str!("../../../frontend/index.html");
const STYLE_CSS: &str = include_str!("../../../frontend/style.css");

pub fn router(coordinator: Arc<Coordinator>) -> Router {
    Router::new()
        .route("/", get(|| async { Html(INDEX_HTML) }))
        .route(
            "/style.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    STYLE_CSS,
                )
            }),
        )
        .route("/query", post(query))
        .route("/health", get(|| async { "ok" }))
        .with_state(coordinator)
}

async fn query(
    State(coordinator): State<Arc<Coordinator>>,
    Json(request): Json<QueryRequest>,
) -> Response {
    match coordinator.query(&request.sql).await {
        Ok(QueryResult::Rows(output)) => {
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
        Ok(QueryResult::Explain(text)) => text.into_response(),
        Err(e) => {
            let status = match e {
                CoordinatorError::Sql(_) | CoordinatorError::Unsupported(_) => {
                    StatusCode::BAD_REQUEST
                }
                _ => StatusCode::INTERNAL_SERVER_ERROR,
            };
            (status, e.to_string()).into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use adapters::Catalog;

    use super::*;

    #[tokio::test]
    async fn serves_the_frontend_files() {
        let coordinator = Arc::new(Coordinator::new(Catalog::new(), vec![]));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router(coordinator)).await.unwrap() });

        for (path, content_type, body) in [
            ("/", "text/html", INDEX_HTML),
            ("/style.css", "text/css", STYLE_CSS),
        ] {
            let response = reqwest::get(format!("{base}{path}")).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            let served = response.headers()[header::CONTENT_TYPE].to_str().unwrap();
            assert!(served.starts_with(content_type), "{path}: {served}");
            assert_eq!(response.text().await.unwrap(), body, "{path}");
        }
    }
}
