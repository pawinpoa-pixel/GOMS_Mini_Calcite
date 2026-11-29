//! The coordinator's HTTP API.
//!
//! `POST /query` with `{"sql": "..."}` answers with the result as an Arrow IPC stream, and
//! an `x-stages` header saying how many tasks each stage ran. For `EXPLAIN ...` it answers
//! with the distributed plan as text.

use std::sync::Arc;

use axum::Router;
use axum::extract::{Json, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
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

pub fn router(coordinator: Arc<Coordinator>) -> Router {
    Router::new()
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
