//! One test per process: the opt-in trace writer has process-global state.
use axum::{body::Body, http::Request, middleware, routing::post, Router};
use http_body_util::BodyExt;
use serde_json::Value;
use tower::ServiceExt;
use vllm_router_rs::pd_trace;

#[tokio::test]
async fn pd_trace_preserves_stream_and_records_clock_exchange() {
    let directory = tempfile::tempdir().unwrap();
    std::env::set_var("PD_E2E_TRACE_DIR", directory.path());
    std::env::set_var("PD_E2E_TRACE_RUN_ID", "test-run");
    std::env::set_var("PD_E2E_TRACE_DETAIL", "timeline");

    let app = Router::new()
        .route(
            "/v1/completions",
            post(|| async {
                axum::http::Response::builder()
                    .header("x-engine-request-id", "engine-request")
                    .body(Body::from_stream(futures_util::stream::iter([
                        Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"data: token\n\n")),
                        Ok(bytes::Bytes::from_static(b"data: second\n\n")),
                        Ok(bytes::Bytes::from_static(b"data: [DONE]\n\n")),
                    ])))
                    .unwrap()
            }),
        )
        .route(
            "/failed",
            post(|| async {
                Body::from_stream(futures_util::stream::iter([
                    Ok(bytes::Bytes::from_static(b"first")),
                    Err(std::io::Error::other("stream failed")),
                ]))
            }),
        )
        .layer(middleware::from_fn(pd_trace::middleware));
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/completions")
                .header("x-request-id", "client-request")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(response
        .headers()
        .contains_key("x-pd-trace-ingress-wall-ns"));
    assert!(response.headers().contains_key("x-pd-trace-process-id"));
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        bytes.as_ref(),
        b"data: token\n\ndata: second\n\ndata: [DONE]\n\n"
    );
    let failed = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/failed")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(failed.into_body().collect().await.is_err());

    let builder = reqwest::Client::new()
        .post("http://localhost/v1/completions")
        .header("x-request-id", "engine-request")
        .header("x-client-request-id", "client-request")
        .body("{}");
    let outgoing = pd_trace::Outbound::new(&builder, Some("prefill")).unwrap();
    let dispatch = pd_trace::emit("router_dispatch", outgoing.fields.clone());
    let upstream = reqwest::Response::from(
        http::Response::builder()
            .header("x-pd-trace-ingress-wall-ns", "100")
            .header("x-pd-trace-headers-wall-ns", "200")
            .header("x-pd-trace-process-id", "upstream-process")
            .body("")
            .unwrap(),
    );
    outgoing.headers(&Ok(upstream), dispatch);
    pd_trace::shutdown();

    let path = std::fs::read_dir(directory.path())
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let text = std::fs::read_to_string(path).unwrap();
    let records: Vec<Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(records.last().unwrap()["complete"], true);
    assert!(records.iter().all(|r| r["run_id"] == "test-run"));
    assert!(records.iter().all(|r| r["trace_detail"] == "timeline"));
    let chunk = records
        .iter()
        .find(|r| r["event"] == "router_stream_chunk")
        .unwrap();
    assert_eq!(chunk["request_id"], "engine-request");
    assert_eq!(chunk["user_request_id"], "client-request");
    assert_eq!(chunk["byte_count"], b"data: token\n\n".len());
    assert_eq!(
        records
            .iter()
            .filter(|r| r["event"] == "router_stream_chunk" && r["request_id"] == "engine-request")
            .count(),
        1
    );
    assert!(records
        .iter()
        .any(|r| r["event"] == "router_stream_chunk" && r["status"] == "failed"));
    let end = records
        .iter()
        .find(|r| r["event"] == "router_stream_end" && r["request_id"] == "engine-request")
        .unwrap();
    assert_eq!(end["chunk_count"], 3);
    assert_eq!(end["byte_count"], bytes.len());
    assert!(!text.contains("data: token"));
    let headers = records
        .iter()
        .find(|r| r["event"] == "router_upstream_headers")
        .unwrap();
    assert_eq!(headers["x-pd-trace-process-id"], "upstream-process");
    assert!(headers["dependencies"][0].as_str().is_some());
    assert!(
        headers["clock"]["monotonic_before_ns"].as_u64().unwrap()
            <= headers["clock"]["monotonic_after_ns"].as_u64().unwrap()
    );
    std::env::remove_var("PD_E2E_TRACE_DIR");
    std::env::remove_var("PD_E2E_TRACE_RUN_ID");
    std::env::remove_var("PD_E2E_TRACE_DETAIL");
}
