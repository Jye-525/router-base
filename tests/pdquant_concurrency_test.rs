mod common;

use axum::{
    body::Body,
    extract::{Json, State},
    http::{Request, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Router,
};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::{oneshot, Barrier};
use tower::ServiceExt;
use vllm_router_rs::config::{
    CircuitBreakerConfig, ConnectionMode, KvConnector, PolicyConfig, RetryConfig, RouterConfig,
    RoutingMode,
};
use vllm_router_rs::routers::{RouterFactory, RouterTrait};

async fn health() -> &'static str {
    "ok"
}

async fn completion(
    State(barrier): State<Arc<Barrier>>,
    Json(_payload): Json<Value>,
) -> impl IntoResponse {
    // Two router requests each dispatch one prefill and one decode leg. A
    // per-P/D-pair permit would let only two legs arrive and this barrier
    // would time out; permit-free handlers allow all four to overlap.
    barrier.wait().await;
    Json(json!({
        "id": "cmpl-pdquant-overlap",
        "object": "text_completion",
        "choices": [{
            "text": "ok",
            "index": 0,
            "logprobs": null,
            "finish_reason": "stop"
        }],
        "usage": {
            "prompt_tokens": 1,
            "completion_tokens": 1,
            "total_tokens": 2
        }
    }))
}

fn request(request_id: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/completions")
        .header("content-type", "application/json")
        .header("x-request-id", request_id)
        .body(Body::from(
            json!({
                "model": "mock-model",
                "prompt": [1],
                "max_tokens": 1,
                "stream": false
            })
            .to_string(),
        ))
        .unwrap()
}

#[tokio::test]
async fn test_pdquant_handlers_overlap_on_the_same_pd_pair() {
    let barrier = Arc::new(Barrier::new(4));
    let backend = Router::new()
        .route("/health", get(health))
        .route("/v1/models", get(health))
        .route("/v1/completions", post(completion))
        .with_state(barrier);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let backend_url = format!("http://{}", address);
    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    let backend_task = tokio::spawn(async move {
        axum::serve(listener, backend)
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });

    let config = RouterConfig {
        mode: RoutingMode::VllmPrefillDecode {
            prefill_urls: vec![(backend_url.clone(), Some(address.port()))],
            decode_urls: vec![backend_url],
            prefill_policy: None,
            decode_policy: None,
            discovery_address: None,
        },
        policy: PolicyConfig::Random,
        host: "127.0.0.1".to_string(),
        port: 0,
        max_payload_size: 1024 * 1024,
        request_timeout_secs: 5,
        worker_startup_timeout_secs: 2,
        worker_startup_check_interval_secs: 1,
        intra_node_data_parallel_size: 1,
        api_key: None,
        api_key_validation_urls: vec![],
        discovery: None,
        metrics: None,
        log_dir: None,
        log_level: None,
        request_id_headers: None,
        max_concurrent_requests: 64,
        queue_size: 0,
        queue_timeout_secs: 5,
        cors_allowed_origins: vec![],
        retry: RetryConfig::default(),
        circuit_breaker: CircuitBreakerConfig::default(),
        disable_retries: false,
        disable_circuit_breaker: false,
        health_check: vllm_router_rs::config::HealthCheckConfig::default(),
        enable_igw: false,
        rate_limit_tokens_per_second: None,
        connection_mode: ConnectionMode::Http,
        history_backend: vllm_router_rs::config::HistoryBackend::Memory,
        enable_profiling: false,
        profile_timeout_secs: 5,
        kv_connector: KvConnector::PdQuant,
    };
    let app_context = common::create_test_context(config.clone());
    let router: Arc<dyn RouterTrait> = Arc::from(
        RouterFactory::create_router(&app_context)
            .await
            .expect("PdQuant test router must initialize"),
    );
    let app = common::test_app::create_test_app(router, reqwest::Client::new(), &config);

    let responses = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(
            app.clone().oneshot(request("pdquant-overlap-1")),
            app.oneshot(request("pdquant-overlap-2")),
        )
    })
    .await
    .expect("PdQuant handlers were serialized on the same P/D pair");

    assert_eq!(responses.0.unwrap().status(), StatusCode::OK);
    assert_eq!(responses.1.unwrap().status(), StatusCode::OK);

    let _ = shutdown_tx.send(());
    backend_task.await.unwrap();
}
