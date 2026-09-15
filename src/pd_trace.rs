//! Opt-in PD E2E milestones. Bounded, asynchronous JSONL output; no payloads.
use axum::{body::Body, extract::Request, middleware::Next, response::Response};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::io::{BufWriter, Write};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    mpsc, Mutex, OnceLock,
};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct Writer {
    sender: Mutex<Option<mpsc::SyncSender<Value>>>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    common: Value,
    origin: Instant,
    sequence: AtomicU64,
    full_detail: bool,
}
static WRITER: OnceLock<Option<Writer>> = OnceLock::new();
static DROPPED: AtomicU64 = AtomicU64::new(0);

pub fn enabled() -> bool {
    std::env::var_os("PD_E2E_TRACE_DIR").is_some()
}

pub fn wall_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_nanos() as u64
}

fn writer() -> Option<&'static Writer> {
    if !enabled() {
        return None;
    }
    WRITER
        .get_or_init(|| {
            let directory = std::env::var_os("PD_E2E_TRACE_DIR")?;
            let run_id = std::env::var("PD_E2E_TRACE_RUN_ID")
                .expect("PD_E2E_TRACE_RUN_ID is required for tracing");
            assert!(!run_id.is_empty(), "PD_E2E_TRACE_RUN_ID must not be empty");
            let detail = std::env::var("PD_E2E_TRACE_DETAIL").unwrap_or_else(|_| "timeline".into());
            assert!(
                matches!(detail.as_str(), "timeline" | "full"),
                "PD_E2E_TRACE_DETAIL must be timeline or full"
            );
            let process_id = uuid::Uuid::new_v4().simple().to_string();
            let host = std::fs::read_to_string("/proc/sys/kernel/hostname")
                .unwrap_or_else(|_| "unknown-host".into())
                .trim()
                .to_owned();
            let common = json!({"schema_version":1,"run_id":run_id,
            "process_id":process_id,"pid":std::process::id(),"host":host,"role":"router",
            "trace_detail":detail});
            std::fs::create_dir_all(&directory).expect("create PD trace directory");
            let path = std::path::PathBuf::from(directory).join(format!(
                "{}-{}-{}.jsonl",
                host,
                std::process::id(),
                process_id
            ));
            let file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .expect("open PD router trace");
            let (sender, receiver) = mpsc::sync_channel::<Value>(65536);
            let footer = common.clone();
            let thread = std::thread::spawn(move || {
                let mut file = BufWriter::new(file);
                loop {
                    match receiver.recv_timeout(Duration::from_millis(200)) {
                        Ok(record) => {
                            serde_json::to_writer(&mut file, &record).expect("write PD trace");
                            writeln!(file).expect("write PD trace newline");
                        }
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            file.flush().expect("flush PD trace");
                        }
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
                let mut end = footer;
                end["event"] = json!("trace_end");
                end["dropped_records"] = json!(DROPPED.load(Ordering::Relaxed));
                end["complete"] = json!(DROPPED.load(Ordering::Relaxed) == 0);
                serde_json::to_writer(&mut file, &end).expect("write PD trace footer");
                writeln!(file).expect("write PD trace newline");
                file.flush().expect("flush PD trace");
            });
            Some(Writer {
                sender: Mutex::new(Some(sender)),
                thread: Mutex::new(Some(thread)),
                common,
                origin: Instant::now(),
                sequence: AtomicU64::new(0),
                full_detail: detail == "full",
            })
        })
        .as_ref()
}

pub fn emit(event: &str, fields: Value) -> Option<String> {
    let writer = writer()?;
    let mut record = writer.common.clone();
    let id = format!(
        "{}:{}",
        record["process_id"].as_str().unwrap(),
        writer.sequence.fetch_add(1, Ordering::Relaxed)
    );
    let before = writer.origin.elapsed().as_nanos() as u64;
    let wall = wall_ns();
    let after = writer.origin.elapsed().as_nanos() as u64;
    record["event"] = json!(event);
    record["event_id"] = json!(id);
    record["monotonic_ns"] = json!(after);
    record["clock"] =
        json!({"monotonic_before_ns":before,"wall_ns":wall,"monotonic_after_ns":after});
    if let Some(fields) = fields.as_object() {
        for (key, value) in fields {
            record[key] = value.clone();
        }
    }
    let guard = writer.sender.lock().unwrap();
    if let Some(sender) = guard.as_ref() {
        if sender.try_send(record).is_err() {
            DROPPED.fetch_add(1, Ordering::Relaxed);
        }
    }
    Some(id)
}

pub fn shutdown() {
    if let Some(Some(writer)) = WRITER.get() {
        writer.sender.lock().unwrap().take();
        if let Some(thread) = writer.thread.lock().unwrap().take() {
            thread.join().expect("PD trace writer failed");
        }
    }
}

pub async fn middleware(request: Request, next: Next) -> Response {
    if !enabled() {
        return next.run(request).await;
    }
    let user_id = request
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let ingress_wall = wall_ns();
    let ingress = emit(
        "router_ingress",
        json!({"user_request_id":user_id,"path":request.uri().path()}),
    );
    let response = next.run(request).await;
    let (mut parts, body) = response.into_parts();
    let engine_id = parts
        .headers
        .get("x-engine-request-id")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let response_wall = wall_ns();
    emit(
        "router_headers",
        json!({"user_request_id":user_id,"request_id":engine_id,
        "dependencies":[ingress],"status":parts.status.as_u16()}),
    );
    parts.headers.insert(
        "x-pd-trace-ingress-wall-ns",
        ingress_wall.to_string().parse().unwrap(),
    );
    parts.headers.insert(
        "x-pd-trace-headers-wall-ns",
        response_wall.to_string().parse().unwrap(),
    );
    let process_id = writer().unwrap().common["process_id"].as_str().unwrap();
    parts
        .headers
        .insert("x-pd-trace-process-id", process_id.parse().unwrap());
    let full_detail = writer().unwrap().full_detail;
    // Observe the first chunk and completion without serializing every chunk.
    // Errors are always recorded; the response bytes and polling remain intact.
    let stream = futures_util::stream::unfold(
        (
            body.into_data_stream(),
            user_id,
            engine_id,
            0_u64,
            0_u64,
            false,
        ),
        move |(mut stream, user_id, engine_id, count, bytes, failed)| async move {
            match stream.next().await {
                Some(chunk) => {
                    let size = chunk.as_ref().map(|c| c.len()).unwrap_or(0) as u64;
                    let failed = failed || chunk.is_err();
                    if full_detail || count == 0 || chunk.is_err() {
                        emit(
                            "router_stream_chunk",
                            json!({"user_request_id":user_id,"request_id":engine_id,
                            "first":count == 0,"byte_count":size,
                            "status":if chunk.is_ok() {"ok"} else {"failed"}}),
                        );
                    }
                    Some((
                        chunk,
                        (stream, user_id, engine_id, count + 1, bytes + size, failed),
                    ))
                }
                None => {
                    emit(
                        "router_stream_end",
                        json!({"user_request_id":user_id,"request_id":engine_id,
                        "chunk_count":count,"byte_count":bytes,
                        "status":if failed {"failed"} else {"ok"}}),
                    );
                    None
                }
            }
        },
    );
    Response::from_parts(parts, Body::from_stream(stream))
}

pub struct Outbound {
    pub fields: Value,
}

impl Outbound {
    pub fn new(builder: &reqwest::RequestBuilder, phase: Option<&str>) -> Option<Self> {
        if !enabled() {
            return None;
        }
        let request = builder.try_clone()?.build().ok()?;
        let header = |key| {
            request
                .headers()
                .get(key)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
        };
        Some(Self {
            fields: json!({"request_id":header("x-request-id"),
            "user_request_id":header("x-client-request-id"),"phase":phase,
            "peer":request.url().host_str()}),
        })
    }

    pub fn headers(
        &self,
        response: &Result<reqwest::Response, reqwest::Error>,
        dispatch: Option<String>,
    ) {
        let mut fields = self.fields.clone();
        fields["dependencies"] = json!([dispatch]);
        fields["status"] = json!(if response.is_ok() { "ok" } else { "failed" });
        if let Ok(response) = response {
            for key in [
                "x-pd-trace-ingress-wall-ns",
                "x-pd-trace-headers-wall-ns",
                "x-pd-trace-process-id",
            ] {
                fields[key] = json!(response.headers().get(key).and_then(|v| v.to_str().ok()));
            }
        }
        emit("router_upstream_headers", fields);
    }
}
