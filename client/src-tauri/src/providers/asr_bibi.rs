// 说点啥（BiBi-Keyboard）远程识别 — 手机当识别引擎，电脑只管录音和插字。
//
// 两个接口，用户在服务配置里选哪个就用哪个：
//   · `bibi_ws`         → WS `/v1/bibi/ws`（BiBi Remote Protocol v1），边说边传，带光标上下文
//   · `bibi_transcribe` → POST `/v1/audio/transcriptions`（OpenAI 形态），录完再传
//
// 整段音频（批量接口、流式断线后的补传、设置页的识别测试）一律走 POST：手机端那条路由喂引擎时
// 带流量控制，而 WS 路由没有，把一整段录音一次灌进去可能丢音频。
//
// 协议里容易写错的几处：
//   A. 密钥可以为空（手机端允许关掉鉴权），为空时不发 Authorization 头。
//   B. WS 鉴权失败不是 HTTP 401，而是**升级成功之后**回一条 `error{code:401}` 再正常关闭。
//   C. `partial` 是全文覆盖，不是增量；`stage` 为 `post_process` 时是手机端润色中的文字。
//   D. 手机同一时间只跑一个会话（409）。所以放弃会话时要先发 `cancel`，别只断开。

use super::{diag, http_client, types::AsrProviderConfig, types::AsrResult, types::TestResult};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tauri::{AppHandle, Emitter};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite;
use tungstenite::client::IntoClientRequest;
use tungstenite::http::header::{AUTHORIZATION, USER_AGENT};
use tungstenite::http::HeaderValue;

const SCOPE: &str = "bibi/asr";
const LIVE_SCOPE: &str = "bibi/ws";
const SAMPLE_RATE: u32 = 16000;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// 手机端要先准备好识别引擎才回 ready，比建连慢
const READY_TIMEOUT: Duration = Duration::from_secs(10);
/// 含手机端润色的时间
const FINAL_TIMEOUT: Duration = Duration::from_secs(60);
/// 手机端自己的上限是 120 秒，这里略长，好拿到它的错误说明
const BATCH_TIMEOUT: Duration = Duration::from_secs(125);

const MAX_BEFORE_CHARS: usize = 500;
const MAX_AFTER_CHARS: usize = 200;
const MAX_SELECTED_CHARS: usize = 500;

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;
type WsSink = SplitSink<WsStream, tungstenite::Message>;

/// 直连手机，不走系统代理：地址基本都在局域网里，开着代理软件的电脑会把请求送到代理去。
/// WebSocket 那条本来就不看系统代理，两边要一致。
static DIRECT: once_cell::sync::Lazy<reqwest::Client> = once_cell::sync::Lazy::new(|| {
    reqwest::Client::builder()
        .user_agent(http_client::USER_AGENT)
        .no_proxy()
        .connect_timeout(CONNECT_TIMEOUT)
        .build()
        .unwrap_or_else(|_| http_client::shared().clone())
});

// ─────────────────────────── 地址与错误 ───────────────────────────

/// 用户填的地址 → `http(s)://host:port`（不带尾斜杠）。
///
/// 认这几种写法：只写 `IP:端口`、带 http/https/ws/wss 前缀、以及把 `/v1` 或完整接口路径也贴了进来。
fn normalize_base(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let (scheme, rest) = match raw.split_once("://") {
        Some((scheme, rest)) => match scheme.to_ascii_lowercase().as_str() {
            "http" | "ws" => ("http", rest),
            "https" | "wss" => ("https", rest),
            _ => return None,
        },
        None => ("http", raw),
    };
    let mut rest = rest.trim_end_matches('/');
    for suffix in [
        "/v1/bibi/ws",
        "/v1/audio/transcriptions",
        "/v1/models",
        "/v1",
        "/health",
    ] {
        if let Some(stripped) = rest.strip_suffix(suffix) {
            rest = stripped;
            break;
        }
    }
    if rest.is_empty() {
        return None;
    }
    let url = format!("{}://{}", scheme, rest);
    reqwest::Url::parse(&url).ok()?;
    Some(url)
}

fn base_url(config: &AsrProviderConfig, scope: &str) -> Result<String, String> {
    let raw = config
        .extra
        .get("baseUrl")
        .and_then(Value::as_str)
        .unwrap_or("");
    normalize_base(raw).ok_or_else(|| {
        diag::fail(
            scope,
            "base_url",
            "The BiBi-Keyboard address is missing or invalid; use the address shown on the phone"
                .to_string(),
        )
    })
}

fn ws_url(base: &str) -> String {
    // http → ws，https → wss
    format!("{}/v1/bibi/ws", base.replacen("http", "ws", 1))
}

/// 手机端的错误码 → 前端认识的错误码。
fn fail_server(scope: &str, stage: &str, code: i64, message: &str) -> String {
    let message = diag::truncate(message, 300);
    let (kind, text) = match code {
        401 => (
            "provider_bad_key",
            format!("The phone rejected the access token (401): {}", message),
        ),
        408 | 504 => (
            "provider_timeout",
            format!("The phone timed out ({}): {}", code, message),
        ),
        409 => (
            "connect_failed",
            format!(
                "BiBi-Keyboard is busy with another recognition session (409): {}",
                message
            ),
        ),
        _ => (
            "connect_failed",
            format!("BiBi-Keyboard reported an error ({}): {}", code, message),
        ),
    };
    diag::fail_code(scope, stage, kind, text)
}

fn fail_http(scope: &str, stage: &str, status: u16, body: &str) -> String {
    let message = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|v| {
            v.pointer("/error/message")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .unwrap_or_else(|| body.to_string());
    fail_server(scope, stage, i64::from(status), &message)
}

// ─────────────────────────── 流式：消息 ───────────────────────────

fn take_last(text: &str, max: usize) -> String {
    let skip = text.chars().count().saturating_sub(max);
    text.chars().skip(skip).collect()
}

/// `extra.context` → 协议里的 context。空字段不发，全空时返回 None。
fn build_context(extra: &Value) -> Option<Value> {
    let field = |path: &str| extra.pointer(path).and_then(Value::as_str).unwrap_or("");
    let mut app = serde_json::Map::new();
    for key in ["id", "name"] {
        let value = field(&format!("/context/app/{}", key)).trim();
        if !value.is_empty() {
            app.insert(key.to_string(), json!(value));
        }
    }
    let mut text = serde_json::Map::new();
    for (key, value) in [
        (
            "before",
            take_last(field("/context/text/before"), MAX_BEFORE_CHARS),
        ),
        (
            "after",
            field("/context/text/after")
                .chars()
                .take(MAX_AFTER_CHARS)
                .collect(),
        ),
        (
            "selected",
            field("/context/text/selected")
                .chars()
                .take(MAX_SELECTED_CHARS)
                .collect(),
        ),
    ] {
        if !value.is_empty() {
            text.insert(key.to_string(), json!(value));
        }
    }
    let mut context = serde_json::Map::new();
    if !app.is_empty() {
        context.insert("app".to_string(), Value::Object(app));
    }
    if !text.is_empty() {
        context.insert("text".to_string(), Value::Object(text));
    }
    (!context.is_empty()).then_some(Value::Object(context))
}

fn build_start(extra: &Value) -> Value {
    // 只有明确要求 none 才关掉润色，其余都交给手机端自己的设置
    let post_process = match extra.get("postProcess").and_then(Value::as_str) {
        Some("none") => "none",
        _ => "server_default",
    };
    let mut start = json!({
        "type": "start",
        "version": 1,
        "sampleRate": SAMPLE_RATE,
        "channels": 1,
        "format": "pcm_s16le",
        "client": {
            "name": "sayit",
            "version": env!("CARGO_PKG_VERSION"),
            "platform": std::env::consts::OS,
        },
        "options": { "postProcess": post_process },
    });
    if let Some(context) = build_context(extra) {
        start["context"] = context;
    }
    start
}

/// 日志用：只有字数，没有正文（diag.rs 的约束 1）。
fn describe_start(start: &Value) -> String {
    let len = |key: &str| {
        start
            .pointer(&format!("/context/text/{}", key))
            .and_then(Value::as_str)
            .map_or(0, |s| s.chars().count())
    };
    format!(
        "post_process={} app={} before={} after={} selected={}",
        start
            .pointer("/options/postProcess")
            .and_then(Value::as_str)
            .unwrap_or("?"),
        start
            .pointer("/context/app/id")
            .and_then(Value::as_str)
            .unwrap_or("none"),
        len("before"),
        len("after"),
        len("selected"),
    )
}

#[derive(Debug, PartialEq)]
enum Event {
    Ready {
        vendor: String,
        capabilities: String,
        post_process: String,
    },
    Partial(String),
    Final {
        text: String,
        polished: bool,
        duration_ms: i64,
    },
    Error {
        code: i64,
        message: String,
    },
    /// state / amplitude / 以后新增的类型
    Other,
}

fn parse_event(raw: &str) -> Event {
    let Ok(ev) = serde_json::from_str::<Value>(raw) else {
        return Event::Other;
    };
    let text = |key: &str| {
        ev.get(key)
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string()
    };
    match ev.get("type").and_then(Value::as_str).unwrap_or("") {
        "ready" => Event::Ready {
            vendor: text("vendor"),
            capabilities: join_strings(ev.get("capabilities")),
            post_process: ev
                .pointer("/effectiveOptions/postProcess")
                .and_then(Value::as_str)
                .unwrap_or("?")
                .to_string(),
        },
        "partial" => Event::Partial(text("text")),
        "final" => Event::Final {
            text: text("text").trim().to_string(),
            polished: ev.get("polished").and_then(Value::as_bool).unwrap_or(false),
            duration_ms: ev.get("durationMs").and_then(Value::as_i64).unwrap_or(0),
        },
        "error" => Event::Error {
            code: ev.get("code").and_then(Value::as_i64).unwrap_or(0),
            message: text("message"),
        },
        _ => Event::Other,
    }
}

fn join_strings(value: Option<&Value>) -> String {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(",")
        })
        .unwrap_or_default()
}

// ─────────────────────────── 流式：会话 ───────────────────────────

static SINK: once_cell::sync::Lazy<Arc<Mutex<Option<WsSink>>>> =
    once_cell::sync::Lazy::new(|| Arc::new(Mutex::new(None)));
static READER: once_cell::sync::Lazy<Arc<Mutex<Option<JoinHandle<()>>>>> =
    once_cell::sync::Lazy::new(|| Arc::new(Mutex::new(None)));
/// 会话的结局。None = 还没结束。
static OUTCOME: once_cell::sync::Lazy<Arc<Mutex<Option<Result<String, String>>>>> =
    once_cell::sync::Lazy::new(|| Arc::new(Mutex::new(None)));
static ACTIVE: AtomicBool = AtomicBool::new(false);

async fn connect(config: &AsrProviderConfig) -> Result<WsStream, String> {
    let url = ws_url(&base_url(config, LIVE_SCOPE)?);
    let mut request = url.as_str().into_client_request().map_err(|e| {
        diag::fail(
            LIVE_SCOPE,
            "build_request",
            format!("Failed to build request: {}", e),
        )
    })?;
    request.headers_mut().insert(
        USER_AGENT,
        HeaderValue::from_static(http_client::USER_AGENT),
    );
    let key = config.api_key.trim();
    if !key.is_empty() {
        let value = HeaderValue::from_str(&format!("Bearer {}", key)).map_err(|e| {
            diag::fail_code(
                LIVE_SCOPE,
                "authorization_header",
                "provider_bad_key",
                format!("Invalid Authorization header: {}", e),
            )
        })?;
        request.headers_mut().insert(AUTHORIZATION, value);
    }
    match tokio::time::timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async(request)).await {
        Ok(Ok((ws, _))) => Ok(ws),
        Ok(Err(tungstenite::Error::Http(resp))) => Err(fail_server(
            LIVE_SCOPE,
            "handshake",
            i64::from(resp.status().as_u16()),
            "WebSocket handshake rejected",
        )),
        Ok(Err(e)) => Err(diag::fail(
            LIVE_SCOPE,
            "connect",
            format!("WebSocket connection failed: {}", e),
        )),
        Err(_) => Err(diag::fail_code(
            LIVE_SCOPE,
            "connect",
            "provider_timeout",
            "Timed out connecting to the phone; check that remote recognition is running"
                .to_string(),
        )),
    }
}

async fn wait_ready(ws: &mut WsStream) -> Result<(), String> {
    while let Some(msg) = ws.next().await {
        let msg = msg.map_err(|e| {
            diag::fail(
                LIVE_SCOPE,
                "recv",
                format!("Connection failed before the session was ready: {}", e),
            )
        })?;
        match msg {
            tungstenite::Message::Text(raw) => match parse_event(raw.as_str()) {
                Event::Ready {
                    vendor,
                    capabilities,
                    post_process,
                } => {
                    diag::log(
                        LIVE_SCOPE,
                        "ready",
                        &format!(
                            "vendor={} post_process={} capabilities={}",
                            vendor, post_process, capabilities
                        ),
                    );
                    return Ok(());
                }
                Event::Error { code, message } => {
                    return Err(fail_server(LIVE_SCOPE, "start_rejected", code, &message));
                }
                _ => {}
            },
            tungstenite::Message::Close(_) => break,
            _ => {}
        }
    }
    Err(diag::fail(
        LIVE_SCOPE,
        "closed_before_ready",
        "The phone closed the connection before the session was ready".to_string(),
    ))
}

async fn open_session(config: &AsrProviderConfig) -> Result<WsStream, String> {
    let mut ws = connect(config).await?;
    let start = build_start(&config.extra);
    diag::log(LIVE_SCOPE, "start", &describe_start(&start));
    ws.send(tungstenite::Message::Text(start.to_string().into()))
        .await
        .map_err(|e| {
            diag::fail(
                LIVE_SCOPE,
                "send_request",
                format!("Failed to send start: {}", e),
            )
        })?;
    let ready = match tokio::time::timeout(READY_TIMEOUT, wait_ready(&mut ws)).await {
        Ok(result) => result,
        Err(_) => Err(diag::fail_code(
            LIVE_SCOPE,
            "ready",
            "provider_timeout",
            "Timed out waiting for the phone to start recognition".to_string(),
        )),
    };
    if let Err(e) = ready {
        // 手机可能已经占住了会话，明确取消，免得紧接着的补传撞上 409
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            let _ = ws.send(control("cancel")).await;
            let _ = ws.close(None).await;
        })
        .await;
        return Err(e);
    }
    Ok(ws)
}

fn control(kind: &str) -> tungstenite::Message {
    tungstenite::Message::Text(json!({ "type": kind }).to_string().into())
}

#[tauri::command]
pub async fn bibi_ws_open(
    app: AppHandle,
    config: AsrProviderConfig,
    realtime: Option<bool>,
) -> Result<(), String> {
    cleanup().await;
    let (sink, stream) = open_session(&config).await?.split();
    *SINK.lock().await = Some(sink);
    *READER.lock().await = Some(tokio::spawn(run_reader(
        stream,
        app,
        realtime.unwrap_or(false),
    )));
    ACTIVE.store(true, Ordering::SeqCst);
    Ok(())
}

async fn run_reader(mut stream: SplitStream<WsStream>, app: AppHandle, realtime: bool) {
    let mut partials = 0usize;
    let mut reason = "no reason given".to_string();
    let mut outcome = None;
    while let Some(msg) = stream.next().await {
        let raw = match msg {
            Ok(tungstenite::Message::Text(raw)) => raw,
            Ok(tungstenite::Message::Close(frame)) => {
                if let Some(frame) = frame {
                    reason = frame.reason.to_string();
                }
                break;
            }
            Ok(_) => continue,
            Err(e) => {
                reason = e.to_string();
                break;
            }
        };
        match parse_event(raw.as_str()) {
            Event::Partial(text) => {
                partials += 1;
                if realtime {
                    let _ = app.emit(
                        "asr-partial",
                        json!({ "text": text, "provider": "bibi_ws" }),
                    );
                }
            }
            Event::Final {
                text,
                polished,
                duration_ms,
            } => {
                diag::log(
                    LIVE_SCOPE,
                    "final",
                    &format!(
                        "chars={} polished={} duration_ms={} partials={}",
                        text.chars().count(),
                        polished,
                        duration_ms,
                        partials
                    ),
                );
                outcome = Some(Ok(text));
                break;
            }
            Event::Error { code, message } => {
                outcome = Some(Err(fail_server(LIVE_SCOPE, "server_error", code, &message)));
                break;
            }
            _ => {}
        }
    }
    // 没等到 final 就断了必须算失败，不能当成「没说话」
    let outcome = outcome.unwrap_or_else(|| {
        Err(diag::fail(
            LIVE_SCOPE,
            "recv",
            format!(
                "Connection closed before the final result: {}",
                diag::truncate(&reason, 200)
            ),
        ))
    });
    *OUTCOME.lock().await = Some(outcome);
}

async fn cleanup() {
    ACTIVE.store(false, Ordering::SeqCst);
    let finished = OUTCOME.lock().await.is_some();
    if let Some(mut sink) = SINK.lock().await.take() {
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            if !finished {
                diag::log(LIVE_SCOPE, "cancel", "");
                let _ = sink.send(control("cancel")).await;
            }
            let _ = sink.close().await;
        })
        .await;
    }
    if let Some(handle) = READER.lock().await.take() {
        handle.abort();
        // 等它真的停下，否则它可能在下面清空之后又写进一个旧结局
        let _ = handle.await;
    }
    *OUTCOME.lock().await = None;
}

async fn send_message(message: tungstenite::Message, stage: &str) -> Result<(), String> {
    let mut sink = SINK.lock().await;
    let sink = sink
        .as_mut()
        .filter(|_| ACTIVE.load(Ordering::SeqCst))
        .ok_or_else(|| diag::fail(LIVE_SCOPE, stage, "Session is not open".to_string()))?;
    sink.send(message)
        .await
        .map_err(|e| diag::fail(LIVE_SCOPE, stage, format!("Failed to send: {}", e)))
}

#[tauri::command]
pub async fn bibi_ws_send(pcm_b64: String) -> Result<(), String> {
    // 会话已经有结局（手机端报错或断开）就不再发，原因由 finish 报
    if OUTCOME.lock().await.is_some() {
        return Ok(());
    }
    let pcm = decode_pcm(&pcm_b64, LIVE_SCOPE)?;
    send_message(tungstenite::Message::Binary(pcm.into()), "send_audio").await
}

#[tauri::command]
pub async fn bibi_ws_finish() -> Result<String, String> {
    if OUTCOME.lock().await.is_none() {
        send_message(control("stop"), "send_stop").await?;
    }
    let started = Instant::now();
    while started.elapsed() < FINAL_TIMEOUT {
        let outcome = OUTCOME.lock().await.clone();
        if let Some(outcome) = outcome {
            cleanup().await;
            if let Ok(text) = &outcome {
                if text.is_empty() {
                    diag::empty_result(LIVE_SCOPE, "The phone returned an empty final result");
                }
            }
            return outcome;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    cleanup().await;
    Err(diag::fail_code(
        LIVE_SCOPE,
        "final",
        "provider_timeout",
        "Timed out waiting for the final result from the phone".to_string(),
    ))
}

#[tauri::command]
pub async fn bibi_ws_close() -> Result<(), String> {
    cleanup().await;
    Ok(())
}

// ─────────────────────────── 批量 ───────────────────────────

fn decode_pcm(b64: &str, scope: &str) -> Result<Vec<u8>, String> {
    base64::Engine::decode(&base64::engine::general_purpose::STANDARD, b64).map_err(|e| {
        diag::fail(
            scope,
            "decode_b64",
            format!("Failed to decode audio: {}", e),
        )
    })
}

/// 16-bit 单声道 PCM 加上 WAV 头。
fn pcm_to_wav(pcm: &[u8], sample_rate: u32) -> Vec<u8> {
    let len = pcm.len() as u32;
    let mut wav = Vec::with_capacity(44 + pcm.len());
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&(36 + len).to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16u32.to_le_bytes());
    wav.extend_from_slice(&1u16.to_le_bytes()); // PCM
    wav.extend_from_slice(&1u16.to_le_bytes()); // 单声道
    wav.extend_from_slice(&sample_rate.to_le_bytes());
    wav.extend_from_slice(&(sample_rate * 2).to_le_bytes());
    wav.extend_from_slice(&2u16.to_le_bytes());
    wav.extend_from_slice(&16u16.to_le_bytes());
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&len.to_le_bytes());
    wav.extend_from_slice(pcm);
    wav
}

fn with_auth(
    request: reqwest::RequestBuilder,
    config: &AsrProviderConfig,
) -> reqwest::RequestBuilder {
    let key = config.api_key.trim();
    if key.is_empty() {
        request
    } else {
        request.bearer_auth(key)
    }
}

pub async fn transcribe(
    audio_pcm_b64: &str,
    sample_rate: u32,
    config: &AsrProviderConfig,
) -> Result<AsrResult, String> {
    let base = base_url(config, SCOPE)?;
    let pcm = decode_pcm(audio_pcm_b64, SCOPE)?;
    if pcm.is_empty() {
        diag::empty_result(SCOPE, "Input audio was empty; request was skipped");
        return Ok(AsrResult {
            text: String::new(),
            elapsed_ms: 0,
        });
    }
    diag::log(
        SCOPE,
        "start",
        &format!(
            "provider={} audio_sec={:.1}",
            config.provider,
            pcm.len() as f64 / (f64::from(sample_rate.max(1)) * 2.0)
        ),
    );
    let file = reqwest::multipart::Part::bytes(pcm_to_wav(&pcm, sample_rate))
        .file_name("audio.wav")
        .mime_str("audio/wav")
        .map_err(|e| {
            diag::fail(
                SCOPE,
                "build_form",
                format!("Failed to build the audio part: {}", e),
            )
        })?;
    let form = reqwest::multipart::Form::new()
        .part("file", file)
        .text("model", "bibi-default")
        .text("response_format", "json");

    let start = Instant::now();
    let request = DIRECT
        .post(format!("{}/v1/audio/transcriptions", base))
        .multipart(form);
    let resp = with_auth(request, config)
        .timeout(BATCH_TIMEOUT)
        .send()
        .await
        .map_err(|e| fail_request(SCOPE, e))?;
    let status = resp.status();
    let body = resp.text().await.map_err(|e| {
        diag::fail(
            SCOPE,
            "read_body",
            format!("Failed to read response: {}", e),
        )
    })?;
    if !status.is_success() {
        return Err(fail_http(SCOPE, "http_status", status.as_u16(), &body));
    }
    let data: Value = serde_json::from_str(&body).map_err(|e| {
        diag::fail(
            SCOPE,
            "parse_json",
            format!("Failed to parse response: {}", e),
        )
    })?;
    let text = data
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let elapsed_ms = start.elapsed().as_millis() as u64;
    if text.is_empty() {
        diag::empty_result(SCOPE, &diag::describe_json(&body));
    } else {
        diag::ok(SCOPE, elapsed_ms, text.chars().count());
    }
    Ok(AsrResult { text, elapsed_ms })
}

fn fail_request(scope: &str, e: reqwest::Error) -> String {
    let code = if e.is_timeout() {
        "provider_timeout"
    } else {
        "provider_unreachable"
    };
    diag::fail_code(
        scope,
        "http_send",
        code,
        format!("Request to the phone failed: {}", e),
    )
}

// ─────────────────────────── 连通性测试 ───────────────────────────

/// `/health` 不校验密钥，只说明服务在不在；`/v1/models` 才验证密钥。两个都不占用识别会话。
async fn check(config: &AsrProviderConfig) -> Result<String, String> {
    let scope = "bibi/test";
    let base = base_url(config, scope)?;
    let get = |path: &str| {
        with_auth(DIRECT.get(format!("{}{}", base, path)), config)
            .timeout(CONNECT_TIMEOUT)
            .send()
    };
    let resp = get("/health").await.map_err(|e| fail_request(scope, e))?;
    let status = resp.status().as_u16();
    let body = resp.text().await.unwrap_or_default();
    if status != 200 {
        return Err(fail_http(scope, "health", status, &body));
    }
    let health: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
    let protocol = health.get("protocolVersion").and_then(Value::as_i64);
    if protocol != Some(1) {
        return Err(diag::fail(
            scope,
            "protocol",
            "This address is not a compatible BiBi-Keyboard remote recognition service".to_string(),
        ));
    }
    let resp = get("/v1/models")
        .await
        .map_err(|e| fail_request(scope, e))?;
    let status = resp.status().as_u16();
    if status != 200 {
        let body = resp.text().await.unwrap_or_default();
        return Err(fail_http(scope, "models", status, &body));
    }
    let detail = format!(
        "version={} busy={} capabilities={}",
        health.get("version").and_then(Value::as_str).unwrap_or("?"),
        health.get("busy").and_then(Value::as_bool).unwrap_or(false),
        join_strings(health.get("capabilities")),
    );
    diag::log(scope, "ok", &detail);
    Ok(detail)
}

pub async fn test_connection(config: &AsrProviderConfig) -> TestResult {
    let start = Instant::now();
    let result = check(config).await;
    let elapsed_ms = start.elapsed().as_millis() as u64;
    match result {
        Ok(detail) => TestResult {
            ok: true,
            message: format!("Connection successful ({}ms)", elapsed_ms),
            elapsed_ms,
            detail,
        },
        Err(message) => TestResult {
            ok: false,
            message,
            elapsed_ms,
            detail: String::new(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_the_address_forms_people_paste() {
        let expected = Some("http://192.168.1.5:16482".to_string());
        for raw in [
            "192.168.1.5:16482",
            " http://192.168.1.5:16482/ ",
            "http://192.168.1.5:16482/v1",
            "http://192.168.1.5:16482/v1/audio/transcriptions",
            "ws://192.168.1.5:16482/v1/bibi/ws",
        ] {
            assert_eq!(normalize_base(raw), expected, "{}", raw);
        }
        assert_eq!(
            normalize_base("https://phone.example/"),
            Some("https://phone.example".to_string())
        );
        for raw in ["", "   ", "http://", "ftp://192.168.1.5"] {
            assert_eq!(normalize_base(raw), None, "{}", raw);
        }
    }

    #[test]
    fn ws_url_keeps_the_security_of_the_base() {
        assert_eq!(
            ws_url("http://192.168.1.5:16482"),
            "ws://192.168.1.5:16482/v1/bibi/ws"
        );
        assert_eq!(
            ws_url("https://phone.example"),
            "wss://phone.example/v1/bibi/ws"
        );
    }

    #[test]
    fn start_defaults_to_the_phone_settings_without_context() {
        let start = build_start(&Value::Null);
        assert_eq!(start["type"], "start");
        assert_eq!(start["version"], 1);
        assert_eq!(start["sampleRate"], 16000);
        assert_eq!(start["channels"], 1);
        assert_eq!(start["format"], "pcm_s16le");
        assert_eq!(start["options"]["postProcess"], "server_default");
        assert!(start.get("context").is_none());
        assert_eq!(
            build_start(&json!({ "postProcess": "none" }))["options"]["postProcess"],
            "none"
        );
    }

    /// 超长时：上文留靠近光标的结尾，下文和选区留开头。中文不能切坏。
    #[test]
    fn context_is_trimmed_to_the_protocol_limits() {
        let start = build_start(&json!({ "context": {
            "app": { "id": "com.tencent.xinWeChat", "name": "" },
            "text": {
                "before": format!("头{}", "前".repeat(500)),
                "after": format!("{}尾", "后".repeat(200)),
                "selected": format!("{}尾", "选".repeat(500)),
            },
        }}));
        assert_eq!(
            start["context"]["app"],
            json!({ "id": "com.tencent.xinWeChat" })
        );
        let text = &start["context"]["text"];
        assert_eq!(text["before"].as_str().unwrap(), "前".repeat(500));
        assert_eq!(text["after"].as_str().unwrap(), "后".repeat(200));
        assert_eq!(text["selected"].as_str().unwrap(), "选".repeat(500));
    }

    #[test]
    fn the_start_log_never_contains_editor_text() {
        let start = build_start(
            &json!({ "context": { "text": { "before": "银行卡密码", "selected": "一二三" } } }),
        );
        let line = describe_start(&start);
        assert!(
            !line.contains("银行卡") && !line.contains("一二三"),
            "{}",
            line
        );
        assert!(
            line.contains("before=5") && line.contains("selected=3"),
            "{}",
            line
        );
    }

    #[test]
    fn parses_server_events() {
        assert_eq!(
            parse_event(
                r#"{"type":"ready","sessionId":"sess_1","vendor":"volc","capabilities":["post_process_control","context_text"],"effectiveOptions":{"postProcess":"full"}}"#
            ),
            Event::Ready {
                vendor: "volc".into(),
                capabilities: "post_process_control,context_text".into(),
                post_process: "full".into(),
            }
        );
        assert_eq!(
            parse_event(r#"{"type":"partial","text":"你好","stage":"asr"}"#),
            Event::Partial("你好".into())
        );
        assert_eq!(
            parse_event(
                r#"{"type":"final","text":"你好。","rawText":"你好","polished":true,"durationMs":1200}"#
            ),
            Event::Final {
                text: "你好。".into(),
                polished: true,
                duration_ms: 1200
            }
        );
        assert_eq!(
            parse_event(r#"{"type":"error","code":409,"message":"busy"}"#),
            Event::Error {
                code: 409,
                message: "busy".into()
            }
        );
        assert_eq!(
            parse_event(r#"{"type":"amplitude","value":0.5}"#),
            Event::Other
        );
        assert_eq!(parse_event("not json"), Event::Other);
    }

    #[test]
    fn wraps_pcm_in_a_wav_header() {
        let wav = pcm_to_wav(&[1, 2, 3, 4], 16000);
        assert_eq!(wav.len(), 48);
        assert_eq!(&wav[0..4], b"RIFF");
        assert_eq!(&wav[40..44], &4u32.to_le_bytes());
        assert_eq!(&wav[44..], &[1, 2, 3, 4]);
    }
}
