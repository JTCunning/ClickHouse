use std::ffi::c_void;
use std::io::Read as _;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use bytes::{BufMut as _, Bytes, BytesMut};
use flate2::read::{GzDecoder, ZlibDecoder};
use h2::server::SendResponse;
use h2::{RecvStream, SendStream};
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode};
use prost::Message as _;
use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio_rustls::TlsAcceptor;

use crate::otap_decode::{BatchArrowRecords, BatchStatus, OtapStreamDecoder};
use crate::{ChOtapCallbacks, ChOtapDecodedPayload, ChOtapHeader};

const OTAP_METRICS_PATH: &str =
    "/opentelemetry.proto.experimental.arrow.v1.ArrowMetricsService/ArrowMetrics";
const MAX_IN_FLIGHT_BATCHES: usize = 64;

#[derive(Clone, Copy)]
enum GrpcEncoding {
    Identity,
    Gzip,
    Deflate,
    Zstd,
}

impl GrpcEncoding {
    fn parse(s: &str) -> Result<Self, String> {
        let lower = s.trim().to_ascii_lowercase();
        if lower.is_empty() || lower == "identity" {
            Ok(Self::Identity)
        } else if lower == "gzip" {
            Ok(Self::Gzip)
        } else if lower == "deflate" {
            Ok(Self::Deflate)
        } else if lower == "zstd" || lower.starts_with("zstdarrow") {
            Ok(Self::Zstd)
        } else {
            Err(format!("Unsupported grpc-encoding '{s}'"))
        }
    }

    fn decompress(self, data: &[u8], max_bytes: usize) -> Result<Vec<u8>, String> {
        let limit = max_bytes.saturating_add(1) as u64;
        match self {
            Self::Identity => Ok(data.to_vec()),
            Self::Zstd => {
                let dec = zstd::stream::read::Decoder::new(data)
                    .map_err(|e| format!("zstd init error: {e}"))?;
                let mut out = Vec::new();
                dec.take(limit)
                    .read_to_end(&mut out)
                    .map_err(|e| format!("zstd decode error: {e}"))?;
                if out.len() > max_bytes {
                    return Err(format!("Decompressed gRPC message exceeds limit {max_bytes}"));
                }
                Ok(out)
            }
            Self::Gzip => {
                let dec = GzDecoder::new(data);
                let mut out = Vec::new();
                dec.take(limit)
                    .read_to_end(&mut out)
                    .map_err(|e| format!("gzip decode error: {e}"))?;
                if out.len() > max_bytes {
                    return Err(format!("Decompressed gRPC message exceeds limit {max_bytes}"));
                }
                Ok(out)
            }
            Self::Deflate => {
                let dec = ZlibDecoder::new(data);
                let mut out = Vec::new();
                dec.take(limit)
                    .read_to_end(&mut out)
                    .map_err(|e| format!("deflate decode error: {e}"))?;
                if out.len() > max_bytes {
                    return Err(format!("Decompressed gRPC message exceeds limit {max_bytes}"));
                }
                Ok(out)
            }
        }
    }
}

pub struct BatchCompletion {
    pub batch_id: i64,
    pub tx: mpsc::UnboundedSender<BatchStatus>,
    pub _permit: tokio::sync::OwnedSemaphorePermit,
}

#[derive(Clone, Copy)]
pub struct SendPtr(pub *mut c_void);
unsafe impl Send for SendPtr {}
unsafe impl Sync for SendPtr {}

pub struct ServerShared {
    pub callbacks: ChOtapCallbacks,
    pub server_ctx: SendPtr,
    pub max_message_size_bytes: usize,
    pub max_stream_memory_bytes: usize,
    pub active_streams: AtomicUsize,
}

pub struct RunningServer {
    pub runtime: Option<tokio::runtime::Runtime>,
    pub shutdown_tx: Option<oneshot::Sender<()>>,
    pub bound_port: u16,
    pub shared: Arc<ServerShared>,
}

fn build_tls_acceptor(cert_path: &str, key_path: &str) -> Result<TlsAcceptor, String> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| format!("Failed opening TLS certificate '{cert_path}': {e}"))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("Failed parsing TLS certificate '{cert_path}': {e}"))?;
    let key = PrivateKeyDer::from_pem_file(key_path)
        .map_err(|e| format!("Failed parsing TLS private key '{key_path}': {e}"))?;

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS protocol config error: {e}"))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| format!("TLS cert/key mismatch: {e}"))?;
    cfg.alpn_protocols = vec![b"h2".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(cfg)))
}

fn send_grpc_error(mut respond: SendResponse<Bytes>, status_code: i32, msg: &str) {
    let mut resp = Response::new(());
    *resp.status_mut() = StatusCode::OK;
    let hdrs = resp.headers_mut();
    hdrs.insert("content-type", HeaderValue::from_static("application/grpc"));
    if let Ok(v) = HeaderValue::from_str(&status_code.to_string()) {
        hdrs.insert("grpc-status", v);
    }
    let clean_msg: String = msg
        .chars()
        .map(|c| if c.is_ascii_graphic() || c == ' ' { c } else { ' ' })
        .take(512)
        .collect();
    if let Ok(v) = HeaderValue::from_str(&clean_msg) {
        hdrs.insert("grpc-message", v);
    }
    let _ = respond.send_response(resp, true);
}

async fn write_all_data(send: &mut SendStream<Bytes>, mut data: Bytes) -> Result<(), h2::Error> {
    while !data.is_empty() {
        send.reserve_capacity(data.len());
        let cap = match std::future::poll_fn(|cx| send.poll_capacity(cx)).await {
            Some(Ok(c)) => c,
            Some(Err(e)) => return Err(e),
            None => return Ok(()),
        };
        let n = cap.min(data.len());
        let chunk = data.split_to(n);
        send.send_data(chunk, false)?;
    }
    Ok(())
}

async fn handle_stream(
    req: Request<RecvStream>,
    mut respond: SendResponse<Bytes>,
    peer_addr: SocketAddr,
    shared: Arc<ServerShared>,
) {
    if req.method() != Method::POST || req.uri().path() != OTAP_METRICS_PATH {
        send_grpc_error(respond, 12, "Unimplemented gRPC method");
        return;
    }

    let encoding = match req
        .headers()
        .get("grpc-encoding")
        .and_then(|v| v.to_str().ok())
    {
        Some(s) => match GrpcEncoding::parse(s) {
            Ok(e) => e,
            Err(err) => {
                send_grpc_error(respond, 12, &err);
                return;
            }
        },
        None => GrpcEncoding::Identity,
    };

    let stream_ctx = {
        let mut hdr_storage: Vec<(String, String)> = Vec::with_capacity(req.headers().len());
        for (k, v) in req.headers().iter() {
            if let Ok(vs) = v.to_str() {
                hdr_storage.push((k.as_str().to_ascii_lowercase(), vs.to_string()));
            }
        }
        let c_headers: Vec<ChOtapHeader> = hdr_storage
            .iter()
            .map(|(k, v)| ChOtapHeader {
                key_ptr: k.as_ptr().cast(),
                key_len: k.len(),
                val_ptr: v.as_ptr().cast(),
                val_len: v.len(),
            })
            .collect();

        let peer_str = peer_addr.to_string();
        let mut stream_ctx_raw: *mut c_void = std::ptr::null_mut();
        let mut err_buf = [0u8; 512];
        let open_rc = unsafe {
            (shared.callbacks.on_stream_open)(
                shared.server_ctx.0,
                peer_str.as_ptr().cast(),
                peer_str.len(),
                c_headers.as_ptr(),
                c_headers.len(),
                &mut stream_ctx_raw,
                err_buf.as_mut_ptr().cast(),
                err_buf.len(),
            )
        };
        if open_rc != 0 || stream_ctx_raw.is_null() {
            let nul = err_buf.iter().position(|&b| b == 0).unwrap_or(err_buf.len());
            let msg = String::from_utf8_lossy(&err_buf[..nul]);
            send_grpc_error(respond, if open_rc != 0 { open_rc } else { 13 }, &msg);
            return;
        }
        SendPtr(stream_ctx_raw)
    };
    shared.active_streams.fetch_add(1, Ordering::Relaxed);

    let mut resp = Response::new(());
    *resp.status_mut() = StatusCode::OK;
    resp.headers_mut()
        .insert("content-type", HeaderValue::from_static("application/grpc"));
    resp.headers_mut().insert(
        "grpc-accept-encoding",
        HeaderValue::from_static("identity,gzip,deflate,zstd,zstdarrow2"),
    );

    let mut send_stream = match respond.send_response(resp, false) {
        Ok(s) => s,
        Err(_) => {
            unsafe { (shared.callbacks.on_stream_close)(shared.server_ctx.0, stream_ctx.0) };
            shared.active_streams.fetch_sub(1, Ordering::Relaxed);
            return;
        }
    };

    let (status_tx, mut status_rx) = mpsc::unbounded_channel::<BatchStatus>();
    let writer_handle = tokio::spawn(async move {
        let mut encode_buf = Vec::with_capacity(64);
        while let Some(st) = status_rx.recv().await {
            encode_buf.clear();
            if st.encode(&mut encode_buf).is_err() {
                break;
            }
            let mut frame = BytesMut::with_capacity(5 + encode_buf.len());
            frame.put_u8(0);
            frame.put_u32(encode_buf.len() as u32);
            frame.extend_from_slice(&encode_buf);
            if write_all_data(&mut send_stream, frame.freeze()).await.is_err() {
                return;
            }
        }
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", HeaderValue::from_static("0"));
        let _ = send_stream.send_trailers(trailers);
    });

    let sem = Arc::new(Semaphore::new(MAX_IN_FLIGHT_BATCHES));
    let mut decoder = OtapStreamDecoder::new(shared.max_stream_memory_bytes);
    let mut recv = req.into_body();
    let mut frame_buf = BytesMut::new();

    while let Some(chunk_res) = recv.data().await {
        let chunk = match chunk_res {
            Ok(c) => c,
            Err(_) => break,
        };
        let chunk_len = chunk.len();
        frame_buf.extend_from_slice(&chunk);
        let _ = recv.flow_control().release_capacity(chunk_len);

        while frame_buf.len() >= 5 {
            let compressed_flag = frame_buf[0];
            let msg_len =
                u32::from_be_bytes([frame_buf[1], frame_buf[2], frame_buf[3], frame_buf[4]])
                    as usize;
            if msg_len > shared.max_message_size_bytes {
                frame_buf.clear();
                break;
            }
            if frame_buf.len() < 5 + msg_len {
                break;
            }
            let _ = frame_buf.split_to(5);
            let raw_msg = frame_buf.split_to(msg_len);

            let proto_bytes = if compressed_flag == 1 {
                match encoding.decompress(&raw_msg, shared.max_message_size_bytes) {
                    Ok(v) => v,
                    Err(e) => {
                        let _ = status_tx.send(BatchStatus {
                            batch_id: 0,
                            status_code: 3,
                            status_message: e,
                        });
                        continue;
                    }
                }
            } else {
                raw_msg.to_vec()
            };

            let batch = match BatchArrowRecords::decode(proto_bytes.as_slice()) {
                Ok(b) => b,
                Err(e) => {
                    let _ = status_tx.send(BatchStatus {
                        batch_id: 0,
                        status_code: 3,
                        status_message: format!("Protobuf decode failed: {e}"),
                    });
                    continue;
                }
            };
            let batch_id = batch.batch_id;

            let decoded = match decoder.decode_batch(batch) {
                Ok(d) => d,
                Err(e) => {
                    let _ = status_tx.send(BatchStatus {
                        batch_id,
                        status_code: 3,
                        status_message: e,
                    });
                    continue;
                }
            };

            let permit = match sem.clone().acquire_owned().await {
                Ok(p) => p,
                Err(_) => break,
            };

            {
                let completion = Box::into_raw(Box::new(BatchCompletion {
                    batch_id,
                    tx: status_tx.clone(),
                    _permit: permit,
                }));

                let mut c_payloads: Vec<ChOtapDecodedPayload> =
                    Vec::with_capacity(decoded.payloads.len());
                let mut gen_holders: Vec<Vec<u64>> = Vec::with_capacity(decoded.payloads.len());
                for p in decoded.payloads {
                    gen_holders.push(p.dict_generations);
                    let gens = gen_holders.last().unwrap();
                    c_payloads.push(ChOtapDecodedPayload {
                        payload_type: p.payload_type,
                        array: p.array,
                        schema: p.schema,
                        dict_generations: gens.as_ptr(),
                        num_columns: gens.len(),
                    });
                }

                tokio::task::block_in_place(|| unsafe {
                    (shared.callbacks.on_stream_batch)(
                        shared.server_ctx.0,
                        stream_ctx.0,
                        batch_id,
                        c_payloads.as_mut_ptr(),
                        c_payloads.len(),
                        decoded.dropped_exemplars,
                        completion.cast(),
                    );
                });
            }
        }
    }

    // Drain every in-flight completion before closing stream_ctx or trailers.
    let _ = sem.acquire_many(MAX_IN_FLIGHT_BATCHES as u32).await;
    drop(status_tx);
    let _ = writer_handle.await;

    unsafe { (shared.callbacks.on_stream_close)(shared.server_ctx.0, stream_ctx.0) };
    shared.active_streams.fetch_sub(1, Ordering::Relaxed);
}

async fn serve_h2_connection<IO>(io: IO, peer: SocketAddr, shared: Arc<ServerShared>)
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let mut builder = h2::server::Builder::new();
    builder
        .initial_window_size(16 * 1024 * 1024)
        .initial_connection_window_size(32 * 1024 * 1024)
        .max_frame_size(16384);

    let mut conn = match builder.handshake(io).await {
        Ok(c) => c,
        Err(_) => return,
    };

    while let Some(res) = conn.accept().await {
        let (req, respond) = match res {
            Ok(pair) => pair,
            Err(_) => break,
        };
        let sh = shared.clone();
        tokio::spawn(async move {
            handle_stream(req, respond, peer, sh).await;
        });
    }
}

pub fn start_server(
    listen_addr: &str,
    listen_port: u16,
    max_message_size_bytes: usize,
    max_stream_memory_bytes: usize,
    worker_threads: usize,
    tls_cert_file: Option<&str>,
    tls_key_file: Option<&str>,
    callbacks: ChOtapCallbacks,
    server_ctx: *mut c_void,
) -> Result<RunningServer, String> {
    let tls_acceptor = match (tls_cert_file, tls_key_file) {
        (Some(c), Some(k)) if !c.is_empty() && !k.is_empty() => Some(build_tls_acceptor(c, k)?),
        _ => None,
    };

    let mut rt_builder = tokio::runtime::Builder::new_multi_thread();
    rt_builder.enable_all().thread_name("otap-rust-h2");
    if worker_threads > 0 {
        rt_builder.worker_threads(worker_threads);
    }
    let runtime = rt_builder
        .build()
        .map_err(|e| format!("Failed creating Tokio runtime for OTAP server: {e}"))?;

    let bind_target = format!("{listen_addr}:{listen_port}");
    let listener = runtime
        .block_on(TcpListener::bind(&bind_target))
        .map_err(|e| format!("Failed binding OTAP Rust listener on '{bind_target}': {e}"))?;
    let bound_port = listener
        .local_addr()
        .map_err(|e| format!("Failed reading bound OTAP port: {e}"))?
        .port();

    let shared = Arc::new(ServerShared {
        callbacks,
        server_ctx: SendPtr(server_ctx),
        max_message_size_bytes: if max_message_size_bytes > 0 {
            max_message_size_bytes
        } else {
            64 * 1024 * 1024
        },
        max_stream_memory_bytes: if max_stream_memory_bytes > 0 {
            max_stream_memory_bytes
        } else {
            128 * 1024 * 1024
        },
        active_streams: AtomicUsize::new(0),
    });

    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let accept_shared = shared.clone();

    runtime.spawn(async move {
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                accepted = listener.accept() => {
                    let (tcp, peer) = match accepted {
                        Ok(pair) => pair,
                        Err(_) => continue,
                    };
                    let _ = tcp.set_nodelay(true);
                    let sh = accept_shared.clone();
                    let tls = tls_acceptor.clone();
                    tokio::spawn(async move {
                        if let Some(acceptor) = tls {
                            if let Ok(tls_stream) = acceptor.accept(tcp).await {
                                serve_h2_connection(tls_stream, peer, sh).await;
                            }
                        } else {
                            serve_h2_connection(tcp, peer, sh).await;
                        }
                    });
                }
            }
        }
    });

    Ok(RunningServer {
        runtime: Some(runtime),
        shutdown_tx: Some(shutdown_tx),
        bound_port,
        shared,
    })
}
