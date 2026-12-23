#![allow(non_camel_case_types)]

mod grpc_h2;
mod otap_decode;

use std::ffi::{c_char, c_void, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;

use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};

use grpc_h2::{BatchCompletion, RunningServer};
use otap_decode::BatchStatus;

#[repr(C)]
pub struct ChOtapHeader {
    pub key_ptr: *const c_char,
    pub key_len: usize,
    pub val_ptr: *const c_char,
    pub val_len: usize,
}

#[repr(C)]
pub struct ChOtapDecodedPayload {
    pub payload_type: i32,
    pub array: FFI_ArrowArray,
    pub schema: FFI_ArrowSchema,
    pub dict_generations: *const u64,
    pub num_columns: usize,
}

#[repr(C)]
pub struct ChOtapServerConfig {
    pub listen_addr: *const c_char,
    pub listen_addr_len: usize,
    pub listen_port: u16,
    pub max_message_size_bytes: usize,
    pub max_stream_memory_bytes: usize,
    pub worker_threads: usize,
    pub tls_cert_file: *const c_char,
    pub tls_cert_file_len: usize,
    pub tls_key_file: *const c_char,
    pub tls_key_file_len: usize,
}

pub type ChOtapStreamOpenFn = unsafe extern "C" fn(
    server_ctx: *mut c_void,
    peer_addr_ptr: *const c_char,
    peer_addr_len: usize,
    headers: *const ChOtapHeader,
    num_headers: usize,
    out_stream_ctx: *mut *mut c_void,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> i32;

pub type ChOtapStreamBatchFn = unsafe extern "C" fn(
    server_ctx: *mut c_void,
    stream_ctx: *mut c_void,
    batch_id: i64,
    payloads: *mut ChOtapDecodedPayload,
    num_payloads: usize,
    dropped_exemplars: u64,
    completion: *mut c_void,
);

pub type ChOtapStreamCloseFn =
    unsafe extern "C" fn(server_ctx: *mut c_void, stream_ctx: *mut c_void);

#[repr(C)]
#[derive(Clone, Copy)]
pub struct ChOtapCallbacks {
    pub on_stream_open: ChOtapStreamOpenFn,
    pub on_stream_batch: ChOtapStreamBatchFn,
    pub on_stream_close: ChOtapStreamCloseFn,
}

pub struct ChOtapServer {
    inner: RunningServer,
}

unsafe fn slice_to_str<'a>(ptr: *const c_char, len: usize) -> &'a str {
    if ptr.is_null() || len == 0 {
        return "";
    }
    let bytes = unsafe { std::slice::from_raw_parts(ptr.cast::<u8>(), len) };
    std::str::from_utf8(bytes).unwrap_or("")
}

unsafe fn write_err(out_err: *mut *mut c_char, msg: String) {
    if out_err.is_null() {
        return;
    }
    let clean = CString::new(msg.replace('\0', " "))
        .unwrap_or_else(|_| CString::new("OTAP Rust error").unwrap());
    unsafe {
        *out_err = clean.into_raw();
    }
}

#[no_mangle]
pub unsafe extern "C" fn ch_otap_rust_server_start(
    cfg: *const ChOtapServerConfig,
    cbs: *const ChOtapCallbacks,
    server_ctx: *mut c_void,
    out_server: *mut *mut ChOtapServer,
    out_err: *mut *mut c_char,
) -> i32 {
    if cfg.is_null() || cbs.is_null() || out_server.is_null() {
        unsafe { write_err(out_err, "Null argument passed to ch_otap_rust_server_start".into()) };
        return -1;
    }
    let res = catch_unwind(AssertUnwindSafe(|| {
        let cfg = unsafe { &*cfg };
        let cbs = unsafe { *cbs };
        let listen_addr = unsafe { slice_to_str(cfg.listen_addr, cfg.listen_addr_len) };
        let cert = unsafe { slice_to_str(cfg.tls_cert_file, cfg.tls_cert_file_len) };
        let key = unsafe { slice_to_str(cfg.tls_key_file, cfg.tls_key_file_len) };
        grpc_h2::start_server(
            listen_addr,
            cfg.listen_port,
            cfg.max_message_size_bytes,
            cfg.max_stream_memory_bytes,
            cfg.worker_threads,
            if cert.is_empty() { None } else { Some(cert) },
            if key.is_empty() { None } else { Some(key) },
            cbs,
            server_ctx,
        )
    }));

    match res {
        Ok(Ok(running)) => {
            let boxed = Box::new(ChOtapServer { inner: running });
            unsafe { *out_server = Box::into_raw(boxed) };
            0
        }
        Ok(Err(e)) => {
            unsafe { write_err(out_err, e) };
            -1
        }
        Err(_) => {
            unsafe { write_err(out_err, "Panic inside ch_otap_rust_server_start".into()) };
            -2
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn ch_otap_rust_server_stop(server: *mut ChOtapServer) {
    if server.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let mut srv = unsafe { Box::from_raw(server) };
        if let Some(tx) = srv.inner.shutdown_tx.take() {
            let _ = tx.send(());
        }
        if let Some(rt) = srv.inner.runtime.take() {
            rt.shutdown_timeout(std::time::Duration::from_secs(5));
        }
    }));
}

#[no_mangle]
pub unsafe extern "C" fn ch_otap_rust_server_bound_port(server: *const ChOtapServer) -> u16 {
    if server.is_null() {
        return 0;
    }
    unsafe { (*server).inner.bound_port }
}

#[no_mangle]
pub unsafe extern "C" fn ch_otap_rust_server_active_streams(server: *const ChOtapServer) -> usize {
    if server.is_null() {
        return 0;
    }
    unsafe { (&*server).inner.shared.active_streams.load(Ordering::Relaxed) }
}

#[no_mangle]
pub unsafe extern "C" fn ch_otap_rust_complete_batch(
    completion: *mut c_void,
    status_code: i32,
    msg_ptr: *const c_char,
    msg_len: usize,
) {
    if completion.is_null() {
        return;
    }
    let _ = catch_unwind(AssertUnwindSafe(|| {
        let comp = unsafe { Box::from_raw(completion.cast::<BatchCompletion>()) };
        let msg = unsafe { slice_to_str(msg_ptr, msg_len) }.to_string();
        let _ = comp.tx.send(BatchStatus {
            batch_id: comp.batch_id,
            status_code,
            status_message: msg,
        });
    }));
}

#[no_mangle]
pub unsafe extern "C" fn ch_otap_rust_free_string(s: *mut c_char) {
    if !s.is_null() {
        unsafe { drop(CString::from_raw(s)) };
    }
}
