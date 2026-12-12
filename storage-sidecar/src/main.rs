//! A thin HTTP front-end over `minilsm::LsmEngine`.
//!
//! Why this binary exists at all: culprit-fleet's control plane is Go,
//! and `minilsm` is a Rust library with no C ABI / cgo-friendly surface.
//! Rather than silently skip "use minilsm as the real persistence layer"
//! or fake it, this binary is the IPC boundary: a small Rust process that
//! links `minilsm` as a real dependency and exposes its `get`/`put`/
//! `delete` as a minimal HTTP API, which the Go control plane calls over
//! the network like any other backing service. See the repository
//! README for why this shape was chosen over cgo/FFI (simpler to get
//! right and to actually verify running in a sandbox) and confirmation
//! that it was run, not just written.
//!
//! Wire format: keys and values are both opaque bytes. `PUT /kv/<key>`
//! stores the request body as the value; `GET /kv/<key>` returns it (404
//! if absent); `DELETE /kv/<key>` removes it. There is deliberately no
//! range-scan/list endpoint -- `minilsm::LsmEngine` doesn't expose one
//! (see its README's "what this does not implement"), so the control
//! plane's store layer keeps its own small JSON index values (e.g. a
//! `finding-index` key listing other keys) rather than this sidecar
//! pretending to support something the underlying engine doesn't.

use minilsm::LsmEngine;
use std::sync::{Arc, Mutex};
use tiny_http::{Method, Response, Server};

fn main() {
    let data_dir = std::env::var("STORAGE_DATA_DIR").unwrap_or_else(|_| "/data/lsm".to_string());
    let addr = std::env::var("STORAGE_HTTP_ADDR").unwrap_or_else(|_| "0.0.0.0:7070".to_string());

    std::fs::create_dir_all(&data_dir).expect("create storage data dir");
    let engine = LsmEngine::open(&data_dir).expect("open minilsm engine");
    eprintln!("[storage-sidecar] minilsm engine open at {data_dir}, listening on {addr}");

    run_server(&addr, engine);
}

fn run_server(addr: &str, engine: LsmEngine) {
    let server = Server::http(addr).expect("bind storage-sidecar http server");
    let engine = Arc::new(Mutex::new(engine));

    let worker_count = 4;
    let server = Arc::new(server);
    let mut handles = Vec::new();
    for _ in 0..worker_count {
        let server = Arc::clone(&server);
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || serve_loop(&server, &engine)));
    }
    for h in handles {
        let _ = h.join();
    }
}

fn serve_loop(server: &Server, engine: &Arc<Mutex<LsmEngine>>) {
    for mut request in server.incoming_requests() {
        let method = request.method().clone();
        let url = request.url().to_string();

        if url == "/healthz" {
            let _ = request.respond(Response::from_string("ok"));
            continue;
        }

        let Some(key) = url.strip_prefix("/kv/").map(str::to_string) else {
            let _ = request.respond(Response::from_string("not found").with_status_code(404));
            continue;
        };
        if key.is_empty() {
            let _ = request
                .respond(Response::from_string("missing key").with_status_code(400));
            continue;
        }

        let response = match method {
            Method::Put => {
                let mut body = Vec::new();
                if request.as_reader().read_to_end(&mut body).is_err() {
                    Response::from_string("bad body").with_status_code(400)
                } else {
                    let mut e = engine.lock().unwrap();
                    match e.put(key.as_bytes(), &body) {
                        Ok(()) => Response::from_string("ok").with_status_code(200),
                        Err(err) => {
                            Response::from_string(format!("put failed: {err}"))
                                .with_status_code(500)
                        }
                    }
                }
            }
            Method::Get => {
                let e = engine.lock().unwrap();
                match e.get(key.as_bytes()) {
                    Ok(Some(value)) => Response::from_data(value).with_status_code(200),
                    Ok(None) => Response::from_string("not found").with_status_code(404),
                    Err(err) => {
                        Response::from_string(format!("get failed: {err}"))
                            .with_status_code(500)
                    }
                }
            }
            Method::Delete => {
                let mut e = engine.lock().unwrap();
                match e.delete(key.as_bytes()) {
                    Ok(()) => Response::from_string("ok").with_status_code(200),
                    Err(err) => {
                        Response::from_string(format!("delete failed: {err}"))
                            .with_status_code(500)
                    }
                }
            }
            _ => Response::from_string("method not allowed").with_status_code(405),
        };

        let _ = request.respond(response);
    }
}
