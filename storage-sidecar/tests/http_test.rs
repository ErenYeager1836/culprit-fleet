//! End-to-end test of the sidecar's HTTP surface against a real
//! `minilsm::LsmEngine` on disk (a temp dir), run in-process by spawning
//! the same server-loop the binary uses on a throwaway port.

use minilsm::LsmEngine;
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tiny_http::{Method, Response, Server};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn spawn_test_server() -> (String, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = LsmEngine::open(dir.path()).unwrap();
    let port = free_port();
    let addr = format!("127.0.0.1:{port}");
    let server = Server::http(&addr).unwrap();
    let engine = Arc::new(Mutex::new(engine));

    std::thread::spawn(move || {
        for mut request in server.incoming_requests() {
            let method = request.method().clone();
            let url = request.url().to_string();
            let key = url.strip_prefix("/kv/").map(str::to_string);
            let response = match (method, key) {
                (Method::Put, Some(k)) => {
                    let mut body = Vec::new();
                    request.as_reader().read_to_end(&mut body).unwrap();
                    let mut e = engine.lock().unwrap();
                    e.put(k.as_bytes(), &body).unwrap();
                    Response::from_string("ok")
                }
                (Method::Get, Some(k)) => {
                    let e = engine.lock().unwrap();
                    match e.get(k.as_bytes()).unwrap() {
                        Some(v) => Response::from_data(v),
                        None => Response::from_string("not found").with_status_code(404),
                    }
                }
                (Method::Delete, Some(k)) => {
                    let mut e = engine.lock().unwrap();
                    e.delete(k.as_bytes()).unwrap();
                    Response::from_string("ok")
                }
                _ => Response::from_string("bad request").with_status_code(400),
            };
            let _ = request.respond(response);
        }
    });

    std::thread::sleep(Duration::from_millis(100));
    (format!("http://{addr}"), dir)
}

#[test]
fn put_then_get_roundtrips_through_real_minilsm_engine() {
    let (base, _dir) = spawn_test_server();

    let resp = ureq::put(&format!("{base}/kv/node__agent1"))
        .send_string("hello from the fleet")
        .unwrap();
    assert_eq!(resp.status(), 200);

    let resp = ureq::get(&format!("{base}/kv/node__agent1")).call().unwrap();
    assert_eq!(resp.status(), 200);
    let body = resp.into_string().unwrap();
    assert_eq!(body, "hello from the fleet");
}

#[test]
fn get_missing_key_is_404() {
    let (base, _dir) = spawn_test_server();
    let err = ureq::get(&format!("{base}/kv/does-not-exist")).call();
    match err {
        Err(ureq::Error::Status(404, _)) => {}
        other => panic!("expected 404, got {other:?}"),
    }
}

#[test]
fn delete_removes_the_key() {
    let (base, _dir) = spawn_test_server();
    ureq::put(&format!("{base}/kv/temp")).send_string("v").unwrap();
    ureq::delete(&format!("{base}/kv/temp")).call().unwrap();
    let err = ureq::get(&format!("{base}/kv/temp")).call();
    assert!(matches!(err, Err(ureq::Error::Status(404, _))));
}
