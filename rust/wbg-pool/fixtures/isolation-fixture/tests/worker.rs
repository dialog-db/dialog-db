//! Exercises the dedicated-worker harness path (the page spawns a module
//! worker, tests run inside it, output is relayed back to the page).

#![cfg(target_arch = "wasm32")]

use wasm_bindgen_test::*;

wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[wasm_bindgen_test]
fn runs_inside_a_worker() {
    let global = js_sys::global();
    assert!(
        js_sys::Reflect::has(&global, &"WorkerGlobalScope".into()).unwrap_or(false),
        "expected to be running inside a worker"
    );
}

#[wasm_bindgen_test]
async fn async_worker_tests_work() {
    let value = wasm_bindgen_futures::JsFuture::from(js_sys::Promise::resolve(&wasm_bindgen::JsValue::from(7)))
        .await
        .unwrap();
    assert_eq!(value.as_f64(), Some(7.0));
}

/// Whether this test's origin already holds `name` in its private file
/// system, which it then does.
async fn leaves_a_file(name: &str) -> bool {
    use wasm_bindgen::prelude::*;
    use wasm_bindgen_futures::JsFuture;

    let scope: web_sys::WorkerGlobalScope = js_sys::global().unchecked_into();
    let root: web_sys::FileSystemDirectoryHandle =
        JsFuture::from(scope.navigator().storage().get_directory())
            .await
            .unwrap()
            .unchecked_into();
    let found = JsFuture::from(root.get_file_handle(name)).await.is_ok();
    let create = web_sys::FileSystemGetFileOptions::new();
    create.set_create(true);
    JsFuture::from(root.get_file_handle_with_options(name, &create))
        .await
        .unwrap();
    found
}

/// Tests of one binary share its compiled module and a renderer process,
/// and still not an origin: this one and the next pass only when neither
/// sees what the other stored.
#[wasm_bindgen_test]
async fn worker_storage_isolation_first() {
    assert!(!leaves_a_file("canary").await, "state leaked in from another test");
}

#[wasm_bindgen_test]
async fn worker_storage_isolation_second() {
    assert!(!leaves_a_file("canary").await, "state leaked in from another test");
}

/// Never returns: run it with `--ignored` beside the others, which have to
/// pass while it holds its worker, and after it has timed out.
#[wasm_bindgen_test]
#[ignore]
fn deliberately_hangs() {
    #[allow(clippy::empty_loop)]
    loop {}
}

#[wasm_bindgen_test]
#[ignore]
fn deliberately_fails_in_a_worker() {
    panic!("this test exists to exercise the failure path");
}
