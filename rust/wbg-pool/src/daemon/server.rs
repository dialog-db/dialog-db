//! HTTP surface of the daemon: the control API used by runner shims, plus
//! the per-run pages and per-binary assets served to the browser.

use super::keepers::KEPT_SITE;
use super::{codegen, harness, Daemon};
use crate::protocol::{RunReport, RunRequest};
use crate::suite::{self, TestMode};
use anyhow::{Context, Result};
use axum::extract::{DefaultBodyLimit, Path, Request, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, oneshot};

const INDEX_TEMPLATE: &str = include_str!("index.html");
const KEEPER_TEMPLATE: &str = include_str!("keeper.html");

pub struct RunSlot {
    pub index_html: String,
    pub run_js: String,
    pub worker_js: Option<String>,
    pub report_tx: Option<oneshot::Sender<PageReport>>,
    /// Whether a tab has loaded the page, and so runs the test.
    pub loaded: bool,
}

#[derive(Debug, Deserialize)]
pub struct PageReport {
    pub ok: bool,
    #[serde(default)]
    pub output: String,
    #[serde(default)]
    pub console_output: String,
}

pub fn router(daemon: Arc<Daemon>) -> Router {
    Router::new()
        .route("/api/health", get(health))
        .route("/api/run", post(run))
        .route("/api/shutdown", post(shutdown))
        .route("/k/{binary_id}/", get(keeper))
        .route("/r/{run_id}/", get(run_index))
        .route("/r/{run_id}/run.js", get(run_js))
        .route("/r/{run_id}/worker.js", get(run_worker_js))
        .route("/r/{run_id}/service.js", get(run_worker_js))
        .route("/r/{run_id}/report", post(run_report))
        .route("/__wasm_bindgen/coverage", post(coverage))
        .route("/a/{binary_id}/{*path}", get(asset))
        .layer(DefaultBodyLimit::max(256 * 1024 * 1024))
        .layer(axum::middleware::from_fn(origin_headers))
        .with_state(daemon)
}

/// COOP/COEP headers matching wasm-bindgen-test-runner's defaults, required
/// for tests that use SharedArrayBuffer and friends. Opt out with
/// WASM_BINDGEN_TEST_NO_ORIGIN_ISOLATION, same as the stock runner.
///
/// Pages of the [`KEPT_SITE`] are not isolated: that would keep a keeper from
/// sharing its module with them.
async fn origin_headers(request: Request, next: Next) -> Response {
    let kept = request
        .headers()
        .get(header::HOST)
        .and_then(|host| host.to_str().ok())
        .is_some_and(is_kept);
    with_origin_headers(kept, next.run(request).await)
}

/// Whether `host`, as a request names it, is below the [`KEPT_SITE`].
fn is_kept(host: &str) -> bool {
    host.split(':')
        .next()
        .and_then(|name| name.strip_suffix(KEPT_SITE))
        .is_some_and(|name| name.ends_with('.'))
}

fn with_origin_headers(kept: bool, mut response: Response) -> Response {
    if kept {
        response
            .headers_mut()
            .insert("Origin-Agent-Cluster", HeaderValue::from_static("?0"));
    } else if std::env::var_os("WASM_BINDGEN_TEST_NO_ORIGIN_ISOLATION").is_none() {
        response.headers_mut().insert(
            "Cross-Origin-Opener-Policy",
            HeaderValue::from_static("same-origin"),
        );
        response.headers_mut().insert(
            "Cross-Origin-Embedder-Policy",
            HeaderValue::from_static("require-corp"),
        );
    }
    // Closed tabs leave Chrome's HTTP/1 keep-alive sockets open, eventually
    // exhausting the daemon's descriptors on macOS (soft limit 256).
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    response
}

async fn health() -> String {
    format!("wbg-pool {}", env!("CARGO_PKG_VERSION"))
}

async fn shutdown(State(daemon): State<Arc<Daemon>>) -> &'static str {
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        super::shutdown(&daemon).await;
    });
    "shutting down"
}

async fn coverage() -> StatusCode {
    // Coverage collection is not supported yet; acknowledge the dump so the
    // page does not error, and rely on the harness output for results.
    StatusCode::NO_CONTENT
}

/// Releases a run's browser tab and page slot, including when the request
/// future is dropped instead of finishing. nextest kills runner processes
/// routinely (a slow-test timeout, `--fail-fast`, Ctrl-C), which cancels the
/// handler mid-run; a tab left behind keeps executing its test, and a test
/// that never returns then pegs a core for as long as the daemon lives.
struct RunGuard {
    daemon: Arc<Daemon>,
    run_id: u64,
    target: Option<String>,
}

impl RunGuard {
    fn new(daemon: &Arc<Daemon>, run_id: u64) -> RunGuard {
        RunGuard {
            daemon: daemon.clone(),
            run_id,
            target: None,
        }
    }

    /// Moves the run to another address and gives it, unless a tab has
    /// loaded the page where it is. A tab that comes to the old one later
    /// finds no run there.
    fn moves(&mut self) -> Option<String> {
        let mut runs = self.daemon.runs.lock().unwrap();
        if runs.get(&self.run_id)?.loaded {
            return None;
        }
        let slot = runs.remove(&self.run_id)?;
        self.run_id = self.daemon.run_counter.fetch_add(1, Ordering::SeqCst);
        runs.insert(self.run_id, slot);
        Some(kept_url(self.daemon.port, self.run_id))
    }

    /// Hands the guard the tab to close once the run is over.
    fn owns_tab(&mut self, target: String) {
        self.target = Some(target);
    }
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        self.daemon.runs.lock().unwrap().remove(&self.run_id);
        let Some(target) = self.target.take() else {
            return;
        };
        let daemon = self.daemon.clone();
        tokio::spawn(async move {
            daemon.browser.close_tab(&target).await;
            daemon.touch();
        });
    }
}

/// Where the page of a run is that a keeper opens.
fn kept_url(port: u16, run_id: u64) -> String {
    format!("http://t-{run_id}.{KEPT_SITE}:{port}/r/{run_id}/")
}

struct ActiveGuard(Arc<Daemon>);

impl ActiveGuard {
    fn new(daemon: &Arc<Daemon>) -> ActiveGuard {
        daemon.touch();
        daemon.active.fetch_add(1, Ordering::SeqCst);
        ActiveGuard(daemon.clone())
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
        self.0.touch();
    }
}

async fn run(State(daemon): State<Arc<Daemon>>, Json(request): Json<RunRequest>) -> Response {
    let _guard = ActiveGuard::new(&daemon);
    match execute_run(&daemon, request).await {
        Ok(report) => Json(report).into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{error:#}")).into_response(),
    }
}

async fn execute_run(daemon: &Arc<Daemon>, request: RunRequest) -> Result<RunReport> {
    let binary = ensure_binary(daemon, &request).await?;

    let mode = binary.suite.effective_mode();
    if matches!(mode, TestMode::Node | TestMode::Emscripten) {
        anyhow::bail!(
            "wbg-pool only runs browser-family tests, but {} is configured for {} \
             (the wbg-pool shim delegates such binaries to wasm-bindgen-test-runner)",
            request.binary.display(),
            mode.describe()
        );
    }

    if binary.suite.tests.is_empty() {
        return Ok(RunReport {
            ok: true,
            output: "no tests to run!\n".to_string(),
            console_output: String::new(),
            timed_out: false,
        });
    }

    let filtered = suite::filter(&binary.suite.tests, &request.args);
    let exports: Vec<&str> = filtered
        .to_run
        .iter()
        .map(|test| test.export.as_str())
        .collect();

    // Assets live on one fixed origin regardless of the per-run page origin.
    // Together with disabled cache partitioning in the browser (see
    // browser.rs) this lets every tab share one HTTP-cache and compiled-code
    // cache entry for the (large) wasm module instead of recompiling it per
    // origin. The asset path embeds the binary fingerprint, so entries are
    // immutable and cacheable forever.
    let assets = format!("http://assets.localhost:{}", daemon.port);
    let run_id = daemon.run_counter.fetch_add(1, Ordering::SeqCst);
    let scripts = harness::generate(&harness::RunConfig {
        mode,
        module_js: &format!("{assets}/a/{}/{}.js", binary.id, codegen::MODULE_NAME),
        module_wasm: &format!("{assets}/a/{}/{}_bg.wasm", binary.id, codegen::MODULE_NAME),
        exports: &exports,
        include_ignored: request.args.include_ignored,
        filtered_count: filtered.filtered,
        nocapture: request.nocapture,
        env: &request.env,
    })?;
    let index_html = INDEX_TEMPLATE.replace(
        "/* {NOCAPTURE} */ false",
        if request.nocapture { "true" } else { "false" },
    );

    let (report_tx, report_rx) = oneshot::channel();
    let mut guard = RunGuard::new(daemon, run_id);
    daemon.runs.lock().unwrap().insert(
        run_id,
        RunSlot {
            index_html,
            run_js: scripts.run_js,
            worker_js: scripts.worker_js,
            report_tx: Some(report_tx),
            loaded: false,
        },
    );

    let mut crashes = daemon.browser.crashes();
    // A unique loopback host per run: every test gets its own web origin,
    // and with it fresh IndexedDB, OPFS, localStorage, caches and cookies.
    let target = if mode == TestMode::DedicatedWorker {
        let url = kept_url(daemon.port, run_id);
        let page = format!("http://keeper.{KEPT_SITE}:{}/k/{}/", daemon.port, binary.id);
        daemon
            .keepers
            .open(&daemon.browser, &binary.id, &page, url, || guard.moves())
            .await
    } else {
        let url = format!("http://t-{run_id}.localhost:{}/r/{run_id}/", daemon.port);
        daemon.browser.create_tab(&url).await
    }
    .context("failed to open a browser tab")?;
    guard.owns_tab(target.clone());

    let timeout = Duration::from_secs(request.timeout_secs.max(1));
    let reported = tokio::select! {
        biased;
        reported = tokio::time::timeout(timeout, report_rx) => reported,
        () = crash_of(&mut crashes, &target) => {
            return Ok(RunReport {
                ok: false,
                output: "the browser process this test ran in crashed. Worker tests of one \
                         binary share a process, so another of them may have crashed it: run \
                         this one alone to tell\n"
                    .to_string(),
                console_output: String::new(),
                timed_out: false,
            });
        }
    };
    let report = match reported {
        Ok(Ok(page)) => RunReport {
            ok: page.ok,
            output: page.output,
            console_output: page.console_output,
            timed_out: false,
        },
        Ok(Err(_)) => RunReport {
            ok: false,
            output: "wbg-pool daemon dropped the test run unexpectedly\n".to_string(),
            console_output: String::new(),
            timed_out: false,
        },
        Err(_) => {
            let (mut output, console_output) = daemon
                .browser
                .scrape_output(&target)
                .await
                .unwrap_or_default();
            output.push_str(&format!(
                "\ntest run timed out after {}s (set WASM_BINDGEN_TEST_TIMEOUT to change)\n",
                request.timeout_secs
            ));
            RunReport {
                ok: false,
                output,
                console_output,
                timed_out: true,
            }
        }
    };

    Ok(report)
}

/// Returns once the tab's process has crashed.
async fn crash_of(crashes: &mut broadcast::Receiver<String>, target: &str) {
    loop {
        match crashes.recv().await {
            Ok(crashed) if crashed == target => return,
            Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
            // The daemon is going away.
            Err(broadcast::error::RecvError::Closed) => std::future::pending().await,
        }
    }
}

async fn ensure_binary(daemon: &Arc<Daemon>, request: &RunRequest) -> Result<Arc<codegen::Binary>> {
    let canonical = std::fs::canonicalize(&request.binary)
        .with_context(|| format!("failed to resolve {}", request.binary.display()))?;
    let fingerprint = codegen::fingerprint(&canonical)?;

    let cell = {
        let mut binaries = daemon.binaries.lock().await;
        binaries
            .entry((canonical.clone(), fingerprint))
            .or_insert_with(|| Arc::new(tokio::sync::OnceCell::new()))
            .clone()
    };

    let out_dir = daemon.work_dir.join("bins");
    let binary = cell
        .get_or_try_init(|| async {
            let path = canonical.clone();
            let out_dir = out_dir.clone();
            let generated = tokio::task::spawn_blocking(move || codegen::generate(&path, &out_dir))
                .await
                .context("codegen task panicked")??;
            Ok::<_, anyhow::Error>(Arc::new(generated))
        })
        .await?
        .clone();
    Ok(binary)
}

async fn keeper(State(daemon): State<Arc<Daemon>>, Path(binary_id): Path<String>) -> Response {
    let wasm = format!(
        "http://assets.localhost:{}/a/{binary_id}/{}_bg.wasm",
        daemon.port,
        codegen::MODULE_NAME
    );
    let html = KEEPER_TEMPLATE
        .replace("{KEPT_SITE}", KEPT_SITE)
        .replace("{MODULE_WASM}", &wasm);
    ([(header::CONTENT_TYPE, "text/html")], html).into_response()
}

async fn run_index(State(daemon): State<Arc<Daemon>>, Path(run_id): Path<u64>) -> Response {
    let html = daemon.runs.lock().unwrap().get_mut(&run_id).map(|slot| {
        slot.loaded = true;
        slot.index_html.clone()
    });
    let page = [(header::CONTENT_TYPE, "text/html")];
    match html {
        Some(html) => (page, html).into_response(),
        // A tab opened too late, for a run that moved on or is over. Nobody
        // else knows of it.
        None => (
            StatusCode::NOT_FOUND,
            page,
            "<script>window.close()</script>",
        )
            .into_response(),
    }
}

async fn run_js(State(daemon): State<Arc<Daemon>>, Path(run_id): Path<u64>) -> Response {
    let js = daemon
        .runs
        .lock()
        .unwrap()
        .get(&run_id)
        .map(|slot| slot.run_js.clone());
    match js {
        Some(js) => ([(header::CONTENT_TYPE, "text/javascript")], js).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn run_worker_js(State(daemon): State<Arc<Daemon>>, Path(run_id): Path<u64>) -> Response {
    let js = daemon
        .runs
        .lock()
        .unwrap()
        .get(&run_id)
        .and_then(|slot| slot.worker_js.clone());
    match js {
        Some(js) => ([(header::CONTENT_TYPE, "text/javascript")], js).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn run_report(
    State(daemon): State<Arc<Daemon>>,
    Path(run_id): Path<u64>,
    Json(report): Json<PageReport>,
) -> StatusCode {
    let sender = daemon
        .runs
        .lock()
        .unwrap()
        .get_mut(&run_id)
        .and_then(|slot| slot.report_tx.take());
    match sender {
        Some(sender) => {
            let _ = sender.send(report);
            StatusCode::NO_CONTENT
        }
        None => StatusCode::NOT_FOUND,
    }
}

async fn asset(
    State(daemon): State<Arc<Daemon>>,
    Path((binary_id, path)): Path<(String, String)>,
) -> Response {
    if binary_id.contains(['/', '\\', '.']) || path.split('/').any(|part| part == "..") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let full = daemon.work_dir.join("bins").join(&binary_id).join(&path);
    let bytes = match tokio::fs::read(&full).await {
        Ok(bytes) => bytes,
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    let content_type = match full.extension().and_then(|ext| ext.to_str()) {
        Some("js") | Some("mjs") => "text/javascript",
        Some("wasm") => "application/wasm",
        Some("html") => "text/html",
        Some("json") | Some("map") => "application/json",
        _ => "application/octet-stream",
    };
    // Pages load these cross-origin (from their per-run origin) while under
    // COEP: require-corp, which needs CORS plus an explicit CORP grant. The
    // fingerprinted path makes aggressive caching safe.
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::ACCESS_CONTROL_ALLOW_ORIGIN, "*"),
            (header::CACHE_CONTROL, "public, max-age=31536000, immutable"),
        ],
        [("Cross-Origin-Resource-Policy", "cross-origin")],
        bytes,
    )
        .into_response()
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn it_closes_browser_connections_after_each_response() {
        for kept in [false, true] {
            let response = with_origin_headers(kept, StatusCode::OK.into_response());
            assert_eq!(
                response.headers().get(header::CONNECTION),
                Some(&HeaderValue::from_static("close"))
            );
        }
    }

    /// `document.domain`, by which a test's page reads its keeper's module,
    /// works in neither an isolated page nor one keyed by origin.
    #[test]
    fn it_isolates_every_page_but_those_of_the_kept_site() {
        for (host, kept) in [
            ("keeper.wbg.localhost:80", true),
            ("t-1.wbg.localhost", true),
            ("t-1.localhost:80", false),
            ("assets.localhost:80", false),
            ("notwbg.localhost", false),
        ] {
            assert_eq!(is_kept(host), kept, "{host}");
        }
        let kept = with_origin_headers(true, StatusCode::OK.into_response());
        assert_eq!(kept.headers()["Origin-Agent-Cluster"], "?0");
        assert!(!kept.headers().contains_key("Cross-Origin-Opener-Policy"));
        let other = with_origin_headers(false, StatusCode::OK.into_response());
        assert!(!other.headers().contains_key("Origin-Agent-Cluster"));
        assert_eq!(other.headers()["Cross-Origin-Opener-Policy"], "same-origin");
    }

    /// A daemon, whose browser is never started, with one run.
    fn with_a_run() -> (Arc<Daemon>, RunGuard) {
        let daemon = Arc::new(Daemon::new(80, "state".into(), "work".into()));
        let guard = RunGuard::new(&daemon, 0);
        daemon.runs.lock().unwrap().insert(
            0,
            RunSlot {
                index_html: "the test".to_string(),
                run_js: String::new(),
                worker_js: None,
                report_tx: None,
                loaded: false,
            },
        );
        (daemon, guard)
    }

    async fn page(daemon: &Arc<Daemon>, run_id: u64) -> (StatusCode, String) {
        let response = run_index(State(daemon.clone()), Path(run_id)).await;
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    /// A keeper taken for dead can still open its tab, beside the one that
    /// its successor opened. The test must run in one of them only.
    #[tokio::test]
    async fn it_leaves_no_test_to_a_tab_that_comes_late() {
        let (daemon, mut guard) = with_a_run();

        let url = guard.moves().unwrap();
        assert_eq!(url, kept_url(80, 1));

        let (status, late) = page(&daemon, 0).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(late.contains("window.close()"), "{late}");
        assert_eq!(
            page(&daemon, 1).await,
            (StatusCode::OK, "the test".to_string())
        );
    }

    #[tokio::test]
    async fn it_keeps_a_test_where_a_tab_has_loaded_it() {
        let (daemon, mut guard) = with_a_run();
        page(&daemon, 0).await;
        assert_eq!(guard.moves(), None);
        assert_eq!(page(&daemon, 0).await.0, StatusCode::OK);
    }
}
