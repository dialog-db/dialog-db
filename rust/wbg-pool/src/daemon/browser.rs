//! Headless Chrome ownership and a minimal Chrome DevTools Protocol client.
//! Only three CDP operations are needed: create a tab that behaves as the
//! focused one, close a tab, and (on timeout) scrape the harness output out
//! of a wedged page.

use anyhow::{anyhow, bail, Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncBufReadExt;
use tokio::sync::{broadcast, mpsc, oneshot, Mutex};

/// Process group of the running browser, if any. The daemon's shutdown
/// watchdog runs on a plain thread with no access to async state, so it
/// needs a way to take the browser down without going through [`Browser`].
static BROWSER_GROUP: AtomicI32 = AtomicI32::new(0);

/// Kills the browser and everything it spawned, from anywhere, without the
/// async runtime. Safe to call when no browser is running.
// Predates the no-unsafe rule (.claude/rules/no-unsafe.md); do not add more.
#[allow(unsafe_code)]
pub fn kill_browser_group() {
    let group = BROWSER_GROUP.swap(0, Ordering::SeqCst);
    if group > 0 {
        unsafe { libc::killpg(group, libc::SIGKILL) };
    }
}

pub struct BrowserPool {
    profile_dir: PathBuf,
    inner: Mutex<Option<Browser>>,
    crashes: broadcast::Sender<String>,
}

impl BrowserPool {
    pub fn new(profile_dir: PathBuf) -> Self {
        BrowserPool {
            profile_dir,
            inner: Mutex::new(None),
            crashes: broadcast::Sender::new(256),
        }
    }

    /// Opens a tab at `url`, relaunching the browser once if the previous
    /// instance died.
    pub async fn create_tab(&self, url: &str) -> Result<String> {
        let mut inner = self.inner.lock().await;
        for attempt in 0..2 {
            if inner.is_none() {
                *inner = Some(Browser::launch(&self.profile_dir, self.crashes.clone()).await?);
            }
            let browser = inner.as_ref().unwrap();
            match open_tab(&browser.cdp, url).await {
                Ok(target_id) => return Ok(target_id),
                Err(error) if attempt == 0 && !browser.cdp.is_alive() => {
                    let _ = error;
                    if let Some(mut browser) = inner.take() {
                        browser.kill().await;
                    }
                }
                Err(error) => return Err(error),
            }
        }
        bail!("failed to create a browser tab after relaunching the browser")
    }

    pub async fn close_tab(&self, target_id: &str) {
        let inner = self.inner.lock().await;
        if let Some(browser) = inner.as_ref() {
            let _ = browser
                .cdp
                .call("Target.closeTarget", json!({ "targetId": target_id }), None)
                .await;
        }
    }

    /// Opens a tab at `url` from the page in `opener`, so that the two can
    /// reach each other: a keeper hands its compiled module to a test's tab
    /// (see [`keepers`](super::keepers)).
    ///
    /// Whether the page did is not certain when this fails: one that wakes
    /// late still opens its tab.
    pub async fn open_from(&self, opener: &str, url: &str) -> Result<()> {
        let cdp = self.client().await?;
        open_tab_from(&cdp, opener, url).await
    }

    /// The tab a page opened at `url`, given focus as every test's tab is.
    pub async fn opened_at(&self, url: &str) -> Result<String> {
        let cdp = self.client().await?;
        tab_opened_at(&cdp, url).await
    }

    /// The tabs whose renderer process goes away from now on, by target id.
    pub fn crashes(&self) -> broadcast::Receiver<String> {
        self.crashes.subscribe()
    }

    /// The connection to the running browser, for a call that may wait on a
    /// page: one that no longer answers then holds up nobody else.
    async fn client(&self) -> Result<CdpClient> {
        let inner = self.inner.lock().await;
        let browser = inner.as_ref().context("browser is not running")?;
        Ok(browser.cdp.clone())
    }

    /// Reads `#output` / `#console_output` from a page that never reported,
    /// so a timed-out test still surfaces whatever the harness printed.
    pub async fn scrape_output(&self, target_id: &str) -> Result<(String, String)> {
        let cdp = self.client().await?;
        let session = cdp
            .call(
                "Target.attachToTarget",
                json!({ "targetId": target_id, "flatten": true }),
                None,
            )
            .await?;
        let session_id = session
            .get("sessionId")
            .and_then(Value::as_str)
            .context("Target.attachToTarget returned no sessionId")?
            .to_string();

        let expression = "JSON.stringify({\
             output: (document.getElementById('output') || {}).textContent || '',\
             console_output: (document.getElementById('console_output') || {}).textContent || ''\
         })";
        let evaluated = cdp
            .call(
                "Runtime.evaluate",
                json!({ "expression": expression, "returnByValue": true }),
                Some(&session_id),
            )
            .await?;
        let raw = evaluated
            .pointer("/result/value")
            .and_then(Value::as_str)
            .context("Runtime.evaluate returned no value")?;
        let parsed: Value = serde_json::from_str(raw)?;
        let output = parsed
            .get("output")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let console_output = parsed
            .get("console_output")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        Ok((output, console_output))
    }

    pub async fn kill(&self) {
        let mut inner = self.inner.lock().await;
        if let Some(mut browser) = inner.take() {
            browser.kill().await;
        }
    }
}

/// Opens a tab at `url` that behaves as the focused one, whatever tabs are
/// open beside it.
///
/// Every test owns a tab and many are open at once. Chrome treats only the
/// latest as focused: in the others `document.hasFocus()` is false, focus
/// events do not fire, and rendering opportunities such as `ResizeObserver`
/// delivery are held back. A test that depends on any of those passes alone
/// and fails or hangs in a full run. CDP's focus emulation makes each page
/// act as the focused, active one, without running the tabs one at a time.
///
/// A tab that cannot be given focus is closed and the failure returned: a
/// test left to run without it would fail for a reason its output does not
/// show.
async fn open_tab(cdp: &CdpClient, url: &str) -> Result<String> {
    let created = cdp
        .call("Target.createTarget", json!({ "url": url }), None)
        .await?;
    let target_id = created
        .get("targetId")
        .and_then(Value::as_str)
        .context("Target.createTarget returned no targetId")?
        .to_string();

    if let Err(error) = focus_tab(cdp, &target_id).await {
        let _ = cdp
            .call("Target.closeTarget", json!({ "targetId": target_id }), None)
            .await;
        return Err(error.context("failed to give a test's tab focus"));
    }
    Ok(target_id)
}

/// How long a keeper's page has to open a tab before it is taken for dead and
/// replaced. One replaced though it lives costs compiling its module again.
const ANSWERS_WITHIN: Duration = Duration::from_secs(5);

/// Opens a tab at `url` with `window.open` in the page of `opener`.
async fn open_tab_from(cdp: &CdpClient, opener: &str, url: &str) -> Result<()> {
    let session = attach(cdp, opener).await?;
    // A page whose renderer died answers nothing, so it is not given the
    // time a call has.
    let opened = tokio::time::timeout(
        ANSWERS_WITHIN,
        cdp.call(
            "Runtime.evaluate",
            json!({
                "expression": format!("window.open({}, '_blank') !== null", json!(url)),
                "userGesture": true,
                "returnByValue": true,
            }),
            Some(&session),
        ),
    )
    .await
    .context("the keeper page does not answer")
    .flatten();
    let _ = cdp
        .call(
            "Target.detachFromTarget",
            json!({ "sessionId": session }),
            None,
        )
        .await;
    if opened?.pointer("/result/value") != Some(&Value::Bool(true)) {
        bail!("the keeper page could not open a tab");
    }
    Ok(())
}

/// The tab at `url`, given focus as [`open_tab`] does.
///
/// The browser does not say which tab a page opened, so it is looked for by
/// its address, which no other tab has.
async fn tab_opened_at(cdp: &CdpClient, url: &str) -> Result<String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let target_id = loop {
        let targets = cdp.call("Target.getTargets", json!({}), None).await?;
        let found = targets
            .get("targetInfos")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .find(|target| target.get("url").and_then(Value::as_str) == Some(url))
            .and_then(|target| target.get("targetId"))
            .and_then(Value::as_str);
        if let Some(found) = found {
            break found.to_string();
        }
        if tokio::time::Instant::now() > deadline {
            bail!("a test's tab did not open");
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };

    if let Err(error) = focus_tab(cdp, &target_id).await {
        let _ = cdp
            .call("Target.closeTarget", json!({ "targetId": target_id }), None)
            .await;
        return Err(error.context("failed to give a test's tab focus"));
    }
    Ok(target_id)
}

/// Turns focus emulation on for a tab. The session it attaches for that is
/// the tab's to keep: Chrome ends it when the tab closes, and the client
/// holds nothing per session.
async fn focus_tab(cdp: &CdpClient, target_id: &str) -> Result<()> {
    let session = attach(cdp, target_id).await?;
    cdp.call(
        "Emulation.setFocusEmulationEnabled",
        json!({ "enabled": true }),
        Some(&session),
    )
    .await?;
    Ok(())
}

/// Attaches to a tab and gives the session that calls to it name.
async fn attach(cdp: &CdpClient, target_id: &str) -> Result<String> {
    let session = cdp
        .call(
            "Target.attachToTarget",
            json!({ "targetId": target_id, "flatten": true }),
            None,
        )
        .await?;
    Ok(session
        .get("sessionId")
        .and_then(Value::as_str)
        .context("Target.attachToTarget returned no sessionId")?
        .to_string())
}

struct Browser {
    child: tokio::process::Child,
    cdp: CdpClient,
}

impl Browser {
    // Predates the no-unsafe rule (.claude/rules/no-unsafe.md); do not add more.
    #[allow(unsafe_code)]
    async fn launch(profile_dir: &PathBuf, crashes: broadcast::Sender<String>) -> Result<Browser> {
        let binary = find_browser()?;
        std::fs::create_dir_all(profile_dir)?;

        let mut command = tokio::process::Command::new(&binary);
        command
            .arg("--headless")
            .arg("--remote-debugging-port=0")
            .arg(format!("--user-data-dir={}", profile_dir.display()))
            .arg("--no-first-run")
            .arg("--no-default-browser-check")
            .arg("--disable-background-networking")
            .arg("--disable-gpu")
            .arg("--disable-dev-shm-usage")
            // Every run lives on its own origin, which would normally give
            // each test its own partition of the HTTP cache and compiled-code
            // cache and force the wasm module to be refetched and recompiled
            // per test. Assets are served from one fixed origin
            // (assets.localhost), and these flags let all test origins share
            // its cache entries. Site-isolation origin locks also key the
            // compiled-code cache, hence the last flag; test code is trusted,
            // so relaxing cross-tab process isolation is an acceptable trade.
            .arg("--disable-features=SplitCacheByNetworkIsolationKey,SplitCodeCacheByNetworkIsolationKey,SplitHttpCacheByNetworkIsolationKey")
            .arg("--disable-site-isolation-trials")
            // Only compile the wasm functions a test actually calls; a
            // single test typically touches a small fraction of a large
            // debug-build module.
            .arg("--js-flags=--wasm-lazy-compilation");

        let is_root = unsafe { libc::geteuid() } == 0;
        if is_root || std::env::var_os("WBG_POOL_NO_SANDBOX").is_some() {
            command.arg("--no-sandbox");
        }
        if let Ok(extra) = std::env::var("WBG_POOL_BROWSER_ARGS") {
            for arg in extra.split_whitespace() {
                command.arg(arg);
            }
        }
        command.arg("about:blank");

        command
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            // Chrome's renderers, GPU process and zygote are its children,
            // and a renderer wedged in a runaway test loop never services
            // the IPC teardown that is supposed to stop it. Putting the
            // browser in its own process group lets `kill` reach the whole
            // tree instead of leaving orphans behind burning cores.
            .process_group(0)
            .kill_on_drop(true);

        let mut child = command
            .spawn()
            .with_context(|| format!("failed to launch browser {}", binary.display()))?;
        let group = child.id().unwrap_or_default() as i32;

        let stderr = child.stderr.take().context("browser stderr not piped")?;
        let mut lines = tokio::io::BufReader::new(stderr).lines();
        // Keep the browser's own diagnostics so a failed launch reports why
        // Chrome exited (a missing library, a sandbox it could not enter, ...)
        // instead of just "exited before printing its DevTools address".
        let mut log = String::new();
        let ws_url = tokio::time::timeout(Duration::from_secs(30), async {
            while let Some(line) = lines.next_line().await? {
                if let Some(index) = line.find("DevTools listening on ") {
                    return Ok::<_, anyhow::Error>(
                        line[index + "DevTools listening on ".len()..]
                            .trim()
                            .to_string(),
                    );
                }
                log.push_str(&line);
                log.push('\n');
            }
            let detail = log.trim_end();
            if detail.is_empty() {
                bail!("browser exited before printing its DevTools address")
            }
            bail!("browser exited before printing its DevTools address:\n{detail}")
        })
        .await
        .context("timed out waiting for the browser DevTools address")??;

        // Keep draining stderr so the browser never blocks on a full pipe.
        tokio::spawn(async move { while lines.next_line().await.ok().flatten().is_some() {} });

        let cdp = CdpClient::connect(&ws_url, crashes).await?;
        // The browser tells of a tab's crash only to who watches the tabs.
        cdp.call(
            "Target.setDiscoverTargets",
            json!({ "discover": true }),
            None,
        )
        .await?;
        // Only published once the browser is fully up: every earlier return
        // drops `child`, which kills it (`kill_on_drop`), and a stale group
        // recorded here could later name an unrelated recycled pid.
        BROWSER_GROUP.store(group, Ordering::SeqCst);
        Ok(Browser { child, cdp })
    }

    async fn kill(&mut self) {
        kill_browser_group();
        let _ = self.child.start_kill();
        // Reaping goes through the runtime's signal driver; if that is not
        // making progress the daemon must still be able to exit, so this
        // wait is bounded. The browser is already dead either way.
        let _ = tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await;
    }
}

fn find_browser() -> Result<PathBuf> {
    for var in ["WBG_POOL_BROWSER", "CHROME"] {
        if let Ok(path) = std::env::var(var) {
            if !path.is_empty() {
                return Ok(PathBuf::from(path));
            }
        }
    }
    let candidates = [
        "chromium",
        "chromium-browser",
        "google-chrome",
        "google-chrome-stable",
        "chrome",
        "headless_shell",
    ];
    let path_var = std::env::var_os("PATH").unwrap_or_default();
    for dir in std::env::split_paths(&path_var) {
        for candidate in candidates {
            let full = dir.join(candidate);
            if full.is_file() {
                return Ok(full);
            }
        }
    }
    bail!(
        "no Chrome/Chromium binary found; set WBG_POOL_BROWSER or CHROME, \
         or put chromium/google-chrome on PATH"
    )
}

#[derive(Clone)]
struct CdpClient {
    tx: mpsc::Sender<CdpCall>,
    alive: Arc<AtomicBool>,
    next_id: Arc<AtomicU64>,
}

struct CdpCall {
    id: u64,
    method: String,
    params: Value,
    session_id: Option<String>,
    reply: oneshot::Sender<Result<Value>>,
}

impl CdpClient {
    async fn connect(ws_url: &str, crashes: broadcast::Sender<String>) -> Result<CdpClient> {
        let (stream, _) = tokio_tungstenite::connect_async(ws_url)
            .await
            .with_context(|| format!("failed to connect to DevTools at {ws_url}"))?;
        let (mut sink, mut source) = stream.split();

        let (tx, mut rx) = mpsc::channel::<CdpCall>(64);
        let alive = Arc::new(AtomicBool::new(true));

        let task_alive = alive.clone();
        tokio::spawn(async move {
            let mut pending: HashMap<u64, oneshot::Sender<Result<Value>>> = HashMap::new();
            loop {
                tokio::select! {
                    call = rx.recv() => {
                        let Some(call) = call else { break };
                        if !task_alive.load(Ordering::SeqCst) {
                            let _ = call.reply.send(Err(anyhow!("browser connection lost")));
                            continue;
                        }
                        let mut message = json!({
                            "id": call.id,
                            "method": call.method,
                            "params": call.params,
                        });
                        if let Some(session_id) = &call.session_id {
                            message["sessionId"] = json!(session_id);
                        }
                        match sink.send(tokio_tungstenite::tungstenite::Message::text(message.to_string())).await {
                            Ok(()) => { pending.insert(call.id, call.reply); }
                            Err(error) => {
                                task_alive.store(false, Ordering::SeqCst);
                                let _ = call.reply.send(Err(anyhow!("browser connection lost: {error}")));
                            }
                        }
                    }
                    incoming = source.next() => {
                        let text = match incoming {
                            Some(Ok(message)) => match message.into_text() {
                                Ok(text) => text,
                                Err(_) => continue,
                            },
                            // The browser went away. A closed WebSocketStream
                            // is fused: it answers every subsequent poll
                            // immediately, so the reader has to stop here
                            // rather than loop and burn a core forever.
                            _ => break,
                        };
                        let Ok(value) = serde_json::from_str::<Value>(text.as_str()) else { continue };
                        if value["method"] == "Target.targetCrashed" {
                            if let Some(target) = value["params"]["targetId"].as_str() {
                                let _ = crashes.send(target.to_string());
                            }
                            continue;
                        }
                        let Some(id) = value.get("id").and_then(Value::as_u64) else { continue };
                        if let Some(reply) = pending.remove(&id) {
                            let result = if let Some(error) = value.get("error") {
                                Err(anyhow!("CDP error: {error}"))
                            } else {
                                Ok(value.get("result").cloned().unwrap_or(Value::Null))
                            };
                            let _ = reply.send(result);
                        }
                    }
                }
            }
            task_alive.store(false, Ordering::SeqCst);
            for (_, reply) in pending.drain() {
                let _ = reply.send(Err(anyhow!("browser connection lost")));
            }
        });

        Ok(CdpClient {
            tx,
            alive,
            next_id: Arc::new(AtomicU64::new(1)),
        })
    }

    fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    async fn call(&self, method: &str, params: Value, session_id: Option<&str>) -> Result<Value> {
        let (reply_tx, reply_rx) = oneshot::channel();
        let call = CdpCall {
            id: self.next_id.fetch_add(1, Ordering::SeqCst),
            method: method.to_string(),
            params,
            session_id: session_id.map(str::to_string),
            reply: reply_tx,
        };
        self.tx
            .send(call)
            .await
            .map_err(|_| anyhow!("browser connection lost"))?;
        tokio::time::timeout(Duration::from_secs(30), reply_rx)
            .await
            .context("timed out waiting for the browser to answer a CDP call")?
            .map_err(|_| anyhow!("browser connection lost"))?
    }
}

#[cfg(test)]
mod test {
    use super::*;

    async fn connect(endpoint: &str) -> Result<CdpClient> {
        CdpClient::connect(endpoint, broadcast::Sender::new(1)).await
    }

    /// CPU time this process has burned, in milliseconds.
    // Predates the no-unsafe rule (.claude/rules/no-unsafe.md); do not add more.
    #[allow(unsafe_code)]
    fn cpu_millis() -> u128 {
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
        let millis = |time: libc::timeval| time.tv_sec as u128 * 1000 + time.tv_usec as u128 / 1000;
        millis(usage.ru_utime) + millis(usage.ru_stime)
    }

    /// Serves one WebSocket handshake and then drops the connection, the way
    /// the browser's DevTools endpoint goes away when Chrome exits.
    async fn closing_devtools_endpoint() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(tokio_tungstenite::accept_async(stream).await.unwrap());
        });
        format!("ws://{addr}")
    }

    /// A DevTools endpoint that answers each call through `answer` and
    /// records what it was asked, as `(method, params, sessionId)`.
    async fn scripted_devtools_endpoint(
        answer: fn(&str) -> Value,
    ) -> (String, Arc<std::sync::Mutex<Vec<(String, Value, Value)>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = calls.clone();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(message)) = socket.next().await {
                let Ok(text) = message.into_text() else {
                    continue;
                };
                let call: Value = serde_json::from_str(text.as_str()).unwrap();
                let method = call["method"].as_str().unwrap().to_string();
                recorded.lock().unwrap().push((
                    method.clone(),
                    call["params"].clone(),
                    call["sessionId"].clone(),
                ));
                let mut reply = answer(&method);
                reply["id"] = call["id"].clone();
                let reply = tokio_tungstenite::tungstenite::Message::text(reply.to_string());
                if socket.send(reply).await.is_err() {
                    break;
                }
            }
        });
        (format!("ws://{addr}"), calls)
    }

    #[tokio::test]
    async fn it_gives_every_tab_focus_as_it_opens() {
        let (endpoint, calls) = scripted_devtools_endpoint(|method| match method {
            "Target.createTarget" => json!({ "result": { "targetId": "tab-1" } }),
            "Target.attachToTarget" => json!({ "result": { "sessionId": "session-1" } }),
            _ => json!({ "result": {} }),
        })
        .await;
        let client = connect(&endpoint).await.unwrap();

        let target = open_tab(&client, "http://t-1.localhost/r/1/")
            .await
            .unwrap();

        assert_eq!(target, "tab-1");
        assert_eq!(
            *calls.lock().unwrap(),
            vec![
                (
                    "Target.createTarget".to_string(),
                    json!({ "url": "http://t-1.localhost/r/1/" }),
                    Value::Null,
                ),
                (
                    "Target.attachToTarget".to_string(),
                    json!({ "targetId": "tab-1", "flatten": true }),
                    Value::Null,
                ),
                (
                    "Emulation.setFocusEmulationEnabled".to_string(),
                    json!({ "enabled": true }),
                    json!("session-1"),
                ),
            ]
        );
    }

    /// The browser names no tab for a `window.open`, so the tab is the one
    /// at the address, also when it is not there at the first look.
    #[tokio::test]
    async fn it_finds_and_focuses_the_tab_a_keeper_opens() {
        static LOOKED: AtomicU64 = AtomicU64::new(0);
        let (endpoint, calls) = scripted_devtools_endpoint(|method| match method {
            "Target.attachToTarget" => json!({ "result": { "sessionId": "session-1" } }),
            "Runtime.evaluate" => json!({ "result": { "result": { "value": true } } }),
            "Target.getTargets" if LOOKED.fetch_add(1, Ordering::SeqCst) == 0 => {
                json!({ "result": { "targetInfos": [{ "targetId": "keeper", "url": "http://k/" }] } })
            }
            "Target.getTargets" => json!({ "result": { "targetInfos": [
                { "targetId": "keeper", "url": "http://k/" },
                { "targetId": "tab-1", "url": "http://t-1/" },
            ] } }),
            _ => json!({ "result": {} }),
        })
        .await;
        let client = connect(&endpoint).await.unwrap();

        open_tab_from(&client, "keeper", "http://t-1/")
            .await
            .unwrap();
        let target = tab_opened_at(&client, "http://t-1/").await.unwrap();

        assert_eq!(target, "tab-1");
        let calls = calls.lock().unwrap();
        let attached: Vec<&Value> = calls
            .iter()
            .filter(|(method, ..)| method == "Target.attachToTarget")
            .map(|(_, params, _)| &params["targetId"])
            .collect();
        assert_eq!(attached, [&json!("keeper"), &json!("tab-1")]);
        assert_eq!(
            calls.last().unwrap().0,
            "Emulation.setFocusEmulationEnabled"
        );
    }

    #[tokio::test]
    async fn it_says_so_when_a_keeper_opens_no_tab() {
        let (endpoint, _) = scripted_devtools_endpoint(|method| match method {
            "Target.attachToTarget" => json!({ "result": { "sessionId": "session-1" } }),
            "Runtime.evaluate" => json!({ "result": { "result": { "value": false } } }),
            _ => json!({ "result": {} }),
        })
        .await;
        let client = connect(&endpoint).await.unwrap();

        let error = open_tab_from(&client, "keeper", "http://t-1/")
            .await
            .unwrap_err();
        assert!(
            error.to_string().contains("could not open a tab"),
            "unexpected error: {error:#}"
        );
    }

    #[tokio::test]
    async fn it_tells_whose_process_crashed() {
        let (endpoint, _) = scripted_devtools_endpoint(|_| {
            json!({
                "method": "Target.targetCrashed",
                "params": { "targetId": "tab-1", "status": "crashed", "errorCode": 5 },
            })
        })
        .await;
        let (sender, mut crashes) = broadcast::channel(1);
        let client = CdpClient::connect(&endpoint, sender).await.unwrap();

        // The endpoint speaks only when spoken to: its answer is the event.
        let _asked = tokio::spawn(async move { client.call("any", json!({}), None).await });
        assert_eq!(crashes.recv().await.unwrap(), "tab-1");
    }

    #[tokio::test]
    async fn it_closes_a_tab_it_cannot_give_focus() {
        let (endpoint, calls) = scripted_devtools_endpoint(|method| match method {
            "Target.createTarget" => json!({ "result": { "targetId": "tab-1" } }),
            "Target.attachToTarget" => json!({ "result": { "sessionId": "session-1" } }),
            "Emulation.setFocusEmulationEnabled" => {
                json!({ "error": { "code": -32601, "message": "method not found" } })
            }
            _ => json!({ "result": {} }),
        })
        .await;
        let client = connect(&endpoint).await.unwrap();

        let error = open_tab(&client, "http://t-1.localhost/r/1/")
            .await
            .unwrap_err();

        assert!(
            format!("{error:#}").contains("failed to give a test's tab focus"),
            "unexpected error: {error:#}"
        );
        let calls = calls.lock().unwrap();
        assert_eq!(
            calls.last(),
            Some(&(
                "Target.closeTarget".to_string(),
                json!({ "targetId": "tab-1" }),
                Value::Null,
            )),
            "the tab was left open: {calls:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_reader_stops_when_the_browser_goes_away() {
        let client = connect(&closing_devtools_endpoint().await).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;

        // A closed WebSocketStream answers every poll immediately, so a
        // reader that keeps polling it pegs a core for as long as the daemon
        // lives -- which is until its idle timeout, or forever when the
        // spinning starves the shutdown path that killing the browser began.
        let before = cpu_millis();
        tokio::time::sleep(Duration::from_millis(500)).await;
        let burned = cpu_millis() - before;
        assert!(
            burned < 100,
            "the CDP reader burned {burned}ms of CPU while idle after the browser exited"
        );

        assert!(!client.is_alive());
        assert!(client
            .call("Target.createTarget", json!({}), None)
            .await
            .is_err());
    }
}
