//! The layered todo notebook (`tests/fixtures/layered-todo.clj`) in a
//! browser.
//!
//! ```sh
//! cargo run -p dialog-notation --example layered_todo
//! # then open http://127.0.0.1:8796/
//! ```
//!
//! The server is a generic host of a notebook whose page is its views
//! (`host.rs`): it keeps every view the document selects standing on a
//! stack, draws each one's markup with `dialog-html`'s wire host, and
//! sends the page the ops. The page (`index.html`) applies them with
//! `dialog-html`'s applier (`dialog_html::wire::APPLIER`) and sends back
//! a `Fired` for each control used; the host turns it into the send the
//! control's handler holds. Neither knows what the notebook is about.
//!
//! The repository is kept on the filesystem, under `TODO_DIR`, or
//! `dialog-layered-todo` in the system's temporary directory; the
//! directory is printed at start. Layers and todos survive a restart.
//! `TODO_FRESH=1` starts clean, removing the directory first. The
//! document is installed the first time a directory is used, and only
//! read after. `TODO_PORT` picks another port.
//!
//! A handler in a view cannot read what was typed into a field yet (the
//! named event declaration of `design/views/event-bindings.md`, §1, is
//! not built), so the page also has a command field, which sends what is
//! typed into it as notation, checked against the notebook as any send
//! is: that is how a todo gets a title and a layer a name.

#[cfg(target_arch = "wasm32")]
fn main() {}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    native::serve().await
}

#[cfg(not(target_arch = "wasm32"))]
#[allow(dead_code)]
mod host;

#[cfg(not(target_arch = "wasm32"))]
mod store;

#[cfg(not(target_arch = "wasm32"))]
mod native {
    use std::path::PathBuf;

    use anyhow::{Context, Result};
    use axum::{
        Json, Router,
        extract::{Query, State},
        http::{StatusCode, header},
        response::{Html, IntoResponse, Response},
        routing::{get, post},
    };
    use dialog_html::Fired;
    use serde_json::{Value as JsonValue, json};
    use tokio::sync::{mpsc, oneshot};

    use super::host::{Frame, Host};

    /// The notebook this example hosts. The host reads nothing else of it.
    const DOCUMENT: &str = include_str!("../../tests/fixtures/layered-todo.clj");

    /// What the page asks of the notebook.
    enum Ask {
        /// The page as drawn now.
        Frame,
        /// A control was used on the page drawn in `generation`.
        Fired { generation: u64, fired: Fired },
        /// Notation typed into the command field.
        Send(String),
    }

    type Request = (Ask, oneshot::Sender<Result<Frame>>);

    fn frame(frame: &Frame) -> Result<JsonValue> {
        Ok(json!({ "generation": frame.generation, "ops": serde_json::to_value(&frame.ops)? }))
    }

    async fn ask(queue: &mpsc::Sender<Request>, asked: Ask) -> Response {
        let (send, receive) = oneshot::channel();
        if queue.send((asked, send)).await.is_err() {
            return (StatusCode::SERVICE_UNAVAILABLE, "the notebook stopped").into_response();
        }
        match receive.await {
            Ok(Ok(drawn)) => match frame(&drawn) {
                Ok(body) => Json(body).into_response(),
                Err(error) => {
                    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response()
                }
            },
            Ok(Err(error)) => (StatusCode::BAD_REQUEST, format!("{error:#}")).into_response(),
            Err(_) => (StatusCode::SERVICE_UNAVAILABLE, "the notebook stopped").into_response(),
        }
    }

    /// The page drawn now, or nothing where it is still the generation
    /// the page has.
    async fn current(
        State(queue): State<mpsc::Sender<Request>>,
        Query(after): Query<std::collections::HashMap<String, String>>,
    ) -> Response {
        let response = ask(&queue, Ask::Frame).await;
        let Some(seen) = after.get("after").and_then(|seen| seen.parse::<u64>().ok()) else {
            return response;
        };
        // A page polling for change is told only of a newer drawing.
        let (parts, body) = response.into_parts();
        let bytes = match axum::body::to_bytes(body, usize::MAX).await {
            Ok(bytes) => bytes,
            Err(error) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response();
            }
        };
        let generation = serde_json::from_slice::<JsonValue>(&bytes)
            .ok()
            .and_then(|drawn| drawn["generation"].as_u64());
        if generation == Some(seen) {
            return StatusCode::NO_CONTENT.into_response();
        }
        Response::from_parts(parts, axum::body::Body::from(bytes))
    }

    async fn fired(
        State(queue): State<mpsc::Sender<Request>>,
        Json(input): Json<JsonValue>,
    ) -> Response {
        let generation = input["generation"].as_u64();
        let fired = serde_json::from_value::<Fired>(input["fired"].clone());
        match (generation, fired) {
            (Some(generation), Ok(fired)) => ask(&queue, Ask::Fired { generation, fired }).await,
            _ => (StatusCode::BAD_REQUEST, "expected {generation, fired}").into_response(),
        }
    }

    async fn send(State(queue): State<mpsc::Sender<Request>>, source: String) -> Response {
        ask(&queue, Ask::Send(source)).await
    }

    /// The directory the repository is kept under.
    fn directory() -> PathBuf {
        std::env::var_os("TODO_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| std::env::temp_dir().join("dialog-layered-todo"))
    }

    pub async fn serve() -> Result<()> {
        let root = directory();
        if std::env::var("TODO_FRESH").is_ok_and(|fresh| fresh == "1") && root.exists() {
            std::fs::remove_dir_all(&root)
                .with_context(|| format!("removing {}", root.display()))?;
            println!("started clean: removed {}", root.display());
        }
        std::fs::create_dir_all(&root)?;
        println!("notebook kept in {}", root.display());
        // The document is installed once per directory; after, the
        // branch holds it and it is only read.
        let installed = root.join("installed");
        let install = !installed.exists();
        let (env, branch) = super::store::open(&root).await?;
        let mut host = Host::open(branch, DOCUMENT, install, &env).await?;
        if install {
            std::fs::write(&installed, DOCUMENT)?;
        } else if std::fs::read_to_string(&installed)? != DOCUMENT {
            println!(
                "the notebook changed since this directory was made; run with TODO_FRESH=1 to \
                 install it again"
            );
        }

        let (queue, mut inbox) = mpsc::channel::<Request>(16);
        let routes = Router::new()
            .route("/", get(|| async { Html(include_str!("index.html")) }))
            .route(
                "/applier.js",
                get(|| async {
                    (
                        [(header::CONTENT_TYPE, "text/javascript")],
                        dialog_html::wire::APPLIER,
                    )
                }),
            )
            .route("/notebook.clj", get(|| async { DOCUMENT }))
            .route("/frame", get(current))
            .route("/fired", post(fired))
            .route("/send", post(send))
            .with_state(queue);
        let port = std::env::var("TODO_PORT")
            .unwrap_or_else(|_| "8796".into())
            .parse::<u16>()?;
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
        println!("open http://127.0.0.1:{port}/");
        tokio::spawn(async move { axum::serve(listener, routes).await.expect("serve notebook") });
        while let Some((asked, reply)) = inbox.recv().await {
            let result = match asked {
                Ask::Frame => Ok(()),
                Ask::Fired { generation, fired } => host.fire(generation, &fired, &env).await,
                Ask::Send(source) => host.send(&source, &env).await,
            };
            let _ = reply.send(result.map(|()| host.frame().clone()));
        }
        Ok(())
    }
}
