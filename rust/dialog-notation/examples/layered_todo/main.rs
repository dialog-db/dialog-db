//! The layered todo notebook (`tests/fixtures/layered-todo.clj`) in a
//! browser.
//!
//! ```sh
//! cargo run -p dialog-notation --example layered_todo
//! # then open http://127.0.0.1:8796/
//! ```
//!
//! The server is a generic host of a notebook whose page is a view
//! (`host.rs`): it keeps the view the document selects standing on a
//! stack, as the engine maintains it, and streams the page the ops of
//! each change. The page (`index.html`) applies them with `dialog-html`'s
//! applier (`dialog_html::wire::APPLIER`) and sends back a `Fired` for
//! each control used, with what the control's binding reads off the event:
//! the text typed into a field, whether a box is ticked. The host builds
//! the command the binding posts and sends it. Neither knows what the
//! notebook is about.
//!
//! The repository is kept on the filesystem, under `TODO_DIR`, or
//! `dialog-layered-todo` in the system's temporary directory; the
//! directory is printed at start. Layers and todos survive a restart.
//! `TODO_FRESH=1` starts clean, removing the directory first. The
//! document is installed the first time a directory is used, and only
//! read after. `TODO_PORT` picks another port.
//!
//! The page also has a field that sends what is typed into it as
//! notation, checked against the notebook as any send is: a way to look
//! into a running notebook, which nothing on the page needs.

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
    use std::collections::HashMap;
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

    use super::host::{At, Host, HostError, Since};

    /// The notebook this example hosts. The host reads nothing else of it.
    const DOCUMENT: &str = include_str!("../../tests/fixtures/layered-todo.clj");

    /// The notebook's stylesheet: how it looks, over the classes its views
    /// write. The host serves it and reads nothing of it.
    const STYLESHEET: &str = include_str!("../../tests/fixtures/layered-todo.css");

    /// What the page asks of the notebook. Each is answered with the ops
    /// the page applies next.
    enum Ask {
        /// Nothing but those ops.
        Since(At),
        /// A control was used.
        Fired(At, Fired),
        /// Notation typed into the page's field.
        Notation(At, String),
    }

    type Request = (Ask, oneshot::Sender<(Since, Option<String>)>);

    async fn ask(queue: &mpsc::Sender<Request>, asked: Ask) -> Response {
        let (send, receive) = oneshot::channel();
        if queue.send((asked, send)).await.is_err() {
            return (StatusCode::SERVICE_UNAVAILABLE, "the notebook stopped").into_response();
        }
        match receive.await {
            // Refused: the page is told why, and given the ops that put it
            // back as the notebook holds it, so a box it ticked is
            // unticked again.
            Ok((answered, Some(refused))) => (
                StatusCode::CONFLICT,
                Json(json!({ "refused": refused, "since": answered.json() })),
            )
                .into_response(),
            Ok((answered, None)) if answered.ops.is_empty() => {
                StatusCode::NO_CONTENT.into_response()
            }
            Ok((answered, None)) => Json(answered.json()).into_response(),
            Err(_) => (StatusCode::SERVICE_UNAVAILABLE, "the notebook stopped").into_response(),
        }
    }

    /// Where a page stands, as its request says: a page that says nothing
    /// holds nothing.
    fn at(input: &HashMap<String, JsonValue>) -> At {
        At::of(input.get("nonce"), input.get("after"))
    }

    async fn ops(
        State(queue): State<mpsc::Sender<Request>>,
        Query(input): Query<HashMap<String, JsonValue>>,
    ) -> Response {
        ask(&queue, Ask::Since(at(&input))).await
    }

    async fn fired(
        State(queue): State<mpsc::Sender<Request>>,
        Json(input): Json<HashMap<String, JsonValue>>,
    ) -> Response {
        match input
            .get("fired")
            .map(|fired| serde_json::from_value::<Fired>(fired.clone()))
        {
            Some(Ok(fired)) => ask(&queue, Ask::Fired(at(&input), fired)).await,
            Some(Err(error)) => (StatusCode::BAD_REQUEST, error.to_string()).into_response(),
            None => (StatusCode::BAD_REQUEST, "expected {nonce, after, fired}").into_response(),
        }
    }

    async fn send(
        State(queue): State<mpsc::Sender<Request>>,
        Json(input): Json<HashMap<String, JsonValue>>,
    ) -> Response {
        match input.get("source").and_then(JsonValue::as_str) {
            Some(source) => ask(&queue, Ask::Notation(at(&input), source.to_string())).await,
            None => (StatusCode::BAD_REQUEST, "expected {nonce, after, source}").into_response(),
        }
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
            .route(
                "/notebook.css",
                get(|| async { ([(header::CONTENT_TYPE, "text/css")], STYLESHEET) }),
            )
            .route("/ops", get(ops))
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
            let (at, done) = match asked {
                Ask::Since(at) => (at, Ok(Vec::new())),
                Ask::Fired(at, fired) => (at, host.fire(at, &fired, &env).await),
                Ask::Notation(at, source) => (at, host.send(&source, &env).await),
            };
            // A write that landed is no refusal, even where the view could
            // not be kept after it: the page is sent the stream again.
            let (refused, restart) = match done {
                Ok(_) => (None, false),
                Err(error) => match error.downcast_ref::<HostError>() {
                    Some(HostError::Unkept(_)) => (None, true),
                    _ => (Some(format!("{error:#}")), true),
                },
            };
            // A refused page is sent the stream from its start: what it
            // shows is put back as the notebook holds it.
            let answered = match restart {
                true => host.since(0, 0),
                false => host.since(at.nonce, at.after),
            };
            let _ = reply.send((answered, refused));
        }
        Ok(())
    }
}
