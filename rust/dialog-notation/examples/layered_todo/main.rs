//! Run with cargo run -p dialog-notation --example layered_todo.
#[cfg(target_arch = "wasm32")]
fn main() {}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    native::serve().await
}

#[cfg(not(target_arch = "wasm32"))]
mod native {
    use anyhow::{Context, Result, bail, ensure};
    use axum::{
        Json, Router,
        extract::State,
        http::StatusCode,
        response::Html,
        routing::{get, post},
    };
    use dialog_corpus::Value;
    use dialog_notation::{Analyzer, Checked, Step, Syntax, check, stage};
    use serde_json::{Value as JsonValue, json};
    use tokio::sync::{mpsc, oneshot};

    const DOCUMENT: &str = include_str!("../../tests/fixtures/layered-todo.clj");
    type Request = (JsonValue, oneshot::Sender<Result<JsonValue>>);
    fn checked(analyzer: &mut Analyzer, source: &str) -> Result<Checked> {
        let document = check(analyzer, source);
        if let Some(error) = document.refusals().next() {
            bail!("{}", error.message);
        }
        Ok(document)
    }

    fn action(input: &JsonValue) -> Result<Option<String>> {
        let field = |name: &str| -> Result<&str> {
            let text = input[name].as_str().context("missing text field")?;
            ensure!(
                !text.is_empty() && text.len() <= 200,
                "enter 1–200 characters"
            );
            Ok(text)
        };
        let layer = || -> Result<&str> {
            let name = field("layer")?;
            ensure!(
                name == "memory:"
                    || name.strip_prefix("memory:").is_some_and(|s| !s.is_empty()
                        && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')),
                "invalid layer"
            );
            Ok(name)
        };
        Ok(match field("action")? {
            "read" => None,
            "create" => {
                let id = layer()?;
                ensure!(id != "memory:", "Base already exists");
                Some(format!(
                    "(:todo/create-layer! {{:layer {id} :label {} :tint \"violet\"}})",
                    serde_json::to_string(field("label")?)?
                ))
            }
            "select" => Some(format!("(:todo/select-layer! {{:layer {}}})", layer()?)),
            "rename" => Some(format!(
                "(:todo/rename! {{:item todo:milk :title {}}})",
                serde_json::to_string(field("title")?)?
            )),
            _ => bail!("unknown action"),
        })
    }

    fn row(row: Syntax) -> Result<JsonValue> {
        let params = row.operand().context("expected a view row")?;
        let id = params
            .items
            .first()
            .context("missing row entity")?
            .to_string();
        let record = params
            .terms
            .values()
            .next()
            .context("missing view record")?;
        let Syntax::Map(fields) = record else {
            bail!("expected record: {row}")
        };
        let markup = fields
            .iter()
            .find(|(key, _)| key == &Syntax::Reference("html".into()))
            .context("missing markup")?;
        let Syntax::Tuple(nodes) = &markup.1 else {
            bail!("expected markup: {row}")
        };
        let Some(Syntax::Constant(Value::String(label))) = nodes.last() else {
            bail!("missing label: {row}")
        };
        Ok(json!({"id":id,"label":label}))
    }

    async fn request(
        State(queue): State<mpsc::Sender<Request>>,
        Json(input): Json<JsonValue>,
    ) -> Result<Json<JsonValue>, (StatusCode, String)> {
        let (send, receive) = oneshot::channel();
        queue
            .send((input, send))
            .await
            .map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "notebook stopped".into()))?;
        receive
            .await
            .map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "notebook stopped".into()))?
            .map(Json)
            .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))
    }

    pub async fn serve() -> Result<()> {
        let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
        let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let doc = checked(&mut analyzer, DOCUMENT)?;
        dialog_notation::apply(&branch, &doc, &env).await?;
        let stack = branch.stack().perform(&env).await?;

        let mut views = Vec::new();
        for step in doc.steps() {
            if let Step::Query(query) = step {
                let mut view = stack.subscription(query.select.clone());
                if let Some(rule) = &query.rule {
                    view = view.with(rule);
                }
                views.push((query, view));
            }
        }
        ensure!(views.len() == 2, "expected two view selections");
        let initial = checked(&mut analyzer, "(:todo/select-layer! {:layer :memory})")?;
        let (tx, _) = stage(stack.transaction(), &initial, &env).await?;
        tx.commit().publish().perform(&env).await?;
        branch.refresh(&env).await?;
        let (queue, mut inbox) = mpsc::channel::<Request>(16);
        let routes = Router::new()
            .route("/", get(|| async { Html(include_str!("index.html")) }))
            .route("/notebook.clj", get(|| async { DOCUMENT }))
            .route("/api", post(request))
            .with_state(queue);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:8796").await?;
        tokio::spawn(async move { axum::serve(listener, routes).await.expect("serve notebook") });
        let mut state = [Vec::new(), Vec::new()];
        while let Some((input, reply)) = inbox.recv().await {
            let result = async {
                if let Some(source) = action(&input)? {
                    let doc = checked(&mut analyzer, &source)?;
                    let (tx, _) = stage(stack.transaction(), &doc, &env).await?;
                    tx.commit().publish().perform(&env).await?;
                    branch.refresh(&env).await?;
                }
                for ((query, view), rows) in views.iter_mut().zip(&mut state) {
                    if view.poll(&env).await?.is_some() {
                        *rows = view
                            .results()
                            .iter()
                            .map(|r| row(query.row(r)?))
                            .collect::<Result<Vec<_>>>()?;
                    }
                }
                Ok(json!({"layers":state[0],"todos":state[1]}))
            }
            .await;
            let _ = reply.send(result);
        }
        Ok(())
    }
}
