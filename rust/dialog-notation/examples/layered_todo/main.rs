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

    fn action(input: &JsonValue, rank: usize) -> Result<Option<String>> {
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
        let item = || -> Result<&str> {
            let id = input
                .get("item")
                .map_or(Some("todo:milk"), JsonValue::as_str)
                .context("invalid todo")?;
            ensure!(
                id.len() <= 100
                    && id
                        .strip_prefix("todo:")
                        .is_some_and(|suffix| !suffix.is_empty()
                            && suffix
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b == b'-')),
                "invalid todo"
            );
            Ok(id)
        };
        Ok(match field("action")? {
            "read" => None,
            "create" => {
                let id = layer()?;
                ensure!(id != "memory:", "Base already exists");
                Some(format!(
                    "(:todo/create-layer! {{:layer {id} :label {} :rank {rank}}})",
                    serde_json::to_string(field("label")?)?
                ))
            }
            "select" => Some(format!("(:todo/select-layer! {{:layer {}}})", layer()?)),
            "rename" => Some(format!(
                "(:todo/rename! {{:item {} :title {}}})",
                item()?,
                serde_json::to_string(field("title")?)?
            )),
            "check" => Some(format!(
                "(:todo/check! {{:item {} :done {}}})",
                item()?,
                input["done"]
                    .as_bool()
                    .context("missing completion state")?
            )),
            "show" => Some(format!(
                "(:todo/show-layer! {{:layer {} :visible {}}})",
                layer()?,
                input["visible"].as_bool().context("missing visibility")?
            )),
            _ => bail!("unknown action"),
        })
    }

    fn row(row: Syntax) -> Result<JsonValue> {
        let params = row.operand().context("expected a view row")?;
        let subject = params.items.first().context("missing row entity")?;
        let Syntax::Constant(Value::Entity(id)) = subject else {
            bail!("invalid row subject")
        };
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
        let mut result = json!({"id":id.as_str(),"label":label});
        if let Some(Syntax::Map(attrs)) = nodes.get(1) {
            for (key, value) in attrs {
                if let Syntax::Reference(name) = key {
                    result[name] = match value {
                        Syntax::Constant(Value::Boolean(b)) => json!(b),
                        Syntax::Constant(Value::Entity(e)) => json!(e.as_str()),
                        _ => json!(value.to_string()),
                    };
                }
            }
        }
        Ok(result)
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
        ensure!(
            views.len() == 3,
            "expected sidebar, titles and completed items"
        );
        // Apply the same commands a user would issue, in edit order.
        for source in [
            "(:todo/show-layer! {:layer :memory :visible true})",
            "(:todo/select-layer! {:layer :memory})",
            r#"(:todo/rename! {:item todo:coffee :title "Buy coffee"})"#,
            r#"(:todo/create-layer! {:layer memory:draft :label "Draft" :rank 1})"#,
            "(:todo/select-layer! {:layer memory:draft})",
            r#"(:todo/rename! {:item todo:milk :title "Oat milk"})"#,
            r#"(:todo/rename! {:item todo:bread :title "Pick up bread"})"#,
            r#"(:todo/create-layer! {:layer memory:review :label "Review" :rank 2})"#,
            "(:todo/select-layer! {:layer memory:review})",
            r#"(:todo/rename! {:item todo:tea :title "Choose tea"})"#,
            "(:todo/check! {:item todo:coffee :done true})",
            "(:todo/select-layer! {:layer :memory})",
        ] {
            let command = checked(&mut analyzer, source)?;
            let (tx, _) = stage(stack.transaction(), &command, &env).await?;
            tx.commit()
                .publish()
                .perform(&env)
                .await
                .with_context(|| format!("applying {source}"))?;
            branch.refresh(&env).await?;
            for (_, view) in &mut views {
                view.poll(&env).await?;
            }
        }
        let (queue, mut inbox) = mpsc::channel::<Request>(16);
        let routes = Router::new()
            .route("/", get(|| async { Html(include_str!("index.html")) }))
            .route("/notebook.clj", get(|| async { DOCUMENT }))
            .route("/api", post(request))
            .with_state(queue);
        let port = std::env::var("TODO_PORT")
            .unwrap_or_else(|_| "8796".into())
            .parse::<u16>()?;
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
        tokio::spawn(async move { axum::serve(listener, routes).await.expect("serve notebook") });
        let mut state = [Vec::new(), Vec::new(), Vec::new()];
        let mut selected = String::from("memory:");
        let mut next_rank = 3;
        while let Some((input, reply)) = inbox.recv().await {
            let result = async {
                if let Some(source) = action(&input, next_rank)? {
                    let doc = checked(&mut analyzer, &source)?;
                    let (tx, _) = stage(stack.transaction(), &doc, &env).await?;
                    tx.commit().publish().perform(&env).await?;
                    branch.refresh(&env).await?;
                    if input["action"] == "create" { next_rank += 1; }
                    if input["action"] == "select" { selected = input["layer"].as_str().unwrap().into(); }
                }
                for (index, ((query, view), rows)) in views.iter_mut().zip(&mut state).enumerate() {
                    if view.poll(&env).await?.is_some() || rows.is_empty() {
                        *rows = view
                            .results()
                            .iter()
                            .map(|r| {
                                let answer = query.row(r)?;
                                if index == 2 {
                                    let id = answer
                                        .operand()
                                        .and_then(|p| p.items.first())
                                        .context("missing completed item")?;
                                    Ok(json!(id.to_string()))
                                } else {
                                    row(answer)
                                }
                            })
                            .collect::<Result<Vec<_>>>()?;
                    }
                }
                Ok(json!({"layers":state[0],"todos":state[1],"completed":state[2],"selected":selected}))
            }
            .await;
            let _ = reply.send(result);
        }
        Ok(())
    }
}
