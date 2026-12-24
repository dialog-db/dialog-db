//! A chat of 10,000 messages in a scroll box that keeps still, over a
//! real query (#1352). A prototype.
//!
//! Natively it times the steps of a scroll and prints them. As wasm it is
//! the page's own database: `spike/steady-scrolling/chat.html` loads it.

mod chat;

#[cfg(not(target_arch = "wasm32"))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    native::run().await
}

#[cfg(target_arch = "wasm32")]
fn main() {
    page::start();
}

#[cfg(not(target_arch = "wasm32"))]
mod native {
    use super::chat::{Chat, Took};
    use anyhow::Result;

    /// The median and the 95th percentile of `of` over `steps`.
    fn spread(steps: &[Took], of: impl Fn(&Took) -> f64) -> String {
        let mut took: Vec<f64> = steps.iter().map(of).collect();
        took.sort_by(f64::total_cmp);
        let at = |part: f64| took[((took.len() - 1) as f64 * part) as usize];
        format!("{:.2}/{:.2}", at(0.5), at(0.95))
    }

    fn say(name: &str, length: usize, steps: &[Took]) {
        println!(
            "{length:>6} {name:<22} whole {} check {} commit {} query {} draw {} (median/p95 ms, n={})",
            spread(steps, Took::whole),
            spread(steps, |took| took.check),
            spread(steps, |took| took.commit),
            spread(steps, |took| took.query),
            spread(steps, |took| took.draw),
            steps.len()
        );
    }

    pub async fn run() -> Result<()> {
        let length = std::env::args()
            .nth(1)
            .and_then(|length| length.parse().ok())
            .unwrap_or(10_000);
        let (mut chat, ops) = Chat::open(length).await?;
        println!("{length} messages, {} ops to open", ops.len());
        let mut near = Vec::new();
        for n in 0..100 {
            let from = length - 100 - (n * 25) % (length - 200);
            near.push(chat.scroll(from, from + 64).await?);
            chat.take();
        }
        say("window moved by 25", length, &near);
        let mut far = Vec::new();
        for n in 0..60 {
            let from = (n * 7_919) % (length - 64);
            far.push(chat.scroll(from, from + 64).await?);
            chat.take();
        }
        say("window moved far", length, &far);
        let mut posts = Vec::new();
        chat.scroll(length - 64, length).await?;
        for _ in 0..20 {
            posts.push(chat.post().await?);
            chat.take();
        }
        say("a post, window still", length, &posts);
        chat.scroll(length / 2, length / 2 + 64).await?;
        {
            let (mut query, mut posts) = (Vec::new(), Vec::new());
            for n in 0..1_000 {
                let from = 100 + (n * 7) % (length - 200);
                query.push(chat.scroll(from, from + 64).await?.query);
                if n % 10 == 9 {
                    posts.push(chat.post().await?.query);
                }
            }
            let middle = |took: &[f64]| {
                let mut took = took.to_vec();
                took.sort_by(f64::total_cmp);
                took[took.len() / 2]
            };
            println!(
                "long scroll: query of moves 1-100 {:.2}, 901-1000 {:.2}; of posts 1-20 {:.2}, 81-100 {:.2}",
                middle(&query[..100]),
                middle(&query[900..]),
                middle(&posts[..20]),
                middle(&posts[80..])
            );
        }
        let before = chat.counts();
        let took = chat.scroll(length / 2 + 25, length / 2 + 89).await?;
        println!(
            "one move: {took:?}\n  before {before}\n  after  {}",
            chat.counts()
        );
        // Each select given after the length, answered on its own.
        for select in std::env::args().skip(2) {
            let mut took = Vec::new();
            let mut said = String::new();
            for _ in 0..15 {
                match chat.rows(&select).await {
                    Ok((rows, ms)) => {
                        said = format!("{} rows", rows.len());
                        if rows.len() == 1 {
                            said = rows[0].chars().take(120).collect();
                        }
                        took.push(ms);
                    }
                    Err(error) => said = format!("{error}"),
                }
            }
            took.sort_by(f64::total_cmp);
            println!(
                "{length:>6} {select}\n       {said}, {:?} ms",
                took.get(took.len() / 2)
            );
        }
        Ok(())
    }
}

#[cfg(target_arch = "wasm32")]
mod page {
    use std::cell::RefCell;
    use std::rc::Rc;

    use super::chat::{Chat, Took};
    use anyhow::Result;
    use dialog_html::wire::WireOp;
    use js_sys::{Function, Object, Reflect};
    use serde_json::{Value, json};
    use wasm_bindgen::prelude::{Closure, JsCast, JsValue};
    use wasm_bindgen_futures::future_to_promise;

    type Shared = Rc<RefCell<Option<Chat>>>;

    fn said(took: Took, ops: Vec<WireOp>, length: usize) -> Value {
        json!({
            "ops": ops, "length": length, "check": took.check, "commit": took.commit,
            "query": took.query, "draw": took.draw,
        })
    }

    /// One request of the page, `{open}`, `{fired}`, `{post}` or `{rows}`.
    async fn ask(shared: Shared, request: String) -> Result<Value> {
        let request: Value = serde_json::from_str(&request)?;
        if let Some(length) = request.get("open").and_then(Value::as_u64) {
            let (chat, ops) = Chat::open(length as usize).await?;
            *shared.borrow_mut() = Some(chat);
            return Ok(json!({ "ops": ops }));
        }
        // Taken out while it works: the page asks one at a time.
        let mut chat = shared
            .borrow_mut()
            .take()
            .ok_or_else(|| anyhow::anyhow!("no chat is open, or it is at work"))?;
        let done = async {
            if let Some(select) = request.get("rows").and_then(Value::as_str) {
                let (rows, ms) = chat.rows(select).await?;
                return Ok(json!({ "rows": rows.len(), "ms": ms }));
            }
            let took = match request.get("fired") {
                Some(fired) => chat.fire(&serde_json::from_value(fired.clone())?).await?,
                None => chat.post().await?,
            };
            let ops = chat.take();
            Ok(said(took, ops, chat.length))
        }
        .await;
        *shared.borrow_mut() = Some(chat);
        done
    }

    /// Put `ask(json) -> Promise<json>` on the page, as `dialogChat`.
    pub fn start() {
        let shared = Shared::default();
        let asked = Closure::<dyn FnMut(String) -> JsValue>::new(move |request: String| {
            let shared = shared.clone();
            future_to_promise(async move {
                ask(shared, request)
                    .await
                    .map(|answer| JsValue::from_str(&answer.to_string()))
                    .map_err(|error| JsValue::from_str(&format!("{error:#}")))
            })
            .into()
        });
        let global: Object = js_sys::global();
        let function: Function = asked.into_js_value().unchecked_into();
        let _ = Reflect::set(&global, &JsValue::from_str("dialogChat"), &function);
    }
}
