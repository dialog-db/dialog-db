#[path = "support/session.rs"]
mod session;
use anyhow::Result;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const STORED: [&str; 6] = ["2", "2.0", "2.5", "0.5", "-3", "\"a\""];

async fn holding(kind: &str) -> Result<Notebook> {
    let mut text = format!(
        "(concept :w/n :the xyz.c/n :as any) (concept :c/n :the xyz.c/n :as {kind})
         (concept :w/m* :the xyz.c/m :as any) (concept :c/m* :the xyz.c/m :as {kind})
         (concept :w/r :the xyz.c/r :as any) (concept :c/r :the xyz.c/r :as {{:m {kind}}})
         (concept :o/r :the xyz.c/r :as {{:m (option {kind})}})
         (concept :w/d :the xyz.c/d :as any) (concept :c/d :the xyz.c/d :as {{:a {{:m {kind}}}}})
         (concept :w/t :the xyz.c/t :as any)
         (concept :w/log :the xyz.c.log :as {{text any}}) (concept :c/log :the xyz.c.log :as {{text {kind}}})
         (concept :w/z :the xyz.c/z :as any)
         (concept :c/out* :the xyz.c/out :as any)"
    );
    for (at, v) in STORED.iter().enumerate() {
        text += &format!(
            "(assert (t:{at} :w/n {v})) (assert (t:{at} :w/m* {v})) (assert (t:{at} :w/r {{:m {v}}})) \
             (assert (t:{at} :w/d {{:a {{:m {v}}}}})) (assert (t:{at} :w/t [{v} 9])) \
             (assert (t:{at} :w/log {{\"x\" {v}}})) (assert (t:{at} :w/z 1))"
        );
    }
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&text).await?;
    for said in said { if let Some(r) = said.refusal { println!("ZZ setup {kind}: {r}"); } }
    Ok(notebook)
}

fn table(rows: &[String]) -> String {
    (0..STORED.len()).map(|at| {
        let of = format!("t:{at} ");
        let mine: Vec<&String> = rows.iter().filter(|row| row.contains(&of)).collect();
        let shown = |row: &str| row.split(":c/out ").nth(1).map(|v| v.trim_end_matches(')').to_string());
        match mine.as_slice() {
            [] => "-".to_string(),
            many => many.iter().map(|row| shown(row).unwrap_or_else(|| "row".into())).collect::<Vec<_>>().join("&"),
        }
    }).collect::<Vec<_>>().join(" | ")
}

#[dialog_common::test]
async fn zz_table() -> Result<()> {
    for kind in ["natural", "integer", "natural8", "float", "text", "any"] {
        println!("ZZ ## {kind}: stored {}", STORED.join(" | "));
        let two = if kind == "text" { "\"a\"" } else { "2" };
        for (out, body) in [
            ("?v", "(?p :c/n ?v)".to_string()),
            ("?v", format!("(?p :w/n ({kind} ?v))")),
            ("?v", format!("(?p :w/n ?v) ({kind} ?v)")),
            ("1", format!("(?p :w/n ({kind} _))")),
            ("?v", "(?p :c/m* ?v)".into()),
            ("?v", "(?p :c/n ?v) (?p :w/z ?z)".into()),
            ("{:v ?v}", "(?p :c/n (option ?v))".into()),
            ("1", format!("(?p :c/n {two})")),
            ("1", format!("(?p :c/n ?v) (?v = {two})")),
            ("1", "(?p :w/z ?z) (unless (?p :c/n _))".into()),
            ("1", format!("(?p :w/z ?z) (unless (?p :c/n {two}))")),
            ("?v", "(?p :c/r {:m ?v})".into()),
            ("?v", "(?p :c/r {:m ?v}) (?p :w/z ?z)".into()),
            ("?v", format!("(?p :w/r {{:m ({kind} ?v)}})")),
            ("?v", format!("(?p :w/r {{:m ?v}}) ({kind} ?v)")),
            ("1", format!("(?p :w/r {{:m ({kind} _)}})")),
            ("1", "(?p :c/r ?r)".into()),
            ("1", format!("(?p :c/r {{:m {two}}})")),
            ("1", format!("(?p :c/r {{:m ?v}}) (?v = {two})")),
            ("{:v ?v}", "(?p :o/r {:m (option ?v)})".into()),
            ("{:v ?v}", format!("(?p :w/r {{:m (option ({kind} ?v))}})")),
            ("1", "(?p :w/z ?z) (unless (?p :c/r {:m _}))".into()),
            ("?v", "(?p :c/d {:a {:m ?v}})".into()),
            ("?v", format!("(?p :w/t [({kind} ?v) _])")),
            ("1", format!("(?p :w/t [({kind} _) _])")),
            ("?v", format!("(?p :w/t [?v _]) ({kind} ?v)")),
            ("?v", "(?p :c/log {_ ?v})".into()),
            ("?v", "(?p :c/log {\"x\" ?v})".into()),
            ("?v", "(?p :c/log {?k ?v})".into()),
            ("?v", format!("(?p :w/log {{_ ({kind} ?v)}})")),
            ("?v", format!("(?p :w/log {{_ ({kind} ?v)}}) (?p :w/z ?z)")),
            ("?v", "(?p :c/log {_ ?v}) (?p :w/z ?z)".into()),
            ("1", format!("(?p :c/log {{\"x\" {two}}})")),
            ("?v", "(?p :c/n ?v) (?p :c/r {:m ?v})".into()),
            ("?v", "(?p :c/n ?v) (?p :w/n ?v)".into()),
            ("?v", "(?p :c/r {:m ?v}) (?p :w/n ?v)".into()),
        ] {
            let mut n = holding(kind).await?;
            let rule = format!("(assert (?p :c/out* {out}) {body})");
            let concluded = match n.submit(&rule).await {
                Err(e) => format!("refused: {e}"),
                Ok((_, said)) => match said.into_iter().find_map(|s| s.refusal) {
                    Some(r) => format!("refused: {r}"),
                    None => match n.submit("(select (?p :c/out* ?v))").await { Ok((r, _)) => table(&r), Err(e) => format!("error: {e}") },
                },
            };
            let selected = match n.submit(&format!("(select {body})")).await {
                Ok((r, _)) => r.join("  "),
                Err(e) => format!("refused: {e}"),
            };
            println!("ZZ {kind:8} {body:52} => {concluded}");
            println!("ZS {kind:8} {body:52} => {selected}");
        }
    }
    Ok(())
}
