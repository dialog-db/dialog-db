#[path = "support/session.rs"]
mod session;
use anyhow::Result;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const STORED: [&str; 6] = ["2", "2.0", "2.5", "0.5", "-3", "\"a\""];

async fn holding(kind: &str) -> Result<Notebook> {
    let read = |name: &str| std::fs::read_to_string(format!("{}/{name}", std::env::var("ZTAB").unwrap()));
    let mut text = read("setup.txt")?.replace("KIND", kind);
    for (at, v) in STORED.iter().enumerate() {
        text += &read("facts.txt")?.replace("AT", &at.to_string()).replace("VALUE", v);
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
        let forms = std::fs::read_to_string(format!("{}/forms.txt", std::env::var("ZTAB")?))?;
        for line in forms.lines().filter(|line| line.contains(" ;; ")) {
            let (out, body) = line.split_once(" ;; ").unwrap();
            let body = body.replace("KIND", kind).replace("TWO", two);
            let mut n = holding(kind).await?;
            let rule = format!("(rule (deduce (?p :c/out* {out})) {body})");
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
