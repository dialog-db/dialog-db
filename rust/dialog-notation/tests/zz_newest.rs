use anyhow::{Context, Result};
#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Of a one-valued relation whose newest value is not of the concept's type:
/// each read, what it answers.
#[tokio::test]
async fn zz_newest() -> Result<()> {
    for (kind, older, newer, pattern, one) in [
        (
            "{:rank natural}",
            "{:rank 1}",
            "{:rank \"p\"}",
            "{:rank ?r}",
            "{:rank _}",
        ),
        (
            "{:rank natural :t text}",
            "{:rank 1 :t \"a\"}",
            "{:rank 2}",
            "{:rank ?r :t ?t}",
            "{:rank ?r}",
        ),
        (
            "{:state [:a :b]}",
            "{:state :a}",
            "{:state :z}",
            "{:state ?c}",
            "{:state _}",
        ),
        (
            "{:rank natural}",
            "{:rank 1}",
            "7",
            "{:rank ?r}",
            "{:rank _}",
        ),
        (
            "{:rank natural}",
            "{:rank 1}",
            "{:rank 2.5}",
            "{:rank ?r}",
            "{:rank _}",
        ),
        ("[:a :b]", ":a", ":z", "?v", "_"),
        ("natural", "1", "\"p\"", "?v", "_"),
        ("any", "{:rank 1}", "{:other 1}", "{:rank ?r}", "{:rank _}"),
    ] {
        let mut n = Notebook::open().await?;
        n.submit(&format!(
            "(concept :s/any :the x.s/p :as any) (concept :s/p :the x.s/p :as {kind})
            (concept :o/m :the x.o/m :as any) (concept :o/w :the x.o/w :as any)"
        ))
        .await?;
        n.submit(&format!("(assert (s:1 :s/any {older}))")).await?;
        n.submit(&format!("(assert (s:1 :s/any* {newer}))")).await?;
        n.submit(&format!("(rule (deduce (?s :o/m 1)) (?s :s/p {pattern}))"))
            .await?;
        n.submit("(rule (deduce (?s :o/w ?v)) (?s :s/p ?v))")
            .await?;
        println!("NEWEST {kind}: {older} then {newer}");
        for read in [
            "(select (?s :s/p ?v))".to_string(),
            format!("(select (?s :s/p {pattern}))"),
            format!("(select (?s :s/p {one}))"),
            format!("(select (s:1 :s/p {pattern}))"),
            "(select (?s :o/w ?v))".into(),
            "(select (?s :o/m ?v))".into(),
            "(select (?s :s/any _) (unless (?s :s/p _)))".into(),
            format!(
                "(select (?s :s/any _) (unless (?s :s/p {})))",
                one.replace("?r", "_")
            ),
        ] {
            let (rows, refused) = n.submitted(&read).await.with_context(|| read.clone())?;
            println!(
                "NEWEST   {read} -> {rows:?} {}",
                refused
                    .iter()
                    .map(|d| d.message.clone())
                    .collect::<String>()
            );
        }
    }
    Ok(())
}
