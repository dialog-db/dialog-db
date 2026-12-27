use anyhow::Result;
use std::collections::BTreeMap;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[tokio::test]
async fn zz_loops() -> Result<()> {
    let text = std::fs::read_to_string(std::env::var("ZL")?)?;
    for (n, program) in text.split("==\n").enumerate() {
        let mut books: BTreeMap<char, Notebook> = BTreeMap::new();
        let mut kept = Vec::new();
        for line in program.lines().filter(|l| !l.is_empty()) {
            let (who, rest) = line.split_once(' ').unwrap();
            let who: Vec<char> = who.chars().collect();
            if !books.contains_key(&who[1]) {
                books.insert(who[1], Notebook::open().await?);
            }
            let book = books.get_mut(&who[1]).unwrap();
            match who[0] {
                'S' => match book.submit(rest).await {
                    Ok((_, said)) if said.is_empty() => {}
                    Ok((_, said)) => println!("{n} SAID {} {rest}: {:?}", who[1], said.iter().map(|d| d.message.clone()).collect::<Vec<_>>()),
                    Err(e) => println!("{n} ERR {} {rest}: {e:#}", who[1]),
                },
                'K' => {
                    let query = book.select(rest)?;
                    let mut sub = book.branch.subscribe(query.select.clone());
                    if let Err(e) = sub.poll(&book.operator).await { println!("{n} KERR {rest}: {e:#}"); }
                    kept.push((who[1], rest.to_string(), query, sub));
                }
                'A' => match book.submit(rest).await {
                    Ok((rows, _)) => println!("{n} ANS {} {rest} => {rows:?}", who[1]),
                    Err(e) => println!("{n} ANS {} {rest} => ERR {e:#}", who[1]),
                },
                _ => panic!("{line}"),
            }
            if who[0] == 'S' {
                for (at, q, query, sub) in kept.iter_mut().filter(|k| k.0 == who[1]) {
                    let book = &books[at];
                    let a = sub.poll(&book.operator).await.err().map(|e| format!("{e:#}"));
                    let mut fresh = book.branch.subscribe(query.select.clone());
                    let b = fresh.poll(&book.operator).await.err().map(|e| format!("{e:#}"));
                    let rows = |r: Vec<String>| { let mut r: Vec<String> = r.iter().map(|x| { let x = x.split("bindings: [").nth(1).unwrap_or(x); let mut b: Vec<&str> = x.split("], claims").next().unwrap_or(x).split("(\"?").collect(); b.sort(); b.join(" ").replace(",", "") }).collect(); r.sort(); r };
                    let x = rows(sub.results().iter().map(|r| format!("{r:?}")).collect());
                    let y = rows(fresh.results().iter().map(|r| format!("{r:?}")).collect());
                    if a != b || (a.is_none() && x != y) {
                        println!("{n} LIVE {q} after {rest}: {a:?} {b:?} {x:?} {y:?}");
                    }
                }
            }
        }
        println!("{n} DONE");
    }
    Ok(())
}
