//! Measures the four cases of #1923: what effects write where rounds do not
//! settle within 16. Prints; asserts nothing.

use anyhow::Result;
use std::fmt::Write as _;
use std::time::Instant;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const ASIDE: &str = "(concept :rule/aside :the dialog.rule/set-aside :as text)";

async fn count(book: &mut Notebook, select: &str) -> Result<usize> {
    Ok(book.submit(select).await?.0.len())
}

async fn aside(book: &mut Notebook) -> Result<Vec<String>> {
    let (rows, _) = book
        .submit("(select (?rule :rule/aside* ?why :in :session))")
        .await?;
    Ok(rows.into_iter().map(|row| row.chars().take(700).collect()).collect())
}

async fn told(name: &str, book: &mut Notebook, text: &str) -> Result<bool> {
    let begun = Instant::now();
    let said = book.submitted(text).await;
    match said {
        Ok((_, told)) => {
            let told: Vec<_> = told.iter().map(|it| it.message.chars().take(160).collect::<String>()).collect();
            println!("EACH {name}: lands, {} ms, {told:?}", begun.elapsed().as_millis());
            Ok(true)
        }
        Err(error) => {
            println!("EACH {name}: refused: {}", format!("{error:#}").chars().take(300).collect::<String>());
            Ok(false)
        }
    }
}

#[tokio::test]
async fn one_beside_a_loop() -> Result<()> {
    let mut book = Notebook::open().await?;
    book.submit(ASIDE).await?;
    book.submit("(concept :c/name :the app.c/name :as text) (concept :c/a :the app.c/a :as integer) (concept :o/show :the app.o/show :as integer) (concept :c/b :the app.c/b :as integer)").await?;
    told("1 there installs", &mut book, "(rule (?t :c/name _) (?t :c/a ?n) ({:of ?n :with 1} math-sum ?m) (unless (?t :c/b ?m)) (assert (?t :c/b ?m)))").await?;
    told("1 back installs", &mut book, "(rule (?t :c/b ?n) ({:of ?n :with 1} math-sum ?m) (unless (?t :c/a ?m)) (assert (?t :c/a ?m)))").await?;
    told("1 copy installs", &mut book, "(rule (?t :c/a ?n) (unless (?t :o/show ?n)) (assert (?t :o/show ?n)))").await?;
    told("1 facts", &mut book, "(assert (c:1 :c/name \"a\")) (assert (c:1 :c/a 1)) (assert (c:2 :c/name \"b\")) (assert (c:2 :c/a 1)) (assert (c:3 :c/a 1))").await?;
    for turn in 0..3 {
        let shown = book.submit("(select (?t :o/show ?n))").await?.0;
        let counted = book.submit("(select (?t :c/a ?n))").await?.0;
        println!("EACH 1 turn {turn}: a {counted:?} show {shown:?} aside {:?}", aside(&mut book).await?);
        told("1 again", &mut book, &format!("(assert (z:{turn} :o/show 0))")).await?;
    }
    Ok(())
}

#[tokio::test]
async fn one_later() -> Result<()> {
    let mut book = Notebook::open().await?;
    book.submit(ASIDE).await?;
    book.submit("(concept :c/name :the app.c/name :as text) (concept :c/a :the app.c/a :as integer) (concept :o/show :the app.o/show :as integer) (concept :c/b :the app.c/b :as integer)").await?;
    told("1b there installs", &mut book, "(rule (?t :c/name _) (?t :c/a ?n) ({:of ?n :with 1} math-sum ?m) (unless (?t :c/b ?m)) (assert (?t :c/b ?m)))").await?;
    told("1b back installs", &mut book, "(rule (?t :c/b ?n) ({:of ?n :with 1} math-sum ?m) (unless (?t :c/a ?m)) (assert (?t :c/a ?m)))").await?;
    told("1b copy installs", &mut book, "(rule (?t :c/a ?n) (unless (?t :o/show ?n)) (assert (?t :o/show ?n)))").await?;
    told("1b facts", &mut book, "(assert (c:1 :c/name \"a\")) (assert (c:1 :c/b 1)) (assert (c:2 :c/name \"b\")) (assert (c:2 :c/b 1)) (assert (c:3 :c/a 1))").await?;
    for turn in 0..3 {
        let shown = book.submit("(select (?t :o/show ?n))").await?.0;
        let counted = book.submit("(select (?t :c/a ?n))").await?.0;
        println!("EACH 1b turn {turn}: a {counted:?} show {shown:?} aside {:?}", aside(&mut book).await?);
        told("1b again", &mut book, &format!("(assert (z:{turn} :o/show 0))")).await?;
    }
    Ok(())
}

#[tokio::test]
async fn two_reach() -> Result<()> {
    for links in [5usize, 15, 16, 30, 60] {
        let mut book = Notebook::open().await?;
        book.submit(ASIDE).await?;
        book.submit("(concept :p/next :the app.p/next :as entity) (concept :p/reach :the app.p/reach :as entity)").await?;
        book.submit("(rule (?a :p/next* ?b) (unless (?a :p/reach* ?b)) (assert (?a :p/reach* ?b)))").await?;
        book.submit("(rule (?a :p/reach* ?b) (?b :p/next* ?c) (unless (?a :p/reach* ?c)) (assert (?a :p/reach* ?c)))").await?;
        let mut facts = String::new();
        for at in 0..links {
            write!(facts, "(assert (n:{at} :p/next* n:{}))", at + 1)?;
        }
        told(&format!("2 links {links}"), &mut book, &facts).await?;
        for turn in 0..2 {
            let pairs = count(&mut book, "(select (?a :p/reach* ?b))").await?;
            println!("EACH 2 links {links} turn {turn}: {pairs} of {} aside {:?}", links * (links + 1) / 2, aside(&mut book).await?);
            book.submit(&format!("(assert (z:{turn} :p/next* z:z))")).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn three_a_chain() -> Result<()> {
    for steps in [15usize, 16, 17, 30] {
        for held in [false, true] {
            let mut book = Notebook::open().await?;
            book.submit(ASIDE).await?;
            let mut claims = String::new();
            let mut rules = String::new();
            for at in 0..=steps {
                write!(claims, "(concept :s/a{at} :the app.s/a{at} :as integer)")?;
            }
            for at in 0..steps {
                let to = at + 1;
                write!(rules, "(rule (?t :s/a{at} ?v) (unless (?t :s/a{to} ?v)) (assert (?t :s/a{to} ?v)))\n")?;
            }
            book.submit(&claims).await?;
            let fact = "(assert (t:1 :s/a0 1))";
            let name = format!("3 steps {steps} held {held}");
            let lands = if held {
                book.submit(&rules).await?;
                told(&name, &mut book, fact).await?
            } else {
                book.submit(fact).await?;
                told(&name, &mut book, &rules).await?
            };
            if lands {
                let last = count(&mut book, &format!("(select (?t :s/a{steps} ?v))")).await?;
                println!("EACH {name}: last {last} aside {:?}", aside(&mut book).await?);
            }
        }
    }
    Ok(())
}

#[tokio::test]
async fn four_made_up() -> Result<()> {
    let mut book = Notebook::open().await?;
    book.submit(ASIDE).await?;
    book.submit("(concept :l/x :the app.l/x :as integer) (concept :l/y :the app.l/y :as integer) (concept :l/go :the app.l/go :as boolean) (concept :rule/name :the dialog.meta/name :as any)").await?;
    let first = "(rule (?t :l/go true) (?t :l/x ?n) ({:of ?n :with 1} math-sum ?m) (unless (?t :l/y ?m)) (assert (?t :l/y ?m)))";
    let second = "(rule (?t :l/y ?n) ({:of ?n :with 1} math-sum ?m) (unless (?t :l/x ?m)) (assert (?t :l/x ?m)))";
    told("4 first", &mut book, &format!("{first}")).await?;
    told("4 second", &mut book, second).await?;
    told("4 facts", &mut book, "(assert (e:1 :l/go true)) (assert (e:1 :l/x 1)) (assert (e:2 :l/y 5))").await?;
    let show = |rows: (Vec<String>, Vec<_>)| { let _: Vec<dialog_notation::Diagnostic> = rows.1; rows.0 };
    println!("EACH 4 x {:?} y {:?} aside {:?}", show(book.submit("(select (?t :l/x ?n))").await?), show(book.submit("(select (?t :l/y ?n))").await?), aside(&mut book).await?);
    let checked = book.check(first);
    let rule = checked.steps().iter().find_map(|step| match step {
        dialog_notation::Step::Induce(rule) => Some(rule.this()),
        _ => None,
    });
    let rule = rule.expect("an effect");
    told("4 uninstall the first", &mut book, &format!("(uninstall {rule})")).await?;
    for turn in 0..2 {
        println!("EACH 4 turn {turn} x {:?} aside {:?}", show(book.submit("(select (?t :l/x ?n))").await?), aside(&mut book).await?);
        book.submit(&format!("(assert (z:{turn} :l/go false))")).await?;
    }
    Ok(())
}

/// The chain of #2508: started by a command, its steps stored, or each step
/// a command again and only the last stored.
#[tokio::test]
async fn five_by_command() -> Result<()> {
    for steps in [1usize, 2, 3, 15, 16, 17, 30, 60] {
        for (sent, guard) in [(false, false), (false, true), (true, false)] {
            let mut book = Notebook::open().await?;
            book.submit(ASIDE).await?;
            let (mut claims, mut rules) = (String::new(), String::new());
            for at in 0..=steps {
                write!(claims, "(concept :s/a{at} :the app.s/a{at} :as integer) (concept :s/c{at} :the app.s/c{at} :as {{:item entity}})")?;
            }
            for at in 0..steps {
                let to = at + 1;
                let from = if at == 0 || sent {
                    format!("(_ :s/c{at}! {{:item ?t}})")
                } else {
                    format!("(?t :s/a{at} ?v)")
                };
                let head = if sent && to < steps {
                    format!("(assert (:s/c{to}! {{:item ?t}}))")
                } else if at == 0 || sent {
                    format!("(assert (?t :s/a{to} 1))")
                } else {
                    format!("(assert (?t :s/a{to} ?v))")
                };
                let stop = if guard { format!("(unless (?t :s/a{to} {}))", if at == 0 { "1" } else { "?v" }) } else { String::new() };
                write!(rules, "(rule {from} {stop} {head})\n")?;
            }
            book.submit(&claims).await?;
            let name = format!("5 steps {steps} sent {sent} guard {guard}");
            if !told(&format!("{name} installs"), &mut book, &rules).await? {
                continue;
            }
            if told(&name, &mut book, "(:s/c0! {:item t:1})").await? {
                let last = count(&mut book, &format!("(select (?t :s/a{steps} ?v))")).await?;
                println!("EACH {name}: last {last} aside {:?}", aside(&mut book).await?);
            }
        }
    }
    Ok(())
}
