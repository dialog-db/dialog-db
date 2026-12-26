//! What each document does, printed.
use anyhow::Result;
use dialog_notation::{parse, parse_written, print};
#[path = "support/session.rs"]
mod session;
use session::Notebook;

const ANY: &str = "(claim (:app/sum any) :demo.app/sum)";
const REC: &str = "(claim (:app/sum {:of integer}) :demo.app/sum)";
const BY: &str = "(claim (:app/sum {:by integer}) :demo.app/sum)";
const INT: &str = "(claim (:app/sum integer) :demo.app/sum)";
const TOLD: &str = "(claim (:app/told* any) :demo.app/told)";

fn keep(pattern: &str, template: &str) -> String {
    format!("(deduce (?f :syntax/expansion* `{template}) (?f :syntax/form `{pattern}))")
}

#[dialog_common::test]
async fn zz_of() -> Result<()> {
    let all = "(select (?e :app/sum ?v))";
    let k = |p: &str, t: &str| keep(p, t);
    let cases: Vec<(&str, Vec<String>)> = vec![
        ("A blank head", vec![ANY.into(), k("(app/keep (_ {:of ?v}))", "(assert (:app/sum {:by ?v}))"), "(app/keep (:app/sum {:of 3}))".into(), all.into()]),
        ("A2 blank head by", vec![ANY.into(), k("(app/keep (_ {:by ?v}))", "(assert (:app/sum {:of ?v}))"), "(app/keep (:app/sum {:by 3}))".into(), all.into()]),
        ("A3 blank head word", vec![ANY.into(), k("(app/keep (_ {:of ?v}))", "(assert (:app/sum {:by ?v}))"), "(app/keep (todo 3))".into(), all.into()]),
        ("B var head, stored apart", vec![ANY.into(), k("(app/keep (?r {:of ?v}))", "(assert (?r {:by ?v}))"), "(app/keep (:app/sum {:of 3}))".into(), all.into()]),
        ("B2 var head word apart", vec![ANY.into(), k("(app/keep (?w {:of ?v}))", "(assert (:app/sum {:by ?v}))"), "(app/keep (todo 3))".into(), all.into()]),
        ("B3 var head formula", vec![ANY.into(), k("(app/keep (?w {:of ?v}))", "(assert (:app/sum {:by ?v}))"), "(app/keep (:math/floor {:of 3}))".into(), all.into()]),
        ("B4 var head bare value", vec![ANY.into(), k("(app/keep (?w {:of ?v}))", "(assert (:app/sum {:by ?v}))"), "(app/keep (:app/sum 3))".into(), all.into()]),
        ("B5 var head option", vec![ANY.into(), k("(app/keep (?w {:of (option ?v)}))", "(assert (:app/sum {:by 1}))"), "(app/keep (todo 3))".into(), all.into()]),
        ("B6 var head option none", vec![ANY.into(), k("(app/keep (?w {:of (option ?v)}))", "(assert (:app/sum {:by 1}))"), "(app/keep (todo))".into(), all.into()]),
        ("B7 literal of", vec![ANY.into(), k("(app/keep (?w {:of 3}))", "(assert (:app/sum {:by 1}))"), "(app/keep (todo 3))".into(), all.into()]),
        ("B8 of holds a call", vec![ANY.into(), k("(app/keep (?w {:of (?u {:of ?v})}))", "(assert (:app/sum {:by ?v}))"), "(app/keep (todo (done 3)))".into(), all.into()]),
        ("B9 template word", vec![ANY.into(), k("(app/keep ?w ?v)", "(?w {:of ?v})"), k("(app/put ?v)", "(assert (:app/sum {:by ?v}))"), "(app/keep app/put 3)".into(), all.into()]),
        ("C value given a record", vec![ANY.into(), k("(app/keep ?r ?v)", "(assert (?r ?v))"), "(app/keep :app/sum {:of 3})".into(), all.into()]),
        ("C2 named, given a record", vec![ANY.into(), k("(app/keep :x ?v)", "(assert (:app/sum ?v))"), "(app/keep :x {:of 3})".into(), all.into()]),
        ("C3 one part", vec![ANY.into(), k("(app/keep ?v)", "(assert (:app/sum ?v))"), "(app/keep {:of 3})".into(), all.into()]),
        ("C4 one part by", vec![ANY.into(), k("(app/keep ?v)", "(assert (:app/sum ?v))"), "(app/keep {:by 3})".into(), all.into()]),
        ("C5 whole fact", vec![ANY.into(), k("(app/keep ?v)", "(assert ?v)"), "(app/keep (:app/sum {:of 3}))".into(), all.into()]),
        ("D rest", vec![ANY.into(), k("(app/keep (?r ... ?rest))", "(assert (?r ... ?rest))"), "(app/keep (:app/sum {:of 3}))".into(), all.into()]),
        ("D2 rest bare", vec![ANY.into(), k("(app/keep (?r ... ?rest))", "(assert (?r ... ?rest))"), "(app/keep (:app/sum 3))".into(), all.into()]),
        ("D3 struct rest", vec![ANY.into(), k("(app/keep (?r {:of ?v ... ?rest}))", "(assert (?r {:by ?v ... ?rest}))"), "(app/keep (:app/sum {:of 3}))".into(), all.into()]),
        ("E pattern ?r ?v on record", vec![ANY.into(), k("(app/keep (?r ?v))", "(assert (?r {:by ?v}))"), "(app/keep (:app/sum {:of 3}))".into(), all.into()]),
        ("F concise reads", vec![REC.into(), "(assert (:app/sum {:of 3}))".into(), "(select (:app/sum {:of ?v}))".into(), "(select (_ :app/sum {:of ?v}))".into(), all.into(), "(retract (:app/sum {:of 3}))".into(), all.into()]),
        ("G effects", vec![REC.into(), TOLD.into(), "(effect (:app/sum! {:of ?v}) @name :app/tell (assert (t:9 :app/told* ?v)))".into(), "(:app/sum! {:of 3})".into(), "(select (?e :app/told* ?v))".into()]),
        ("G2 effect takes whole", vec![REC.into(), TOLD.into(), "(effect (_ :app/sum! ?v) @name :app/tell (assert (t:9 :app/told* ?v)))".into(), "(:app/sum! {:of 3})".into(), "(select (?e :app/told* ?v))".into()]),
        ("G3 command bare refused", vec![REC.into(), "(:app/sum! 3)".into()]),
        ("G4 effect sends", vec![REC.into(), TOLD.into(), "(claim (:app/go integer) :demo.app/go)".into(), "(effect (_ :app/go! ?v) @name :app/pass (:app/sum! {:of ?v}))".into(), "(effect (_ :app/sum! {:of ?v}) @name :app/tell (assert (t:9 :app/told* ?v)))".into(), "(:app/go! 5)".into(), "(select (?e :app/told* ?v))".into()]),
        ("H layer", vec![REC.into(), "(assert (:app/sum {:of 3} :in session:))".into(), "(select (?e :app/sum ?v :in ?l))".into()]),
        ("I integer beside record", vec![INT.into(), "(assert (t:1 :app/sum 3))".into(), "(claim (:app/big integer) :demo.app/big)".into(), "(deduce (?t :app/big ?n) (?t :app/sum ?n))".into(), REC.into(), "(assert (t:2 :app/sum {:of 4}))".into(), "(assert (:app/sum {:of 5}))".into(), "(assert (t:1 :app/sum {:of 6}))".into(), all.into(), "(select (?e :app/sum (integer ?v)))".into(), "(select (?e (integer :app/sum) ?v))".into(), "(select (?e :app/sum {:of ?v}))".into(), "(select (?e :app/sum _))".into(), "(select (?e :app/big ?v))".into(), "(select (count ?e) (?e :app/sum _))".into(), "(assert (t:3 :app/sum 9))".into(), "(assert (:app/sum 9))".into(), "(deduce (?t :app/twice ?n) (?t :app/sum ?n))".into(), "(effect (_ :app/sum! ?v) @name :app/tell (assert (t:9 :app/big ?v)))".into(), "(:app/sum! 3)".into(), "(:app/sum! {:of 3})".into(), "(select (t:1 :app/sum {:of ?v}))".into(), "(assert (t:8 :app/sum (max 3)))".into()]),
        ("J integer beside by", vec![INT.into(), "(assert (t:1 :app/sum 3))".into(), "(claim (:app/big integer) :demo.app/big)".into(), "(deduce (?t :app/big ?n) (?t :app/sum ?n))".into(), BY.into(), "(assert (t:2 :app/sum {:by 4}))".into(), "(assert (:app/sum {:by 5}))".into(), "(assert (t:1 :app/sum {:by 6}))".into(), all.into(), "(select (?e :app/sum (integer ?v)))".into(), "(select (?e (integer :app/sum) ?v))".into(), "(select (?e :app/sum {:by ?v}))".into(), "(select (?e :app/sum _))".into(), "(select (?e :app/big ?v))".into(), "(select (count ?e) (?e :app/sum _))".into(), "(assert (t:3 :app/sum 9))".into(), "(assert (:app/sum 9))".into(), "(deduce (?t :app/twice ?n) (?t :app/sum ?n))".into(), "(effect (_ :app/sum! ?v) @name :app/tell (assert (t:9 :app/big ?v)))".into(), "(:app/sum! 3)".into(), "(:app/sum! {:by 3})".into(), "(select (t:1 :app/sum {:by ?v}))".into(), "(assert (t:8 :app/sum (max 3)))".into()]),
        ("K quoted", vec![ANY.into(), "(assert (t:1 :app/sum '(:app/sum {:of 3})))".into(), "(assert (t:2 :app/sum '(:app/sum 3)))".into(), all.into()]),
        ("L variable head outside", vec![ANY.into(), "(select (?e {:of ?x}))".into(), "(select (?e {:by ?x}))".into(), "(select (_ {:of 3}))".into()]),
        ("M option member", vec!["(claim (:app/sum {:of (option integer)}) :demo.app/sum)".into(), "(assert (:app/sum {:of 3}))".into(), "(assert (:app/sum {}))".into(), all.into()]),
        ("N collection", vec!["(claim (:app/sum {:of [integer]}) :demo.app/sum)".into(), "(assert (:app/sum {:of [3 4]}))".into(), all.into(), "(select (:app/sum {:of [?a ?b]}))".into()]),
        ("O when head", vec![REC.into(), "(claim (:app/n integer) :demo.app/n)".into(), "(assert (t:1 :app/n 7))".into(), "(deduce {:when #{(_ :app/n ?n)} :then (:app/sum {:of ?n})})".into(), "(concept (?t :app/both {:of ?n}) (?t :app/n ?n))".into(), "(select (?t :app/both {:of ?n}))".into(), "(select (?t :app/both ?n))".into(), all.into()]),
        ("P wrong member type", vec![REC.into(), "(assert (:app/sum {:of \"x\"}))".into(), "(assert (t:1 :app/sum {:of \"x\"}))".into(), "(assert (:app/sum {:off 3}))".into()]),
        ("P2 wrong member type by", vec![BY.into(), "(assert (:app/sum {:by \"x\"}))".into(), "(assert (t:1 :app/sum {:by \"x\"}))".into()]),
        ("Q unclaimed", vec!["(assert (:no/claim {:of 3}))".into(), "(assert (:no/claim 3))".into(), "(assert (:no/claim {:by 3}))".into()]),
        ("R twice", vec![ANY.into(), "(assert (:app/sum {:of 3 :of 4}))".into(), "(assert (:app/sum {:of 3}) (:app/sum 3))".into(), all.into()]),
        ("S old labels", vec![ANY.into(), "(assert (:app/sum of: 3))".into(), all.into()]),
    ];
    for (name, documents) in cases {
        let mut notebook = Notebook::open().await?;
        for document in documents {
            let said = match notebook.submitted(&document).await {
                Ok((rows, said)) => format!("{rows:?} {:?}", said.iter().map(|d| (format!("{:?}", d.severity()), d.message.clone())).collect::<Vec<_>>()),
                Err(error) => format!("REFUSED {error:#}"),
            };
            println!("ZZ {name} | {document} | {}", said.replace('\n', " "));
        }
    }
    for text in ["(:app/sum {:of 3})", "(?r {:of ?v})", "(_ {:of ?v})", "(todo {:of 3})", "(:math/floor {:of ?x})", "`(?r {:of ~?v})", "(:app/sum {:of {:of 3}})", "(:app/sum! {:of 3})", "(:app/sum\n ; about it\n {:of 3 ; three\n })", "(:text {:of ?x})", "(claim (:app/sum {:of integer}) @doc \"x\" :demo.app/sum)", "(claim (:app/sum {:of integer @doc \"x\"}) :demo.app/sum)", "(:app/sum of: 3)", "(?r of: 3)"] {
        let (tree, printed) = match parse(text) {
            Ok(trees) => (format!("{:?}", trees), trees.iter().map(ToString::to_string).collect::<Vec<_>>().join(" ")),
            Err(error) => (format!("REFUSED {error}"), String::new()),
        };
        let again = parse(&printed).map(|again| format!("{again:?}") == tree);
        let laid = parse_written(text).map(|parsed| { print(&parsed.0, &parsed.1) });
        let _ = &laid;
        println!("ZZ print | {text:?} | {tree} | {printed} | same {again:?} | {:?}", laid.map_err(|e| e.to_string()));
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_page() -> Result<()> {
    for member in ["of", "by"] {
        let mut notebook = Notebook::open().await?;
        let run = async {
            notebook
                .submit(&format!(
                    "(claim (:app/sum {{:{member} integer}}) :demo.app/sum)
                     (claim (:app/n integer) :demo.app/n)
                     (claim (:app/told* any) :demo.app/told)
                     (claim (:app/button {{:html any}}) :demo.app/button)
                     (effect (?i :app/sum! {{:{member} ?v}}) @name :app/tell (assert (?i :app/told* ?v)))
                     (deduce (?x :app/button {{:html [:button {{:onclick (:app/sum! {{:{member} ?n}})}} \"go\"]}}) (?x :app/n ?n))"
                ))
                .await?;
            notebook.submit("(assert (x:1 :app/n 7))").await?;
            let mut page = notebook
                .page("(select (x:1 :app/button {:html ?h}))", dialog_html::StringHost::default())
                .await?;
            notebook.frame(&mut page).await?;
            let sent = page
                .html
                .fired(&dialog_html::Fired { binding: 0, data: Vec::new() })?
                .text()?;
            notebook.submit(&sent).await?;
            let (first, _) = notebook.submit("(select (?e :app/told* ?v))").await?;
            notebook.submit(&format!("(:app/sum! {{:{member} 7}})")).await?;
            let (both, _) = notebook.submit("(select (?e :app/told* ?v))").await?;
            anyhow::Ok(format!("{sent} | {first:?} | typed after: {both:?}"))
        };
        match run.await {
            Ok(said) => println!("ZZ page {member} | {said}"),
            Err(error) => println!("ZZ page {member} | REFUSED {error:#}"),
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_more() -> Result<()> {
    let all = "(select (?e :app/sum ?v))";
    let k = |p: &str, t: &str| keep(p, t);
    let call = |c: &str| vec![c.to_string(), all.to_string()];
    let cases: Vec<(&str, Vec<String>, Vec<String>)> = vec![
        ("X pass through, bare", vec![ANY.into(), k("(app/keep (?r {:of ?v}))", "(assert (?r {:of ?v}))")], call("(app/keep (:app/sum 3))")),
        ("X pass through, record", vec![ANY.into(), k("(app/keep (?r {:of ?v}))", "(assert (?r {:of ?v}))")], call("(app/keep (:app/sum {:of 3}))")),
        ("X pass through by, bare", vec![ANY.into(), k("(app/keep (?r {:by ?v}))", "(assert (?r {:by ?v}))")], call("(app/keep (:app/sum 3))")),
        ("X pass through, int claim", vec![INT.into(), k("(app/keep (?r {:of ?v}))", "(assert (?r {:of ?v}))")], call("(app/keep (:app/sum 3))")),
        ("X same document", vec![ANY.into()], call(&format!("{} (app/keep (:app/sum 3))", k("(app/keep (?r {:of ?v}))", "(assert (?r {:of ?v}))")))),
        ("Y named relation, bare", vec![ANY.into(), k("(app/keep (:app/sum {:of ?v}))", "(assert (:app/sum {:by ?v}))")], call("(app/keep (:app/sum 3))")),
        ("Y2 bare pattern, record", vec![ANY.into(), k("(app/keep (:app/sum ?v))", "(assert (:app/sum {:by ?v}))")], call("(app/keep (:app/sum {:of 3}))")),
        ("Z rest by", vec![ANY.into(), k("(app/keep (?r ... ?rest))", "(assert (?r ... ?rest))")], call("(app/keep (:app/sum {:by 3}))")),
        ("Z2 rest named", vec![ANY.into(), k("(app/keep (:app/sum ... ?rest))", "(assert (:app/sum ... ?rest))")], call("(app/keep (:app/sum {:of 3}))")),
        ("W template word by", vec![ANY.into(), k("(app/keep ?w ?v)", "(?w {:by ?v})"), k("(app/put {:by ?v})", "(assert (:app/sum {:by ?v}))")], call("(app/keep app/put 3)")),
        ("W2 word macro as record", vec![ANY.into(), k("(app/keep ?w ?v)", "(?w {:of ?v})"), k("(app/put {:of ?v})", "(assert (:app/sum {:by ?v}))")], call("(app/keep app/put 3)")),
        ("W3 template formula", vec![ANY.into(), "(claim (:app/n integer) :demo.app/n)".into(), k("(app/keep ?w ?v)", "(assert (:app/sum '(?w {:of ?v})))")], call("(app/keep app/put 3)")),
    ];
    for (name, before, after) in cases {
        let mut notebook = Notebook::open().await?;
        for document in before.iter().chain(&after) {
            let said = match notebook.submitted(document).await {
                Ok((rows, _)) => format!("{rows:?}"),
                Err(error) => format!("REFUSED {error:#}"),
            };
            println!("ZY {name} | {document} | {}", said.replace('\n', " "));
        }
    }
    for member in ["of", "by"] {
        let mut notebook = Notebook::open().await?;
        let run = async {
            notebook.submit(&format!("(claim (:app/sum {{:{member} integer}}) :demo.app/sum) (claim (:app/n integer) :demo.app/n) (claim (:app/told* any) :demo.app/told) (claim (:app/button {{:html any}}) :demo.app/button)")).await?;
            notebook.submit(&format!("(effect (?i :app/sum! {{:{member} ?v}}) @name :app/tell (assert (?i :app/told* ?v)))")).await?;
            notebook.submit(&format!("(view/html (?x :app/button ?h) (?x :app/n ?n) (?h = [:button {{:onclick (:app/sum! {{:{member} ?n}})}} \"go\"]))")).await?;
            notebook.submit("(assert (x:1 :app/n 7))").await?;
            let mut page = notebook.page("(select (x:1 :app/button {:html ?h}))", dialog_html::StringHost::default()).await?;
            notebook.frame(&mut page).await?;
            let sent = page.html.fired(&dialog_html::Fired { binding: 0, data: Vec::new() })?.text()?;
            notebook.submit(&sent).await?;
            let (first, _) = notebook.submit("(select (?e :app/told* ?v))").await?;
            notebook.submit(&format!("(:app/sum! {{:{member} 7}})")).await?;
            let (both, _) = notebook.submit("(select (?e :app/told* ?v))").await?;
            anyhow::Ok(format!("{sent} | {first:?} | typed after: {both:?}"))
        };
        match run.await {
            Ok(said) => println!("ZY page {member} | {said}"),
            Err(error) => println!("ZY page {member} | REFUSED {error:#}"),
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_last() -> Result<()> {
    let all = "(select (?e :app/sum ?v))";
    for (name, pattern, template, call) in [
        ("V unused variable, record", "(app/keep (?w {:of ?v}))", "(assert (:app/sum {:by ?v}))", "(app/keep (:app/sum {:of 3}))"),
        ("V unused variable, bare", "(app/keep (?w {:of ?v}))", "(assert (:app/sum {:by ?v}))", "(app/keep (:app/sum 3))"),
        ("V unused variable by, record", "(app/keep (?w {:by ?v}))", "(assert (:app/sum {:of ?v}))", "(app/keep (:app/sum {:by 3}))"),
        ("V blank, bare", "(app/keep (_ {:of ?v}))", "(assert (:app/sum {:by ?v}))", "(app/keep (:app/sum 3))"),
        ("V used variable, bare", "(app/keep (?w {:of ?v}))", "(assert (?w {:by ?v}))", "(app/keep (:app/sum 3))"),
        ("V command", "(app/keep (?w {:of ?v}))", "(assert (:app/sum {:by ?v}))", "(app/keep (:app/sum! {:of 3}))"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submitted(ANY).await?;
        notebook.submitted(&keep(pattern, template)).await?;
        let called = match notebook.submitted(call).await {
            Ok(_) => "taken".to_string(),
            Err(error) => format!("REFUSED {error:#}"),
        };
        let (rows, _) = notebook.submitted(all).await?;
        println!("ZV {name} | {pattern} | {call} | {called} | {rows:?}");
    }
    Ok(())
}
