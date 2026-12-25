//! What a stored rule about syntax keeps of the claims its names were read by.
use anyhow::Result;
use dialog_notation::syntax_rules::{Approvals, Rules, expand_stored, stored};
use dialog_notation::{Syntax, parse, read};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

fn tree(t: &str) -> Result<Syntax> { Ok(Syntax::try_from(&read(t)?[0])?) }

#[tokio::test]
async fn claims() -> Result<()> {
    let (op, profile) = test_session_with_peer().await;
    let part = "(deduce {:when #{(?f :syntax/form `(app/a ... ?xs)) (?xs collection/member ?x)} :assert #{(?f :my/part* ?x)}})";
    let count = "(deduce {:when #{(?f :syntax/form `(app/a ... ?xs)) (?xs collection/count ?x)} :assert #{(?f :my/part* ?x)}})";
    let sum = "(deduce {:when #{(?f :syntax/form `(app/a ... ?xs)) ({:of 2.5 :with 2} math/sum ?x)} :assert #{(?f :my/part* ?x)}})";
    let uses = "(deduce {:when #{(?f :syntax/form `(app/a ... _)) (?f :my/part* ?x)} :assert #{(?f :syntax/expansion* `(app/yes ?x))}})";
    let is1 = "(deduce {:when #{(?f :syntax/form `(app/a ... _)) (?f :my/part* 2)} :assert #{(?f :syntax/expansion* `(app/yes))}})";
    let one = |r: &str| r.replace(":my/part*", ":my/part");
    let mut seen: Vec<(String, String, Vec<String>)> = vec![];
    for (makes, by) in [("part", part.to_string()), ("count", count.to_string()), ("sum", sum.to_string()), ("sum one", one(sum)), ("count one", one(count))] {
        for (reads, then) in [("uses", uses), ("is 2", is1)] {
            let then = if by.contains(":my/part*") { then.to_string() } else { one(then) };
            let star = if by.contains(":my/part*") { "*" } else { "" };
            for (ty, the) in [("any", ":my.form/part"), ("integer", ":my.form/part"), ("natural", ":my.form/part"), ("float", ":my.form/part"), ("text", ":my.form/part"), ("entity", ":my.form/part"), ("keyword", ":my.form/part"), ("any", ":syntax/expansion"), ("any", ":syntax/warning"), ("any", ":my/part")] {
                let claim = format!("(claim (:my/part{star} {ty}) {the})");
                let texts = format!("{claim}{by}{then}");
                let label = format!("{makes}/{reads}/{ty} {the}");
                let written = Rules::read(&texts);
                let claims = parse(&claim)?;
                let a = stored(&tree(&by)?, &claims); let b = stored(&tree(&then)?, &claims);
                let repo = test_repo(&op, &profile).await;
                let branch = repo.branch("main").open().perform(&op).await?;
                let mut out = vec![];
                let told = written.as_ref().ok().map(|r| format!("{:?}", r.told())).unwrap_or_default();
                let mut said_stored = vec![];
                match (a, b) {
                    (Ok(a), Ok(b)) => {
                        let same = told.contains(&a.entity().to_string()) && told.contains(&b.entity().to_string());
                        out.push(format!("told as stored {same}"));
                        branch.transaction().assert(a).assert(b).commit().publish().perform(&op).await?;
                        for f in ["(app/a 2)", "(app/a 4.3 1)", "(app/a \"s\" 1)", "(app/a (foo 1) 2)"] {
                            let made = expand_stored(&[tree(f)?], &mut branch.syntax_rules(), &Approvals::of(&branch), &op).await;
                            said_stored.push(match made { Ok(m) => format!("{} unread {}", m.forms[0].as_ref().map(|m| m.forms.iter().map(ToString::to_string).collect::<Vec<_>>().join(" ")).unwrap_or_else(|e| format!("ERR {}", e.to_string().chars().take(70).collect::<String>())), m.unread.len()), Err(e) => format!("FAIL {}", e.to_string().chars().take(90).collect::<String>()) });
                        }
                    }
                    (a, b) => out.push(format!("NOT STORED {:?} {:?}", a.err().map(|e| e.to_string().chars().rev().take(110).collect::<String>().chars().rev().collect::<String>()), b.err().map(|e| e.to_string().chars().rev().take(110).collect::<String>().chars().rev().collect::<String>()))),
                }
                let mut said = vec![];
                match &written {
                    Err(e) => out.push(format!("TEXT REFUSED {}", e.to_string().chars().take(150).collect::<String>())),
                    Ok(rules) => for f in ["(app/a 2)", "(app/a 4.3 1)", "(app/a \"s\" 1)", "(app/a (foo 1) 2)"] {
                        said.push(match rules.expand(&[tree(f)?], &op).await.map(|mut m| m.remove(0)) { Ok(Ok(m)) => format!("{} unread 0", m.forms.iter().map(ToString::to_string).collect::<Vec<_>>().join(" ")), Ok(Err(e)) => format!("ERR {}", e.to_string().chars().take(70).collect::<String>()), Err(e) => format!("FAIL {}", e.to_string().chars().take(90).collect::<String>()) });
                    }
                }
                let differ = !said.is_empty() && !said_stored.is_empty() && said != said_stored;
                println!("%% {label}: {out:?}{}", if differ { format!("\n%%    DIFFER text {said:?}\n%%         stored {said_stored:?}") } else { format!(" same {:?}", said.first()) });
                if !told.is_empty() { if let Some((l, _, _)) = seen.iter().find(|(_, t, s)| *t == told && *s != said) { println!("%%    ONE ENTITY, TWO ANSWERS with {l}: {said:?}"); } seen.push((label, told, said)); }
            }
        }
    }
    Ok(())
}

/// Whether the entity of a rule tells the types its names are claimed at.
#[tokio::test]
async fn types_apart() -> Result<()> {
    let (op, _) = test_session_with_peer().await;
    for (label, by) in [("4.5", "({:of 2.5 :with 2} math/sum ?x)"), ("4", "({:of 2 :with 2} math/sum ?x)"), ("part", "(?xs collection/member ?x)")] {
        for reads in ["(?f :my/part* ?x)", "(?f :my/part* 4)", "(?f :my/part* 4.5)", "(?f :my/part* ?x) (?x > 4)"] {
            for ty in ["any", "integer", "natural", "float", "text"] {
                let text = format!("(claim (:my/part* {ty}) :my.form/part)(deduce (?f :my/part* ?x) (?f :syntax/form `(app/a ... ?xs)) {by})(deduce (?f :syntax/expansion* `(app/yes)) (?f :syntax/form `(app/a ... _)) {reads})");
                match Rules::read(&text) {
                    Err(e) => println!("%% types {label} {reads} {ty}: REFUSED {}", e.to_string().chars().rev().take(90).collect::<String>().chars().rev().collect::<String>()),
                    Ok(r) => { let m = r.expand(&[tree("(app/a 4)")?], &op).await?.remove(0); println!("%% types {label} {reads} {ty}: {:?} yes {}", r.told().iter().map(|t| t.to_string().chars().take(16).collect::<String>()).collect::<Vec<_>>(), m.is_ok_and(|m| m.forms.iter().any(|f| f.to_string().contains("yes")))); }
                }
            }
        }
    }
    Ok(())
}
