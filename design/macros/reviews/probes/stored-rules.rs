#![allow(deprecated)]
use anyhow::Result;
use dialog_corpus::{Composite, Entity, Relation, Value};
use dialog_notation::syntax_rules::{Rules, stored, told};
use dialog_notation::{Syntax, read};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::definition::Definition;
use dialog_query::definition::syntax::SyntaxRule;

fn tree(t: &str) -> Result<Syntax> { Ok(Syntax::try_from(&read(t)?[0])?) }

/// `value` with each relation `from` made `to`.
fn swap(value: &Value, from: &Value, to: &Value) -> Value {
    if value == from { return to.clone(); }
    let Value::Composite(held) = value else { return value.clone() };
    let items = || held.items().map(|i| swap(&i, from, to)).collect::<Vec<_>>();
    Value::Composite(if held.is_map() {
        Composite::map(held.entries().filter(|(k, _)| k != &Value::String("version".into())).map(|(k, v)| (k, swap(&v, from, to)))).unwrap()
    } else if held.is_set() { Composite::set(items()).unwrap() }
    else if held.is_tuple() { Composite::tuple(items()).unwrap() }
    else { Composite::list(items()).unwrap() })
}

#[tokio::test]
async fn relations() -> Result<()> {
    for name in ["app.x/a b", "app.x/a)(b", "app.x/a*", "app.x/a\nb", "app.x/a;b", "app.x/a\"b", "app.x/a,b", "app.x/a`b", "syntax/expansion", "syntax/warning", "syntax/form", "app.x/...", "app.x/a{b"] {
        match Relation::try_from(name.to_string()) { Ok(_) => println!("## relation {name:?} ok"), Err(e) => println!("## relation {name:?} refused {e}") }
    }
    let claims = vec![tree("(claim (:app.p/q* any) :app.p/q)")?];
    let rule = stored(&tree("(deduce {:when #{(?f :syntax/form `(app/in ?x))} :assert #{(?f :app.p/q* `(app/out ?x))}})")?, &claims)?;
    println!("## value {}", told([&rule])?.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(" | "));
    let (op, _p) = test_session_with_peer().await;
    for name in ["app.x/a b", "app.x/a)(b", "app.x/a*", "app.x/a;b", "syntax/expansion", "syntax/warning", "syntax/error", "app.x/..."] {
        let Ok(relation) = Relation::try_from(name.to_string()) else { continue };
        let from: Entity = "app.p/q:".parse()?;
        let Ok(to) = format!("{relation}:").parse::<Entity>() else { println!("## {name:?}: no entity"); continue };
        let value = swap(&rule.value().clone(), &Value::Entity(from.clone()), &Value::Entity(to));
        let made = Definition::read(&value).map_err(|e| e.to_string()).and_then(|d| SyntaxRule::new(&d).map_err(|e| e.to_string()));
        let made = match made { Ok(m) => m, Err(e) => { println!("## {name:?}: rule refused {e}"); continue } };
        println!("## {name:?}: accepted, concludes {:?}", made.concludes());
        match told([&made]) {
            Err(e) => println!("##   told refused {e}"),
            Ok(forms) => {
                println!("##   told {}", forms.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(" | "));
                match Rules::of(&forms) {
                    Err(e) => println!("##   driver refused {e}"),
                    Ok(rules) => for x in rules.expand(&[tree("(app/in 1)")?], &op).await? { println!("##   expands {:?}", x.map(|x| (x.forms.iter().map(|f| f.to_string()).collect::<Vec<_>>(), x.warnings.len()))); },
                }
            }
        }
    }
    Ok(())
}

/// Rules an author writes, stored and told again: the same expansion?
#[tokio::test]
async fn round() -> Result<()> {
    let (op, _p) = test_session_with_peer().await;
    for (pattern, template, form) in [
        ("(app/in ?x)", "(app/out ?x \"a\\\"b\" 1.5 -3 true :k todo:1)", "(app/in 1)"),
        ("(app/in {:a (option ?x) ... _})", "(app/out ?x)", "(app/in {:a 1})"),
        ("(app/in {:a ?x})", "(app/out {:b ?x})", "(app/in {:a 1})"),
        ("(app/in a: ?x)", "(app/out b: ?x)", "(app/in a: 1)"),
        ("(app/in ... {?k ?v})", "(app/out {... {?k ?v}})", "(app/in :a 1 :b 2)"),
        ("(app/in ... (a ?x))", "(app/out ... ?x)", "(app/in (a 1) (a 2))"),
        ("(app/in ?x)", "(app/out ?new ?x)", "(app/in 1)"),
        ("(app/in ?x)", "(app/out ?0 ?x)", "(app/in 1)"),
        ("(app/in ?x)", "(app/out (deduce {:when #{(?q :a/b ?x)}}))", "(app/in 1)"),
        ("(app/in #{})", "(app/out #{} [] {})", "(app/in #{})"),
        ("(app/in ?x ?x)", "(app/out ?x)", "(app/in 1 1)"),
        ("(app/in _ ?x)", "(app/out ?x)", "(app/in 1 2)"),
        ("(app/in (option ?x))", "(app/out ?x)", "(app/in (option 3))"),
        ("(app/in ?x)", "(app/out '(quote ?x) ?x)", "(app/in 1)"),
        ("(app/in ?x)", "(app/out (... ?x))", "(app/in 1)"),
        ("(app/in [?a ... ?r])", "(app/out ?r [... ?r ?a])", "(app/in [1 2 3])"),
        ("(app/in ?x)", "(app/out 4 4.0 (integer 4) (float32 0.1))", "(app/in 1)"),
        ("(app/in ?x)", "(app/out bare x/y ?x)", "(app/in 1)"),
    ] {
        let text = format!("(deduce {{:when #{{(?f :syntax/form `{pattern})}} :assert #{{(?f :syntax/expansion `{template})}}}})");
        let written = match tree(&text) { Ok(t) => t, Err(e) => { println!("%% {pattern} -> {template}: unread {e}"); continue } };
        let forms = [tree(form)?];
        let say = |x: Vec<Result<dialog_notation::syntax_rules::Expanded, dialog_notation::Error>>| x.into_iter().map(|x| match x { Ok(x) => x.forms.iter().map(|f| f.to_string()).collect::<Vec<_>>().join(" "), Err(e) => format!("ERR {e}") }).collect::<Vec<_>>().join(" ");
        let here = match Rules::of(&[written.clone()]) { Ok(r) => say(r.expand(&forms, &op).await?), Err(e) => format!("REFUSED {e}") };
        let there = match stored(&written, &[]) { Err(e) => format!("NOT STORED {e}"), Ok(rule) => match told([&rule]).and_then(|f| Rules::of(&f)) { Ok(r) => say(r.expand(&forms, &op).await?), Err(e) => format!("REFUSED {e}") } };
        println!("%% {} {pattern} -> {template}\n%%     here  {here}\n%%     there {there}", if here == there { "same" } else { "DIFF" });
    }
    Ok(())
}
