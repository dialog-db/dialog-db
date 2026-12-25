//! A rule used as it is written and from the store. Premises beside a pattern, one line a rule and a form, to compare two
//! heads: what worked and is now refused, and what is accepted and never holds.
use anyhow::Result;
use dialog_notation::syntax_rules::{self, Approvals, Rules, check_on, expand_stored, stored};
use dialog_notation::{Analyzer, Checked, Syntax, apply, parse, read};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

fn tree(t: &str) -> Result<Syntax> { Ok(Syntax::try_from(&read(t)?[0])?) }

#[dialog_common::test]
async fn ways() -> Result<()> {
    let (op, profile) = test_session_with_peer().await;
    let args = ["1", "2", "4.5", ":k", "\"s\"", "true", "(foo 1)", "[1]", "[]", "[1 2]", "[2 :k 1]", "#{1}", "#{1 2}", "{:k 1}", "0 {:k 1}", "1 1", "1 2", ":k :k", "[1] 1", "[[1 2]]", "1 (foo 1)", "t:1", "name", "'(foo 1)", ":n/x"];
    let patterns = ["(app/a ?x)", "(app/a ?x ?y)", "(app/a [... ?x])", "(app/a [?x ... ?y])", "(app/a #{... ?x})", "(app/a ... ?x)", "(app/a 0 {?x ?y})", "(app/a {:k ?x})", "(app/a [... (foo ?x)])", "(app/a (?x ?y))"];
    let premises = ["(?x = 1)", "(?x = \"s\")", "(?x = :k)", "(?x = :n/x)", "(?x = t:1)", "(?x = name)", "(?x = `name)", "(?x = '(foo 1))", "(?x = `(foo 1))", "(?x = `(foo ?z))", "(?x = [1])", "(?x = `[1])", "(?x = [])", "(?x = #{1})", "(?x = `#{1})", "(?x = {:k 1})", "(?x = `{:k 1})", "(?x = [?a ... _])", "(?x = `[?a ... _])", "(?x = [?a ?b])", "(?x = `[... ?a])", "(?x = {:k ?a})", "(?x = `{:k ?a})",
        "(?x = ?y)", "(?y = ?x)", "(?x = ?x)", "(?x > 1)", "(?x >= 1)", "(1 < ?x)", "(?x < ?y)", "(?x != 1)", "(?x = _)", "(?z = 1) (?x = ?z)", "(?z = ?x) (?z = 1)", "(?z = ?x)", "(?z = `(bar ?x))", "(?x collection/member 1)", "(?x collection/member ?m)", "(?x collection/member _)", "(?x collection/member ?m) (?m = 1)", "(?x collection/member ?m) (?m = `(foo ?w))", "(?x collection/member ?m) (integer ?m)", "(?x collection/member `(foo ?w))", "(?x collection/count ?n)", "(?x collection/count 2)", "(?x collection/count ?n) (?n > 1)", "(?x collection/count ?n) (?n = 1)", "(?x collection/first ?m)", "(?x collection/first 1)", "(?x collection/entry ?e)", "(?x collection/length ?n)", "({:of ?x :with 1} math/sum ?r)", "({:of ?x :with 1} math/sum 2)", "(?x text/length ?n)", "(?x text/uppercase ?n)", "(integer ?x)", "(float ?x)", "(keyword ?x)", "(symbol ?x)", "(list ?x)", "(set ?x)", "(map ?x)", "(text ?x)", "(boolean ?x)", "(entity ?x)", "(any ?x)", "(?x : integer)"];
    let own = "(claim (:my/part* any) :my.form/part)(claim (:my/count any) :my.form/count)";
    let mut texts: Vec<(String, String)> = vec![];
    for form in patterns { for premise in premises { for (how, rest) in [("", premise.to_string()), ("unless ", premise.rsplit_once(") (").map_or(format!("(unless {premise})"), |(a, b)| format!("{a}) (unless ({b})")))] {
        texts.push((format!("{form} {how}{premise}"), format!("(deduce (?f :syntax/expansion* `(app/yes)) (?f :syntax/form `{form}) {rest})")));
    }}}
    for premise in premises { for how in ["", "unless "] {
        let rest = if how.is_empty() { premise.to_string() } else { format!("(unless {premise})") };
        if !how.is_empty() && premise.contains(") (") { continue }
        for (l, r) in [("passed part", "(deduce (?f :my/part* ?p) (?f :syntax/form `(app/a ?p)))"), ("passed member", "(deduce (?f :my/part* ?p) (?f :syntax/form `(app/a [... ?ps])) (?ps collection/member ?p))"), ("passed constant", "(deduce (?f :my/part* 1) (?f :syntax/form `(app/a ?p)))"), ("passed record", "(deduce (?f :my/part* {:k ?p}) (?f :syntax/form `(app/a ?p)))"), ("passed count", "(deduce (?f :my/part* ?n) (?f :syntax/form `(app/a [... ?ps])) (?ps collection/count ?n))")] {
            texts.push((format!("{l} {how}{premise}"), format!("{own}{r}(deduce (?f :syntax/expansion* `(app/yes)) (?f :syntax/form `(app/a ... _)) (?f :my/part* ?x) {rest})")));
        }
    }}

    let used = |text: &str| -> String {
        // The variables premises in `when` bind, but for those of another rule.
        let last = &text[text.rfind("(deduce").unwrap()..];
        let body = last.split("(app/yes))").nth(1).unwrap();
        let body = body.split("(unless").next().unwrap();
        ["?x", "?y", "?z", "?a", "?b", "?m", "?w", "?n", "?r", "?e"].into_iter().filter(|v| body.contains(v)).collect::<Vec<_>>().join(" ")
    };
    let said = |c: &Checked| { let mut d: Vec<String> = c.diagnostics().iter().map(|d| format!("{:?} {}", d.severity(), d.message)).collect(); d.sort(); d };
    let rows = |c: &Checked| { let mut d: Vec<String> = c.origin().iter().map(|o| format!("{} {:?} {} {}", o.form, o.relation, o.concluded, o.rule)).collect(); d.sort(); d };
    let mut count = [0usize; 6];
    let uses: Vec<String> = args.iter().map(|a| format!("(app/a {a})")).collect();
    let part: usize = std::env::var("PART")?.parse()?;
    for (_, (name, text)) in texts.iter().enumerate().filter(|(at, _)| at % 4 == part) {
        let vars = used(text);
        let last = text.rfind("(deduce").unwrap();
        let (own, rule) = text.split_at(last);
        let yes = "(?f :syntax/expansion* `(app/yes))";
        let one = rule.replace(yes, &format!("(?f :syntax/expansion* `(app/yes {vars}))"));
        let body = rule.split(yes).nth(1).unwrap();
        let named = format!("(deduce (?f :syntax/expansion* `(assert (t:9 :out/x \"y\"))){body}");
        let warns = format!("(deduce (?f :syntax/warning* \"it holds\"){body}");
        for (kind, rules) in [("alone", format!("{own}{one}")), ("beside", format!("{own}{one}{named}{warns}"))] {
            count[0] += 1;
            let written = Rules::read(&rules);
            let trees = parse(&rules)?;
            let claims: Vec<Syntax> = trees.iter().filter(|t| t.applies() == Some("claim")).cloned().collect();
            let kept: Result<Vec<_>, _> = trees.iter().filter(|t| t.applies() == Some("deduce")).map(|t| stored(t, &claims)).collect();
            let (written, kept) = match (written, kept) {
                (Ok(w), Ok(k)) => (w, k),
                (Err(_), Err(_)) => { count[1] += 1; continue }
                (Ok(_), Err(e)) => { count[2] += 1; if kind == "alone" { println!("%%NOTSTORED {name}\t{}", e.to_string().replace('\n', " ").chars().rev().take(110).collect::<String>().chars().rev().collect::<String>()); } continue }
                (Err(e), Ok(_)) => { count[3] += 1; println!("%%ONLY STORED {kind} {name}\t{e}"); continue }
            };
            let entities: Vec<_> = kept.iter().map(|k| k.entity().clone()).collect();
            if written.told() != entities { println!("%%NAMES {kind} {name}\t{:?} {:?}", written.told(), entities); }
            let repo = test_repo(&op, &profile).await;
            let branch = repo.branch("main").open().perform(&op).await?;
            let out = "(claim (:out/x text) :demo.out/x)";
            let mut analyzer = Analyzer::new()?;
            let defines = format!("{out}{rules}");
            let checked = check_on(&analyzer, &branch, &defines, &op).await?;
            if checked.refusals().next().is_some() { count[4] += 1; println!("%%REFUSED DEFINED {kind} {name}\t{:?}", said(&checked)); continue }
            apply(&mut analyzer, &branch, &checked, &op).await?;
            let mut wrong = vec![];
            for a in &uses {
                let f = tree(a)?;
                let by_text = written.expand(&[f.clone()], &op).await?.remove(0).map(|m| { let mut f: Vec<_> = m.forms.iter().map(ToString::to_string).collect(); f.sort(); let mut w = m.warnings.clone(); w.sort(); (f, w, m.through.len()) }).map_err(|e| e.to_string());
                let made = expand_stored(&[f], &mut branch.syntax_rules(), &Approvals::of(&branch), &op).await?;
                let unread = made.unread.len();
                let by_branch = made.forms.into_iter().next().unwrap().map(|m| { let mut f: Vec<_> = m.forms.iter().map(ToString::to_string).collect(); f.sort(); let mut w = m.warnings.clone(); w.sort(); (f, w, m.through.len()) }).map_err(|e| e.to_string());
                if by_text != by_branch || unread > 0 { wrong.push(format!("{a}: text {by_text:?} branch {by_branch:?} unread {unread}")); }
            }
            let document = format!("{out}{}", uses.join("\n"));
            let alone = syntax_rules::check(&Analyzer::new()?, &format!("{defines}{}", uses.join("\n")), &op).await?;
            let there = check_on(&Analyzer::new()?, &branch, &document, &op).await?;
            let both = check_on(&Analyzer::new()?, &branch, &format!("{defines}{}", uses.join("\n")), &op).await?;
            for (how, other) in [("stored", &there), ("both", &both)] {
                let (a, b) = (said(&alone), said(other));
                if a != b { let d: Vec<_> = a.iter().filter(|x| !b.contains(x)).take(1).collect(); let e: Vec<_> = b.iter().filter(|x| !a.contains(x)).take(1).collect(); wrong.push(format!("DIAGNOSTICS {how}: only text {d:?} only {how} {e:?}")); }
                let (a, b) = (rows(&alone), rows(other));
                if a != b { let d: Vec<_> = a.iter().filter(|x| !b.contains(x)).take(1).collect(); let e: Vec<_> = b.iter().filter(|x| !a.contains(x)).take(1).collect(); wrong.push(format!("ORIGIN {how}: only text {d:?} only {how} {e:?} ({} {})", a.len(), b.len())); }
            }
            if !wrong.is_empty() { count[5] += 1; println!("%%DIFFER {kind} {name}\t{}\t{}", wrong.len(), wrong.iter().take(3).cloned().collect::<Vec<_>>().join(" ;; ").replace('\n', " ")); }
        }
    }
    println!("%%all {} refused by both {} not stored {} only stored {} refused defined {} differ {}", count[0], count[1], count[2], count[3], count[4], count[5]);
    Ok(())
}
