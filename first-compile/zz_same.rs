//! Scratch of a review (#2695): what each view of the documents in `DOCS`
//! (parted by a line `====`) compiles to, one line for each in `OUT`, so that
//! two builds are compared by comparing the files. `FULL` writes it whole.
use crate::phase::compile::Shapes;
use crate::view::shape::Shaped;
use crate::{Analyzer, Step};
use std::collections::BTreeMap;
use std::io::Write as _;

/// The text of what was compiled, each generated name by its order, each map
/// with no order of its own by its letters alone.
fn said(of: &str) -> String {
    let mut plain = String::new();
    let mut rest = of;
    while let Some(at) = ["by_name: {", "tied: {"].iter().filter_map(|m| rest.find(m)).min() {
        plain.push_str(&rest[..at]);
        let (mut depth, mut end, mut quoted, mut escaped) = (0usize, rest.len(), false, false);
        for (i, c) in rest[at..].char_indices() {
            match c {
                _ if escaped => escaped = false,
                '\\' => escaped = true,
                '"' => quoted = !quoted,
                '{' if !quoted => depth += 1,
                '}' if !quoted => { depth -= 1; if depth == 0 { end = at + i + 1; break; } }
                _ => {}
            }
        }
        let mut held: Vec<char> = rest[at..end].chars().filter(|c| !c.is_ascii_digit()).collect();
        held.sort_unstable();
        plain.push_str(&rest[at..at + 4]);
        plain.extend(held);
        rest = &rest[end..];
    }
    plain.push_str(rest);
    let mut names: BTreeMap<String, usize> = BTreeMap::new();
    let (mut out, mut word) = (String::new(), String::new());
    for c in plain.chars().chain([' ']) {
        if c.is_alphanumeric() || c == '_' { word.push(c); continue; }
        if word.strip_prefix("__").is_some_and(|n| !n.is_empty() && n.chars().all(|c| c.is_ascii_digit())) {
            let next = names.len();
            out.push_str(&format!("#{}", names.entry(word.clone()).or_insert(next)));
        } else { out.push_str(&word); }
        word.clear();
        out.push(c);
    }
    out
}

fn hash(of: &[u8]) -> u64 { of.iter().fold(0xcbf29ce484222325, |h, b| (h ^ *b as u64).wrapping_mul(0x100000001b3)) }

fn rules(shaped: &[Shaped]) -> String {
    let all = shaped.iter().flat_map(|s| s.stored.iter().chain(&s.laid));
    all.map(|rule| {
        let heads = match rule.heads() { Ok(heads) => heads.iter().map(|h| h.rule.this().to_string()).collect::<Vec<_>>().join("+"), Err(e) => format!("NO HEADS {e:?}") };
        let bytes = rule.encode();
        let read = dialog_query::DeductiveRule::decode(&bytes).is_ok_and(|r| r.this() == rule.this());
        format!("{}/{:x}/{heads}/{read}", rule.this(), hash(&bytes))
    }).collect::<Vec<_>>().join(" ")
}

#[test]
fn zz_same() {
    let text = std::fs::read_to_string(std::env::var("DOCS").unwrap()).unwrap();
    let mut out = std::io::BufWriter::new(std::fs::File::create(std::env::var("OUT").unwrap()).unwrap());
    let full = std::env::var("FULL").is_ok();
    let (mut author, mut started) = (std::time::Duration::ZERO, std::time::Duration::ZERO);
    let (mut views, mut unlike) = (0, 0);
    for (doc, text) in text.split("\n====\n").enumerate() {
        let mut analyzer = Analyzer::new().unwrap().with_policies(crate::view::policy::for_unit_tests::policies());
        let analysis = analyzer.take(&crate::parse_document(text).trees);
        for d in &analysis.diagnostics { writeln!(out, "{doc}\tdiagnostic\t{}", d.message.replace(['\n', '\t'], " ")).unwrap(); }
        let mut shapes = Shapes::new();
        for (at, form) in analysis.analyzed.iter().enumerate() {
            let start = std::time::Instant::now();
            let steps = crate::compile::compiled_with(form, &shapes);
            let took = start.elapsed();
            let steps = match steps { Ok(steps) => steps, Err(e) => { writeln!(out, "{doc}\t{at}\tERR {}", e.to_string().replace(['\n', '\t'], " ")).unwrap(); continue; } };
            let whole = said(&format!("{steps:?}"));
            let own: Vec<Shaped> = steps.into_iter().filter_map(|s| match s { Step::Shaped(s) => Some(*s), _ => None }).collect();
            if own.is_empty() { writeln!(out, "{doc}\t{at}\tother {:x}", hash(whole.as_bytes())).unwrap(); continue; }
            views += 1;
            author += took;
            writeln!(out, "{doc}\t{at}\t{} {:x} {}", own[0].name, hash(whole.as_bytes()), rules(&own)).unwrap();
            if full { writeln!(out, "{whole}").unwrap(); }
            // As a program that starts: the rule read from its bytes, then the form,
            // under the shapes read so far and under none.
            if let Some(rule) = own[0].rule() {
                let kept = super::kept::stored(&rule.this(), &rule.encode());
                for (way, under) in [("so far", &shapes), ("alone", &Shapes::new())] {
                    let start = std::time::Instant::now();
                    let again = super::kept::compiled(&rule.this(), form, under);
                    started += start.elapsed();
                    let line = match &again { Ok(again) => format!("{:x} {}", hash(said(&format!("{again:?}")).as_bytes()), rules(again)), Err(e) => format!("ERR {e}") };
                    if way == "so far" && again.as_ref().is_ok_and(|again| said(&format!("{again:?}")) != said(&format!("{own:?}"))) { unlike += 1; writeln!(out, "{doc}\t{at}\tUNLIKE {way}").unwrap(); }
                    writeln!(out, "{doc}\t{at}\t  read {} {way}: {}", kept.is_some(), line.replace(['\n', '\t'], " ")).unwrap();
                }
            }
            for shaped in own { shapes.insert(shaped.name.clone(), shaped); }
        }
    }
    eprintln!("{views} views, {unlike} unlike read again; author {author:?}, read {started:?}");
}
