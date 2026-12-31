import sys
p='/home/user/%s/rust/dialog-notation/tests/select_trips.rs'%sys.argv[1]; s=open(p).read()
if 'zz_views' not in s:
    s=s.replace('''        let mut analyzer = Analyzer::new()?;
        let stored = check(&analyzer, stored);''','''        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let told = check(&analyzer, &claims());
        analyzer.applied(&told);
        let stored = check(&analyzer, stored);
        eprintln!("STORED {:?}", stored.refusals().map(|d| d.message.clone()).collect::<Vec<_>>());''')
    s=s.replace('''        let checked = check(&analyzer, text);
        assert_eq!(checked.refusals().next(), None);
        simulation::lockstep(true);''','''        let mut checked = check(&analyzer, text);
        let zz = !stored.is_empty();
        if !zz { assert_eq!(checked.refusals().next(), None); }
        simulation::lockstep(true);''')
    s=s.replace('''        let tally = simulation::tally();
        let answers = match layers {''','''        let tally = simulation::tally();
        if zz {
            checked = dialog_notation::check_on(&analyzer, &branch, text, &session).await?;
            let drawn = checked.steps().iter().filter(|s| matches!(s, dialog_notation::Step::Subscribed(_))).count();
            eprintln!("  check: {} trips, {} drawn, said {:?}", started.elapsed().as_millis(), drawn, checked.diagnostics().iter().map(|d| d.message.clone()).collect::<Vec<_>>());
        }
        let answers = match layers {''')
    s+='''
/// Scratch of a review: stored views opened by a replica that holds nothing.
#[dialog_common::test]
async fn zz_views() -> Result<()> {
    let mut stored = String::new();
    for at in 0..12 {
        writeln!(stored, "(concept :v{at}/line :the app.v{at}/line :as {{:html any}}) (concept :w{at}/line :the app.w{at}/line :as {{:html any}})")?;
        writeln!(stored, "(view/html (?t :v{at}/line [:ul [:b \\"{at}\\"] ... (distinct [:i ?x])]) (?t :k{k}/v* _) (?t :k{k}/v* ?x))", k = at * 9)?;
        writeln!(stored, "(view/html (app:main :w{at}/line [:ul ... (distinct [:li {{:id ?t}} ?h])]) (?t :v{at}/line {{:html ?h}}))")?;
    }
    let concepts: String = (0..12).map(|at| format!("(concept :v{at}/line :the app.v{at}/line :as {{:html any}}) (concept :w{at}/line :the app.w{at}/line :as {{:html any}})\\n")).collect();
    let mut texts = Vec::new();
    for many in [1, 2, 4, 12] {
        for of in ["v", "w"] {
            let selects: String = (0..many).map(|at| format!("(select (?t :{of}{at}/line {{:html ?h}}))\\n")).collect();
            texts.push(format!("{concepts}{selects}"));
        }
    }
    let runs: Vec<(&str, Range<u64>)> = texts.iter().map(|t| (t.as_str(), 0..0)).collect();
    for layers in [1, 2] {
        for (at, cost) in costs_over(&stored, &runs, layers).await?.iter().enumerate() {
            let rows: usize = cost.answers.iter().map(Vec::len).sum();
            eprintln!("COST layers {layers} text {at}: trips {} requests {} failed {} rows {rows}", cost.trips, cost.requests, cost.failed);
        }
    }
    Ok(())
}
'''
    open(p,'w').write(s)
