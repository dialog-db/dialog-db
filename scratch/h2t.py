p='rust/dialog-notation/tests/shaped.rs'
s=open(p).read()
anchor='/// Todos, for the implicit key.\n'
assert anchor in s
new='''/// `BOARDS` with `before` written before the shaped rule.
fn boards_with(before: &str) -> String {
    let at = BOARDS.find("(rule").expect("the shaped rule");
    format!("{}{before}\\n{}", &BOARDS[..at], &BOARDS[at..])
}

/// What a form means does not hang on where it is written: a select of
/// a shaped rule's relation written before the rule is its subscription,
/// as one after it is, and a rule reading it for a filter is refused
/// there as after.
#[dialog_common::test]
fn it_reads_a_shape_whatever_its_place_in_the_document() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let checked = checked(&mut analyzer, &boards_with("(select (b:1 :board/view ?v))"))?;
    let subscribed = checked
        .steps()
        .iter()
        .filter(|step| matches!(step, Step::Subscribed(_)))
        .count();
    let shaped = checked
        .steps()
        .iter()
        .position(|step| matches!(step, Step::Shaped(_)));
    let select = checked
        .steps()
        .iter()
        .position(|step| matches!(step, Step::Subscribed(_)));
    assert_eq!(subscribed, 1, "the select is the shape's subscription");
    assert!(select < shaped, "and stands where it is written");

    let mut analyzer = Analyzer::new()?;
    let refused = check(
        &mut analyzer,
        &boards_with("(rule (?b :board/busy true) (?b :board/view {:lists ?l}) (?l != []))"),
    );
    let refusal = refused
        .refusals()
        .next()
        .and_then(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(&refusal, Some(Error::Unsupported(why)) if why.contains("kept as a shape")),
        "{refusal:?}"
    );
    assert!(refused.steps().is_empty(), "a refused document installs nothing");
    Ok(())
}

/// A relation a rule kept on the branch reads as stored is not kept as
/// a shape by a later document: nothing of a shape is stored, so the
/// kept rule would read nothing. The later document is refused with
/// `ShapeError::Stored`, and the analyzer keeps no shape of it.
#[dialog_common::test]
fn it_refuses_a_shape_of_a_relation_a_kept_rule_reads_as_stored() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let at = BOARDS.find("(rule").expect("the shaped rule");
    let claims = &BOARDS[..at];
    checked(
        &mut analyzer,
        &format!("{claims}\\n(rule (?b :board/busy true) (?b :board/view ?v))"),
    )?;
    let refused = check(&mut analyzer, &BOARDS[at..]);
    let refusal = refused
        .refusals()
        .next()
        .and_then(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(
            &refusal,
            Some(Error::Shape(ShapeError::Stored { relation })) if relation == "app.board/view"
        ),
        "{refusal:?}"
    );
    assert!(refused.steps().is_empty(), "nothing is installed");
    let select = check(&mut analyzer, "(select (b:1 :board/view ?v))");
    assert!(
        !select
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Subscribed(_))),
        "no shape of it is kept"
    );
    Ok(())
}

'''
s=s.replace(anchor,new+anchor,1)
s=s.replace("use dialog_notation::{Analyzer, Answer, Checked, Error, Step, answer, check, stage};","use dialog_notation::view::shape::ShapeError;\nuse dialog_notation::{Analyzer, Answer, Checked, Error, Step, answer, check, stage};",1)
open(p,'w').write(s)
