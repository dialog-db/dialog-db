
/// Item 3: errors that quote a list written left of `=`, after the
/// rewrite; and the forms the new self-held check does not cover.
#[dialog_common::test]
async fn rvg_rewrite_quotes() -> Result<()> {
    for (label, body) in [
        ("two-lists", "(select (?p :app/title ?t) ([:h1 ?t] = ?h) ([:h2 ?t] = ?h))"),
        ("two-lists-right", "(select (?p :app/title ?t) (?h = [:h1 ?t]) (?h = [:h2 ?t]))"),
        ("unbound-in-left", "(select (?p :app/title ?t) ([:h1 ?z] = ?h))"),
        ("unbound-in-right", "(select (?p :app/title ?t) (?h = [:h1 ?z]))"),
        ("spread-left", "(view/html (?p :app/page ?h) (?p :app/title ?t) ([:ul (... ?t)] = ?h))"),
        ("spread-right", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:ul (... ?t)]))"),
        ("concept-left-const", "(concept (?p :app/c {:v ?h}) (?p :app/title ?t) ([:h1 ?t] = ?h) (?h = 5))"),
        ("retract-premised", "(retract (?p :app/cached ?h) (?p :app/title ?t) (?h = [1 ?t]) (?h = ?t))"),
        ("assert-premised-circular", "(assert (?p :app/cached ?h) (?p :app/title ?t) (?h = [1 ?x]) (?x = [2 ?h]))"),
        ("map-in-view", "(view/html (?p :app/page ?h) (?p :app/title ?t) (?h = [:div ?m]) (?m = {:a ?h}))"),
    ] {
        let text = format!("{M2BASE}\n{body}");
        println!("PROBE rq check {label}: {:?}", messages(&text));
        let mut nb = Notebook::open().await?;
        say(&mut nb, &format!("rq {label} apply"), &text).await;
        say(&mut nb, &format!("rq {label} cached"), "(select (?p :app/cached ?v))").await;
    }
    // Optional member in a wrapped view: the element left out, the row kept?
    let mut nb = Notebook::open().await?;
    say(&mut nb, "optw setup", r#"(claim (:o/title text) :demo.o/title)
(claim (:o/due text) :demo.o/due)
(claim (:o/card {:title text :due (option text)}) :demo.o/card)
(concept (?o :o/card {:title ?t :due (option ?d)}) (?o :o/title ?t) (?o :o/due (option ?d)))
(claim (:o/page {:html any}) :demo.o/page)
(view/html (?o :o/page [:div [:h1 ?t] [:p ?d]]) (?o :o/card {:title ?t :due (option ?d)}))
(assert (o:1 :o/title "a")) (assert (o:1 :o/due "mon")) (assert (o:2 :o/title "b"))"#).await;
    say(&mut nb, "optw read", "(select (?o :o/page {:html ?h}))").await;
    Ok(())
}
