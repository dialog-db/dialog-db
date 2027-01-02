//! A rule that picks in its head, `(max ?p :by ?r)`, picks among all that its
//! premises find, and concludes what it picked only where the claim it
//! concludes into takes it (#2195). Where it does not, the rule concludes
//! nothing: neither what it picked nor the best of those that would have
//! fitted, which would say of a value that it is the greatest when it is not.
//! Where nothing it can pick is taken, the rule is refused (#2460).

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Error, Step};
use dialog_query::DeductiveRule;
use dialog_repository::Download;

#[path = "support/session.rs"]
#[allow(dead_code)]
mod session;
use session::Notebook;

const CLAIMS: &str = "
    (concept :t/any :the fit.t/any :as entity)
    (concept :t/rec :the fit.t/rec :as {:p entity :r natural})
    (concept :t/mix :the fit.t/mix :as {:p any :r natural})
    (concept :t/edge :the fit.t/edge :as entity)
    (concept :o/one :the fit.o/one :as #[:low])
    (concept :o/case :the fit.o/case :as #[:low :mid])
    (concept :o/text :the fit.o/text :as text)
    (concept :o/size :the fit.o/size :as natural8)
    (concept :o/any :the fit.o/any :as any)
    (concept :o/row :the fit.o/row :as {:v #[:low :mid] :r natural})
    (concept :o/line :the fit.o/line :as {:v text :r natural})
    (concept :o/note :the fit.o/note :as {:v #[:low :mid] :r natural :of (option text)})";

/// Each rule, the relation it concludes and what it finds: with the greatest
/// of what it ranks out of the claim, and then without that one.
const PICKS: [(&str, &str, &str, &str); 13] = [
    (
        "(rule (deduce (?t :o/one (max ?p))) (?t :t/any* ?p))",
        ":o/one",
        "",
        ":low",
    ),
    (
        "(rule (deduce (?t :o/one (min ?p))) (?t :t/any* ?p))",
        ":o/one",
        ":low",
        ":low",
    ),
    (
        "(rule (deduce (?t :o/case (max ?p :by ?r))) (?t :t/rec* {:p ?p :r ?r}))",
        ":o/case",
        "",
        ":mid",
    ),
    (
        "(rule (deduce (?t :o/case (min ?p :by ?r))) (?t :t/rec* {:p ?p :r ?r}))",
        ":o/case",
        ":low",
        ":low",
    ),
    (
        "(rule (deduce (?t :o/row (max {:v ?p :r ?r} :by ?r))) (?t :t/rec* {:p ?p :r ?r}))",
        ":o/row",
        "",
        "{:r 2 :v :mid}",
    ),
    (
        "(rule (deduce (?t :o/row (max {:v ?p :r ?r} :by ?r))) (?t :t/rec* {:p ?p :r ?r}))",
        ":o/row",
        "",
        "{:r 2 :v :mid}",
    ),
    (
        "(rule (deduce (?t :o/note (max {:v ?p :r ?r} :by ?r))) (?t :t/rec* {:p ?p :r ?r}))",
        ":o/note",
        "",
        "{:r 2 :v :mid}",
    ),
    (
        "(rule (deduce (?t :o/note (max {:v ?p :r ?r :of \"it\"} :by ?r))) (?t :t/rec* {:p ?p :r ?r}))",
        ":o/note",
        "",
        "{:of \"it\" :r 2 :v :mid}",
    ),
    (
        "(rule (deduce (?t :o/text (max ?p :by ?r))) (?t :t/mix* {:p ?p :r ?r}))",
        ":o/text",
        "",
        "\"b\"",
    ),
    (
        "(rule (deduce (?t :o/line (max {:v ?p :r ?r} :by ?r))) (?t :t/mix* {:p ?p :r ?r}))",
        ":o/line",
        "",
        "{:r 2 :v \"b\"}",
    ),
    (
        "(rule (deduce (?t :o/size (min ?p :by ?r))) (?t :t/mix* {:p ?p :r ?r}))",
        ":o/size",
        "",
        "",
    ),
    (
        "(rule (deduce (?t :o/any (max ?p :by ?r))) (?t :t/mix* {:p ?p :r ?r}))",
        ":o/any",
        ":zzz",
        "\"b\"",
    ),
    (
        "(rule (deduce (?t :o/case (max ?p :by ?r))) (?t :t/edge* ?u) (?u :t/rec* {:p ?p :r ?r}))",
        ":o/case",
        "",
        ":mid",
    ),
];

const FACTS: [&str; 10] = [
    "(t:1 :t/any* :low)",
    "(t:1 :t/any* :zzz)",
    "(t:1 :t/rec* {:p :low :r 1})",
    "(t:1 :t/rec* {:p :mid :r 2})",
    "(t:1 :t/rec* {:p :zzz :r 9})",
    "(t:1 :t/mix* {:p 300 :r 1})",
    "(t:1 :t/mix* {:p \"b\" :r 2})",
    "(t:1 :t/mix* {:p :zzz :r 9})",
    "(t:1 :t/edge* t:1)",
    "(t:2 :t/any* :low)",
];

/// Those of [`FACTS`] that rank greatest and are no value of a claim.
const GREATEST: [&str; 3] = [
    "(t:1 :t/any* :zzz)",
    "(t:1 :t/rec* {:p :zzz :r 9})",
    "(t:1 :t/mix* {:p :zzz :r 9})",
];

/// What `t:1` is concluded to be in `relation`, by a read of it.
async fn said(book: &mut Notebook, relation: &str) -> Result<String> {
    let (rows, _) = book.submit(&format!("(t:1 {relation} ?x)")).await?;
    let said = format!("(t:1 {relation} ");
    let rows: Vec<&str> = rows
        .iter()
        .map(|row| {
            row.strip_prefix(&said)
                .and_then(|row| row.strip_suffix(')'))
                .unwrap_or(row)
        })
        .collect();
    Ok(rows.join(" "))
}

/// The rule stands before the facts and after them, and what it concludes
/// follows them: what ranks greatest is taken back, and then said again.
#[dialog_common::test]
async fn it_concludes_what_it_picked_only_where_the_claim_takes_it() -> Result<()> {
    for (rule, relation, whole, rest) in PICKS {
        for first in [true, false] {
            let mut book = Notebook::open().await?;
            book.submit(CLAIMS).await?;
            if first {
                book.submit(rule).await?;
            }
            for fact in FACTS {
                book.submit(&format!("(assert {fact})")).await?;
            }
            if !first {
                book.submit(rule).await?;
            }
            assert_eq!(said(&mut book, relation).await?, whole, "{rule} {first}");
            for fact in GREATEST {
                book.submit(&format!("(retract {fact})")).await?;
            }
            assert_eq!(said(&mut book, relation).await?, rest, "{rule} {first}");
            for fact in GREATEST {
                book.submit(&format!("(assert {fact})")).await?;
            }
            assert_eq!(said(&mut book, relation).await?, whole, "{rule} {first}");
        }
    }
    Ok(())
}

/// What the pick is of may come out of a cycle, with the rules saved in any
/// order.
#[dialog_common::test]
async fn it_picks_so_over_what_a_cycle_concludes() -> Result<()> {
    let rules = [
        "(rule (deduce (?t :t/rec* {:p ?p :r ?r})) (?t :t/edge* ?u) (?u :t/rec* {:p ?p :r ?r}))",
        "(rule (deduce (?t :o/case (max ?p :by ?r))) (?t :t/rec* {:p ?p :r ?r}))",
        "(rule (deduce (?t :o/row (max {:v ?p :r ?r} :by ?r))) (?t :t/rec* {:p ?p :r ?r}))",
    ];
    for order in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let mut book = Notebook::open().await?;
        book.submit(CLAIMS).await?;
        for at in order {
            book.submit(rules[at]).await?;
        }
        for fact in [
            "(t:1 :t/edge* t:2)",
            "(t:2 :t/edge* t:1)",
            "(t:1 :t/rec* {:p :mid :r 1})",
            "(t:2 :t/rec* {:p :zzz :r 9})",
        ] {
            book.submit(&format!("(assert {fact})")).await?;
        }
        assert_eq!(said(&mut book, ":o/case").await?, "", "{order:?}");
        assert_eq!(said(&mut book, ":o/row").await?, "", "{order:?}");
        book.submit("(retract (t:2 :t/rec* {:p :zzz :r 9}))")
            .await?;
        assert_eq!(said(&mut book, ":o/case").await?, ":mid", "{order:?}");
        assert_eq!(
            said(&mut book, ":o/row").await?,
            "{:r 1 :v :mid}",
            "{order:?}"
        );
    }
    Ok(())
}

/// A rule carries what its claim takes: pulled by a replica that has made no
/// claim of the relation, or a wider one, it concludes what it does at home.
#[dialog_common::test]
async fn it_concludes_the_same_where_a_peer_pulls_the_rule() -> Result<()> {
    for (rule, relation) in [
        (
            "(rule (deduce (?t :o/case (max ?p :by ?r))) (?t :t/rec* {:p ?p :r ?r}))",
            ":o/case",
        ),
        (
            "(rule (deduce (?t :o/row (max {:v ?p :r ?r} :by ?r))) (?t :t/rec* {:p ?p :r ?r}))",
            ":o/row",
        ),
    ] {
        let branches = Notebook::open_branches(&["main", "peer"]).await?;
        let [mut book, mut peer]: [Notebook; 2] = branches.try_into().ok().expect("two");
        peer.submit(CLAIMS).await?;
        peer.submit(rule).await?;
        for fact in &FACTS[2..5] {
            peer.submit(&format!("(assert {fact})")).await?;
        }
        book.branch
            .pull(Download::MinimalRanges)
            .from(&peer.branch)
            .perform(&book.operator)
            .await?;
        book.submit(
            "(concept :o/case :the fit.o/case :as any)
             (concept :o/row :the fit.o/row :as any)
             (concept :t/rec :the fit.t/rec :as {:p entity :r natural})",
        )
        .await?;
        assert_eq!(said(&mut book, relation).await?, "", "{rule}");
        book.submit("(retract (t:1 :t/rec* {:p :zzz :r 9}))")
            .await?;
        assert!(said(&mut book, relation).await?.contains(":mid"), "{rule}");
    }
    Ok(())
}

/// A rule a peer saved under a claim of another type says nothing to a reader
/// whose claim does not take what it picked.
#[dialog_common::test]
async fn it_reads_nothing_of_a_peers_pick_of_another_type() -> Result<()> {
    let branches = Notebook::open_branches(&["main", "peer"]).await?;
    let [mut book, mut peer]: [Notebook; 2] = branches.try_into().ok().expect("two");
    peer.submit(
        "(concept :t/rec :the fit.t/rec :as {:p entity :r natural})
         (concept :o/text :the fit.o/text :as entity)",
    )
    .await?;
    peer.submit("(rule (deduce (?t :o/text (max ?p :by ?r))) (?t :t/rec* {:p ?p :r ?r}))")
        .await?;
    for fact in &FACTS[2..5] {
        peer.submit(&format!("(assert {fact})")).await?;
    }
    assert_eq!(said(&mut peer, ":o/text").await?, ":zzz");
    book.branch
        .pull(Download::MinimalRanges)
        .from(&peer.branch)
        .perform(&book.operator)
        .await?;
    book.submit(CLAIMS).await?;
    assert_eq!(said(&mut book, ":o/text").await?, "");
    Ok(())
}

/// Kept live, a pick goes and comes as what ranks greatest does.
#[dialog_common::test]
async fn it_keeps_the_pick_live() -> Result<()> {
    let mut book = Notebook::open().await?;
    book.submit(CLAIMS).await?;
    for (rule, ..) in [PICKS[2], PICKS[4], PICKS[6]] {
        book.submit(rule).await?;
    }
    for relation in [":o/case", ":o/row", ":o/note"] {
        let query = book.select(&format!("(t:1 {relation} ?x)"))?;
        let mut live = Live::new(book.branch.clone()).standing(&query)?;
        for (write, some) in [
            ("(assert (t:1 :t/rec* {:p :mid :r 2}))", true),
            ("(assert (t:1 :t/rec* {:p :zzz :r 9}))", false),
            ("(assert (t:1 :t/rec* {:p :low :r 10}))", true),
            ("(retract (t:1 :t/rec* {:p :low :r 10}))", false),
            ("(retract (t:1 :t/rec* {:p :zzz :r 9}))", true),
            ("(retract (t:1 :t/rec* {:p :mid :r 2}))", false),
        ] {
            book.submit(write).await?;
            let held = live.poll(&book.operator).await?.unwrap_or_default();
            assert_eq!(
                !held.is_empty(),
                some,
                "{relation}, after {write}: {held:?}"
            );
        }
    }
    Ok(())
}

/// A number the claim's type reads as another is concluded as the one it
/// reads, in a record as by itself, and as the rule with no pick concludes it
/// of the same facts. One the type does not read at all is not concluded.
#[dialog_common::test]
async fn it_concludes_the_number_its_type_reads() -> Result<()> {
    let mut wrong = Vec::new();
    let mut concluded = 0;
    for kind in ["natural", "natural8", "integer", "float"] {
        for held in [kind.to_string(), format!("(option {kind})")] {
            let mut book = Notebook::open().await?;
            let text = format!(
                "(concept :t/num :the read.t/num :as any)
                 (concept :t/rank :the read.t/rank :as natural)
                 (concept :o/bare :the read.o/bare :as {kind})
                 (concept :o/bare-plain :the read.o/bare-plain :as {kind})
                 (concept :o/rec :the read.o/rec :as {{:v {held} :r natural}})
                 (concept :o/rec-plain :the read.o/rec-plain :as {{:v {held} :r natural}})
                 (rule (deduce (?t :o/bare (max ?p :by ?r))) (?t :t/num* ?p) (?t :t/rank ?r))
                 (rule (deduce (?t :o/bare-plain ?p)) (?t :t/num ?p) (?t :t/rank ?r))
                 (rule (deduce (?t :o/rec (max {{:v ?p :r ?r}} :by ?r))) (?t :t/num ?p) (?t :t/rank* ?r))
                 (rule (deduce (?t :o/rec-plain {{:v ?p :r ?r}})) (?t :t/num ?p) (?t :t/rank ?r))
                 (assert (t:1 :t/rank 1))"
            );
            book.submit(&text).await?;
            for number in ["0.1", "3.5", "300", "-1", "4", "-2.5"] {
                book.submit(&format!("(assert (t:1 :t/num {number}))"))
                    .await?;
                for shape in [":o/bare", ":o/rec"] {
                    let picked = said(&mut book, shape).await?;
                    let plain = said(&mut book, &format!("{shape}-plain")).await?;
                    concluded += usize::from(!picked.is_empty());
                    if picked != plain {
                        wrong.push(format!(
                            "{number} into {held}, {shape}: {picked}, not {plain}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    // The naturals leave out -1 and -2.5, and the smaller one 300 as well.
    assert_eq!(concluded, 4 * (4 + 3 + 6 + 6));
    Ok(())
}

/// What a pick has to be is the claim's to say, wherever the pick is written.
#[dialog_common::test]
async fn it_refuses_a_pick_that_says_what_it_has_to_be() -> Result<()> {
    let mut book = Notebook::open().await?;
    book.submit(CLAIMS).await?;
    let mut taken = Vec::new();
    for form in [
        "(rule (deduce (?t :o/any (max ?p :as (text _)))) (?t :t/any* ?p))",
        "(rule (deduce (?t :o/any (max ?p :by ?r :as (text _)))) (?t :t/rec* {:p ?p :r ?r}))",
        "(rule (deduce (?t :o/any (min ?p :by ?r :as ?q))) (?t :t/rec* {:p ?p :r ?r}))",
        "(rule (deduce (?t :o/case (max ?p :by ?r :as #[:low]))) (?t :t/rec* {:p ?p :r ?r}))",
        "(rule (deduce (?t :o/any {:v ?p :r (max ?r :as natural)})) (?t :t/rec* {:p ?p :r ?r}))",
        "(query (deduce (my:row :my/row* [?t (max ?p :as (text _))])) (?t :t/any* ?p))",
        "(query (deduce (my:row :my/row* (max ?p :as (text _)))) (?t :t/any* ?p))",
    ] {
        match book.submit(form).await {
            Err(error) if format!("{error:#}").contains(":as") => {}
            other => taken.push(format!(
                "{form}: {:?}",
                other.map_err(|error| format!("{error:#}"))
            )),
        }
    }
    assert!(taken.is_empty(), "{}", taken.join("\n"));
    Ok(())
}

/// A collection whose keys are declared `keyword`, and what is picked of it
/// and of relations of one type.
const KEYED: &str = "
    (concept :k/entry :the fit.e :as {keyword text})
    (concept :k/named :the fit.n :as {text text})
    (concept :k/number :the fit.k/number :as integer)
    (concept :k/word :the fit.k/word :as keyword)
    (concept :k/text :the fit.k/text :as text)
    (concept :o/kw :the fit.o/kw :as {:key keyword :value text})
    (concept :o/listed :the fit.o/listed :as {:key #[:p :q] :value text})
    (concept :o/said :the fit.o/said :as {:key text :value text})
    (concept :o/open :the fit.o/open :as {:key any :value text})
    (concept :o/top :the fit.o/top :as keyword)
    (concept :o/words :the fit.o/words :as text)
    (concept :o/count :the fit.o/count :as natural)
    (concept :k/size :the fit.k/size :as natural)
    (concept :k/part :the fit.k/part :as float)
    (concept :o/small :the fit.o/small :as natural8)
    (concept :o/whole :the fit.o/whole :as integer)
    (concept :o/part :the fit.o/part :as float)
    (concept :o/sum :the fit.o/sum :as {:least integer :size natural})";

const ENTRIES: &str = "(assert (t:1 :k/entry* {:p \"a\"})) (assert (t:1 :k/entry* {:p \"c\"}))
    (assert (t:1 :k/named* {\"p\" \"a\"})) (assert (t:1 :k/named* {\"p\" \"c\"}))
    (assert (t:1 :k/number 3)) (assert (t:1 :k/word :p)) (assert (t:1 :k/size 300))
    (assert (t:1 :k/part* 2.9)) (assert (t:1 :k/part* -2.9))
    (assert (t:1 :k/text* \"a\")) (assert (t:1 :k/text* \"c\"))";

/// A rule of which nothing picked fits its claim is refused as the same rule
/// with no pick is: by the part that does not fit, picked or written beside
/// it. Each was taken before and concluded nothing.
#[dialog_common::test]
async fn it_refuses_a_pick_nothing_of_which_fits() -> Result<()> {
    let mut book = Notebook::open().await?;
    book.submit(KEYED).await?;
    book.submit(ENTRIES).await?;
    for (rule, relation, variable, read, declared) in [
        (
            "(rule (deduce (?x :o/kw (max {:key ?k :value ?v} :by ?v))) (?x :k/entry* {?k ?v}))",
            ":o/kw",
            "?k",
            "text",
            "keyword",
        ),
        (
            "(rule (deduce (?x :o/kw (min {:key ?k :value ?v} :by ?v))) (?x :k/entry* {?k ?v}))",
            ":o/kw",
            "?k",
            "text",
            "keyword",
        ),
        (
            "(rule (deduce (?x :o/listed (max {:key ?k :value ?v} :by ?v))) (?x :k/entry* {?k ?v}))",
            ":o/listed",
            "?k",
            "text",
            "#[:p :q]",
        ),
        (
            "(rule (deduce (?x :o/kw* {:key ?k :value ?v})) (?x :k/entry* {?k ?v}))",
            ":o/kw",
            "?k",
            "text",
            "keyword",
        ),
        (
            "(rule (deduce (?x :o/top (max ?k))) (?x :k/entry* {?k ?v}))",
            ":o/top",
            "?k",
            "text",
            "keyword",
        ),
        (
            "(rule (deduce (?x :o/kw (max {:key ?k :value ?v} :by ?v))) (?x :k/named* {?k ?v}))",
            ":o/kw",
            "?k",
            "text",
            "keyword",
        ),
        (
            "(rule (deduce (?x :o/said (max {:key ?n :value ?v} :by ?v))) (?x :k/number ?n) (?x :k/text* ?v))",
            ":o/said",
            "?n",
            "integer",
            "text",
        ),
        (
            "(rule (deduce (?x :o/words (max ?n))) (?x :k/number* ?n))",
            ":o/words",
            "?n",
            "integer",
            "text",
        ),
    ] {
        let refused = book.submit(rule).await.err().context(rule)?;
        let misfit = match refused.downcast_ref::<Error>() {
            Some(Error::Mistyped(misfit)) => misfit,
            other => anyhow::bail!("{rule}: {other:?}"),
        };
        assert_eq!(
            (&*misfit.variable, &*misfit.bound, &*misfit.declared),
            (variable, read, declared),
            "{rule}"
        );
        assert_eq!(said(&mut book, relation).await?, "", "{rule}");
    }
    // None of them was stored: the space takes and answers what fits.
    book.submit("(rule (deduce (?x :o/words (max ?v))) (?x :k/text* ?v))")
        .await?;
    assert_eq!(said(&mut book, ":o/words").await?, "\"c\"");
    Ok(())
}

/// What fits, or may, is taken and concluded: a key written as text or as
/// `any`, of a collection that declares its keys `keyword` too, with a pick and
/// with none, a keyword read as one, and a number read as a type its claim
/// holds.
#[dialog_common::test]
async fn it_takes_a_pick_of_what_fits() -> Result<()> {
    for (rule, relation, concluded) in [
        (
            "(rule (deduce (?x :o/said (max {:key ?k :value ?v} :by ?v))) (?x :k/entry* {?k ?v}))",
            ":o/said",
            "{:key \"p\" :value \"c\"}",
        ),
        (
            "(rule (deduce (?x :o/said* {:key ?k :value ?v})) (?x :k/entry* {?k ?v}) (?v = \"a\"))",
            ":o/said",
            "{:key \"p\" :value \"a\"}",
        ),
        (
            "(rule (deduce (?x :o/open (max {:key ?k :value ?v} :by ?v))) (?x :k/entry* {?k ?v}))",
            ":o/open",
            "{:key \"p\" :value \"c\"}",
        ),
        (
            "(rule (deduce (?x :o/said (max {:key ?k :value ?v} :by ?v))) (?x :k/named* {?k ?v}))",
            ":o/said",
            "{:key \"p\" :value \"c\"}",
        ),
        (
            "(rule (deduce (?x :o/kw (max {:key ?k :value ?v} :by ?v))) (?x :k/word ?k) (?x :k/text* ?v))",
            ":o/kw",
            "{:key :p :value \"c\"}",
        ),
        (
            "(rule (deduce (?x :o/whole (max ?n))) (?x :k/size* ?n))",
            ":o/whole",
            "300",
        ),
        (
            "(rule (deduce (?x :o/part (min ?n))) (?x :k/part* ?n))",
            ":o/part",
            "-2.9",
        ),
        (
            "(rule (deduce (?x :o/whole (max ?n))) (?x :k/part* ?p) (?p math-round ?n))",
            ":o/whole",
            "3",
        ),
        (
            "(rule (deduce (?x :o/sum (min {:least ?n :size ?s} :by ?n))) (?x :k/number* ?n) (?x :k/size ?s))",
            ":o/sum",
            "{:least 3 :size 300}",
        ),
    ] {
        let mut book = Notebook::open().await?;
        book.submit(KEYED).await?;
        book.submit(ENTRIES).await?;
        book.submit(rule).await?;
        assert_eq!(said(&mut book, relation).await?, concluded, "{rule}");
    }
    Ok(())
}

/// A collection that declares its keys `keyword` is looked up by one, though
/// the key it answers with is a text.
#[dialog_common::test]
async fn it_looks_an_entry_up_by_a_keyword() -> Result<()> {
    let mut book = Notebook::open().await?;
    book.submit(KEYED).await?;
    book.submit(ENTRIES).await?;
    book.submit("(assert (t:1 :k/entry* {:q \"d\"}))").await?;
    for premises in ["(?k = :q)", "(:q = ?k)", "(?k = ?j) (?j = :q)"] {
        let select = format!(
            "(query (deduce (my:row :my/row* [?k ?v])) (t:1 :k/entry* {{?k ?v}}) {premises})"
        );
        let (rows, _) = book.submit(&select).await.context(select.clone())?;
        assert_eq!(rows, ["[:q \"d\"]"], "{select}");
    }
    Ok(())
}

/// A number of a type the claim does not hold is refused where it is picked, by
/// a `max` or a `min`, alone, by another value or in a record, as where it is
/// not: the same variable, types and words. Each was taken, and concluded
/// another number than the one it picked, 2 of 2.9 and -3 of -2.9 (#2758).
#[dialog_common::test]
async fn it_refuses_a_picked_number_as_one_not_picked() -> Result<()> {
    let mut book = Notebook::open().await?;
    book.submit(KEYED).await?;
    book.submit(ENTRIES).await?;
    let mut refusal = async |rule: String| match book.submit(&rule).await {
        Err(error) => match error.downcast_ref::<Error>() {
            Some(Error::Mistyped(mistyped)) => Ok((**mistyped).clone()),
            _ => Err(anyhow::anyhow!("{rule}: {error:#}")),
        },
        Ok(taken) => Err(anyhow::anyhow!("{rule} is taken: {taken:?}")),
    };
    for (into, read, bound, declared) in [
        (":o/whole", ":k/part", "float", "integer"),
        (":o/count", ":k/part", "float", "natural"),
        (":o/count", ":k/number", "integer", "natural"),
        (":o/small", ":k/size", "natural", "natural8"),
        (":o/part", ":k/number", "integer", "float"),
    ] {
        let plain = refusal(format!("(rule (deduce (?x {into}* ?n)) (?x {read}* ?n))")).await?;
        assert_eq!(
            (plain.bound.as_str(), plain.declared.as_str()),
            (bound, declared)
        );
        for pick in ["(max ?n)", "(min ?n)", "(max ?n :by ?s)"] {
            let picked = refusal(format!(
                "(rule (deduce (?x {into} {pick})) (?x {read}* ?n) (?x :k/size ?s))"
            ))
            .await?;
            let said = |mistyped: &dialog_notation::Mistyped| {
                let said = Error::Mistyped(Box::new(mistyped.clone())).to_string();
                said.replace(&mistyped.write, "")
            };
            assert_eq!(picked.variable, "?n", "{pick} of {read} into {into}");
            assert_eq!(said(&picked), said(&plain), "{pick} of {read} into {into}");
        }
    }
    for (member, variable) in [
        ("{:least (min ?n) :size ?s}", "?n"),
        ("{:least (max ?s) :size ?n}", "?n"),
        ("(max {:least ?n :size ?s} :by ?s)", "?n"),
    ] {
        let picked = refusal(format!(
            "(rule (deduce (?x :o/sum {member})) (?x :k/part* ?n) (?x :k/size ?s))"
        ))
        .await?;
        assert_eq!(picked.variable, variable, "{member}");
        assert_eq!(picked.bound, "float", "{member}");
    }
    for relation in [":o/whole", ":o/count", ":o/small", ":o/part", ":o/sum"] {
        assert_eq!(said(&mut book, relation).await?, "", "{relation}");
    }
    Ok(())
}

/// The refusal is of a rule being saved. One a peer stored before it, whose
/// key has to be a keyword, arrives by a pull and concludes nothing, as it
/// did at home, and the space goes on: it writes, saves rules and answers.
#[dialog_common::test]
async fn it_takes_such_a_rule_from_a_peer() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, KEYED);
    analyzer.applied(&claims);
    let checked = check(
        &analyzer,
        "(rule (deduce (?x :o/said (max {:key ?k :value ?v} :by ?v))) (?x :k/entry* {?k ?v}))",
    );
    let body = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.encode()),
            _ => None,
        })
        .context("a stored rule")?;
    // No document writes it any more: the body of the one taken, with the
    // type the pick's key has to be, the first it says after `fits`, an
    // entity in place of a text.
    let at = |body: &[u8], word: &[u8]| body.windows(word.len()).position(|part| part == word);
    let fits = at(&body, b"\x64fits").context("a pick says what fits")?;
    let typed = fits + at(&body[fits..], b"\x64type").context("the key's type")?;
    let kind = typed + at(&body[typed..], b"\x64text").context("a key of text")?;
    let body = [&body[..kind], b"\x66entity", &body[kind + 5..]].concat();
    let rule = DeductiveRule::decode(&body).map_err(anyhow::Error::msg)?;

    let branches = Notebook::open_branches(&["main", "peer"]).await?;
    let [mut book, mut peer]: [Notebook; 2] = branches.try_into().ok().expect("two");
    peer.submit(KEYED).await?;
    peer.submit(ENTRIES).await?;
    peer.branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(&peer.operator)
        .await?;
    book.submit(KEYED).await?;
    book.branch
        .pull(Download::MinimalRanges)
        .from(&peer.branch)
        .perform(&book.operator)
        .await?;
    for each in [&mut book, &mut peer] {
        assert_eq!(said(each, ":o/said").await?, "");
        each.submit("(rule (deduce (?x :o/words (max ?v))) (?x :k/text* ?v))")
            .await?;
        each.submit("(assert (t:1 :k/text* \"d\"))").await?;
        assert_eq!(said(each, ":o/words").await?, "\"d\"");
    }
    Ok(())
}

/// The refusal is of a rule being saved. One stored before it, by this space or
/// a peer, that picks a `float` into an `integer`, arrives by a pull and
/// concludes what it did, the number its concept reads the pick as, and the
/// space goes on (#2758).
#[dialog_common::test]
async fn it_goes_on_with_a_stored_rule_that_picks_another_number() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, KEYED);
    analyzer.applied(&claims);
    let checked = check(
        &analyzer,
        "(rule (deduce (?x :o/part (max ?n))) (?x :k/part* ?n))",
    );
    let body = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.encode()),
            _ => None,
        })
        .context("a stored rule")?;
    // No document writes it any more: the body of the one taken, with
    // what the pick has to be an integer in place of a float.
    let at = |body: &[u8], word: &[u8]| body.windows(word.len()).position(|part| part == word);
    let fits = at(&body, b"\x64fits").context("a pick says what fits")?;
    let kind = fits + at(&body[fits..], b"\x65float").context("a float picked")?;
    let body = [&body[..kind], b"\x63int", &body[kind + 6..]].concat();
    let rule = DeductiveRule::decode(&body).map_err(anyhow::Error::msg)?;

    let branches = Notebook::open_branches(&["main", "peer"]).await?;
    let [mut book, mut peer]: [Notebook; 2] = branches.try_into().ok().expect("two");
    let declared = KEYED.replace(":the fit.o/part :as float", ":the fit.o/part :as integer");
    peer.submit(&declared).await?;
    peer.submit(ENTRIES).await?;
    peer.branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(&peer.operator)
        .await?;
    book.submit(&declared).await?;
    book.branch
        .pull(Download::MinimalRanges)
        .from(&peer.branch)
        .perform(&book.operator)
        .await?;
    for each in [&mut book, &mut peer] {
        assert_eq!(said(each, ":o/part").await?, "2");
        each.submit("(assert (t:1 :k/part* 4.5))").await?;
        assert_eq!(said(each, ":o/part").await?, "4");
        assert_eq!(said(each, ":k/number").await?, "3");
    }
    Ok(())
}
