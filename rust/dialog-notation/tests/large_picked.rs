//! `(max ?v)` and `(min ?v)` pick a whole number past 64 bits as they do any
//! other (#2246), where one row holds it and where several do, whichever was
//! written first, and a live select answers as a new one. Such a number has
//! no encoding in DAG-CBOR, which settles which of two alike is kept, so one
//! a peer wrote failed every read of the rule.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :c/n :the lp.c/n :as any) (concept :c/tag :the lp.c/tag :as natural)
(concept :o/most :the lp.o/most :as any) (concept :o/least :the lp.o/least :as any)
(concept :o/by :the lp.o/by :as any)";

/// Each tag gives every value a row, so that several rows hold one value.
const RULES: &str = "(rule (deduce (?p :o/most (max ?v))) (?p :c/tag* ?t) (?q :c/n* ?v))
(rule (deduce (?p :o/least (min ?v))) (?p :c/tag* ?t) (?q :c/n* ?v))
(rule (deduce (?p :o/by (max ?v :by ?t))) (?q :c/tag* ?t) (?p :c/n* ?v))";

const READS: [&str; 3] = [
    "(select (?p :o/most ?v))",
    "(select (?p :o/least ?v))",
    "(select (?p :o/by ?v))",
];

/// A number as it is written, and as a row shows it.
const NUMBERS: [(&str, &str); 4] = [
    ("1.0e30", "1000000000000000000000000000000"),
    ("2.0e19", "20000000000000000000"),
    ("-1.0e30", "-1000000000000000000000000000000"),
    ("7", "7"),
];

/// The entities tagged, and each with what. Two rows of `e:1`, and two of the
/// highest tag, hold the number.
const TAGS: [(&str, u8); 3] = [("e:1", 1), ("e:1", 2), ("e:3", 2)];

#[dialog_common::test]
async fn it_picks_a_whole_number_past_64_bits() -> Result<()> {
    for (number, shown) in NUMBERS {
        for number_first in [true, false] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            notebook.submit(RULES).await?;
            let mut writes = vec![format!("(assert (e:2 :c/n* {number}))")];
            writes.extend(TAGS.map(|(of, tag)| format!("(assert ({of} :c/tag* {tag}))")));
            if !number_first {
                writes.reverse();
            }
            let live = Live::new(notebook.branch.clone());
            let mut kept = Vec::new();
            for read in READS {
                let standing = live.standing(&notebook.select(read)?)?;
                kept.push((read, standing, Vec::<String>::new()));
            }
            for write in &writes {
                notebook.submit(write).await?;
                for (read, standing, held) in &mut kept {
                    if let Some(rows) = standing.poll(&notebook.operator).await? {
                        *held = rows.iter().map(ToString::to_string).collect();
                        held.sort();
                    }
                    let (anew, _) = notebook.submit(read).await?;
                    assert_eq!(*held, anew, "{read} after {write}, live and anew");
                }
            }
            let held: Vec<_> = kept.into_iter().map(|(_, _, held)| held).collect();
            let [most, least, by] = held.as_slice() else {
                panic!("three reads");
            };
            let of = |relation: &str, subjects: &[&str]| -> Vec<String> {
                let row = |subject: &&str| format!("({subject} :o/{relation} {shown})");
                subjects.iter().map(row).collect()
            };
            assert_eq!(*most, of("most", &["e:1", "e:3"]));
            assert_eq!(*least, of("least", &["e:1", "e:3"]));
            assert_eq!(*by, of("by", &["e:2"]));
        }
    }
    Ok(())
}
