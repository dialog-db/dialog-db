//! A sized number type says the same wherever a rule writes it: as what a
//! fact's value is read as, as a member of a record, one that may be missing
//! too, and as a type alone (#1689).

#[path = "support/session.rs"]
mod session;

use anyhow::Result;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A value as it is written, and what it is read as.
type Stored = (&'static str, Option<&'static str>);

/// Each sized type of a few, with what is stored and what a fact's own value
/// is read as: nothing where the type does not hold it.
const READ: [(&str, [Stored; 4]); 5] = [
    (
        "natural8",
        [
            ("2", Some("2")),
            ("300", None),
            ("-3", None),
            ("\"a\"", None),
        ],
    ),
    (
        "integer8",
        [
            ("2", Some("2")),
            ("300", None),
            ("-3", Some("-3")),
            ("\"a\"", None),
        ],
    ),
    (
        "integer16",
        [
            ("2", Some("2")),
            ("40000", None),
            ("-3", Some("-3")),
            ("\"a\"", None),
        ],
    ),
    (
        "float32",
        [
            ("0.5", Some("0.5")),
            ("0.1", Some("0.10000000149011612")),
            ("1e300", None),
            ("\"a\"", None),
        ],
    ),
    (
        "float64",
        [
            ("0.5", Some("0.5")),
            ("0.1", Some("0.1")),
            ("1e300", Some("1e300")),
            ("\"a\"", None),
        ],
    ),
];

/// A notebook of what is `stored`, in entities `t:0` and on, each value as a
/// fact's own under `:w/n`, and as a member `:m` under `:w/r`; and `t:9`, a
/// record with no `:m`.
async fn holding(kind: &str, stored: &[&str]) -> Result<Notebook> {
    let mut text = format!(
        "(claim (:w/n any) :xyz.c/n) (claim (:c/n {kind}) :xyz.c/n)
         (claim (:w/r any) :xyz.c/r) (claim (:c/p {{:m {kind}}}) :xyz.c/r)
         (claim (:c/r {{:m (option {kind})}}) :xyz.c/r) (claim (:c/out any) :xyz.c/out)
         (assert (t:9 :w/r {{:k 1}}))"
    );
    for (at, value) in stored.iter().enumerate() {
        text += &format!("(assert (t:{at} :w/n {value})) (assert (t:{at} :w/r {{:m {value}}}))");
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(&text).await?;
    Ok(notebook)
}

/// What a rule concludes of `body`, `out`.
async fn concluded(notebook: &mut Notebook, out: &str, body: &str) -> Result<Vec<String>> {
    notebook
        .submit(&format!("(deduce (?p :c/out {out}) {body})"))
        .await?;
    Ok(notebook.submit("(select (?p :c/out ?v))").await?.0)
}

/// A member, one that may be missing, and a type written alone each read
/// what a fact's own value of the type does, in either order of the
/// premises.
#[dialog_common::test]
async fn it_reads_a_sized_type_alike_wherever_it_is_written() -> Result<()> {
    for (kind, read) in READ {
        let stored = read.map(|(stored, _)| stored);
        let as_read = |out: fn(&str) -> String| -> Vec<String> {
            let rows = read.iter().enumerate();
            rows.filter_map(|(at, (_, is))| Some(format!("(t:{at} :c/out {})", out((*is)?))))
                .collect()
        };
        for body in [
            "(?p :c/n ?v)".to_string(),
            format!("(?p :w/n ({kind} ?v))"),
            format!("(?p :w/n ?v) ({kind} ?v)"),
            format!("({kind} ?v) (?p :w/n ?v)"),
            "(?p :c/p {:m ?v})".to_string(),
            format!("(?p :w/r {{:m ?v}}) ({kind} ?v)"),
        ] {
            let mut notebook = holding(kind, &stored).await?;
            assert_eq!(
                concluded(&mut notebook, "?v", &body).await?,
                as_read(|is| is.to_string()),
                "{body}"
            );
        }
        // In a record, as `t:9` has none to conclude: its record has no `:v`.
        let mut notebook = holding(kind, &stored).await?;
        let option = "(?p :c/r {:m (option ?v)})";
        let mut read = as_read(|is| format!("{{:v {is}}}"));
        read.push("(t:9 :c/out {})".into());
        assert_eq!(
            concluded(&mut notebook, "{:v ?v}", option).await?,
            read,
            "{kind}"
        );
        let (rows, _) = notebook.submit(&format!("(select {option})")).await?;
        assert!(rows.iter().any(|row| row.contains("t:9")), "{rows:?}");
        assert_eq!(rows.len(), as_read(str::to_string).len() + 1, "{rows:?}");
    }
    Ok(())
}

/// A value the type does not hold is what `unless` of the type keeps.
#[dialog_common::test]
async fn it_keeps_under_unless_what_a_sized_type_does_not_hold() -> Result<()> {
    for (kind, stored, kept) in [
        (
            "natural8",
            ["2", "300", "-3", "\"a\""],
            &["1", "2", "3"][..],
        ),
        ("integer8", ["2", "300", "-3", "\"a\""], &["1", "3"]),
        ("float32", ["2", "0.5", "1e300", "\"a\""], &["2", "3"]),
    ] {
        let mut notebook = holding(kind, &stored).await?;
        let body = format!("(?p :w/n ?v) (unless ({kind} ?v))");
        let kept: Vec<_> = kept.iter().map(|at| format!("(t:{at} :c/out 1)")).collect();
        assert_eq!(concluded(&mut notebook, "1", &body).await?, kept, "{kind}");
    }
    Ok(())
}
