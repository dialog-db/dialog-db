//! Programs that look for faults of an elector on a loop of rules (#1413,
//! #1237), kept for the next head and not meant to land. Native only: they
//! read the environment and the clock.
//!
//! Run one with
//!
//! ZZ_SECS=120 cargo test -p dialog-repository --lib -- --nocapture zz_loops
//!
//! - `zz_loops`: random programs of 2 to 5 rules, each committed whole and in
//!   three random splits. A line with BAD is a fault, and so is an accepted
//!   program with an elector and no `unless` that has a rule set aside.
//!   `ZZ_FROM` is the first seed, `ZZ_KEEP=0,2` runs only those rules of it.
//!   Before the cure of the hang it does not end.
//! - `zz_same`: one elector over random numbers, against their max or min.
//! - `zz_lost`, `zz_small`, `zz_orders`, `zz_rare`: the small cases found, each
//!   printing what it gives. `ZZ_STEP` of `zz_small` is `commit`, `one`,
//!   `read` or `rest`.
#![allow(clippy::all)]

use super::*;

/// `r/a`, `r/b` and an entry as one concept, `of` them bound to `var`.
fn zz_whole(at: usize, var: &str, key: Json) -> Json {
    let mut names = ["va", "vb", "vc"].map(|n| format!("{n}_{var}"));
    names[at] = var.to_string();
    json!({ "assert": { "with": {
        "a": { "the": "r/a", "cardinality": "one" },
        "b": { "the": "r/b", "cardinality": "one" },
        "best": { "the": best(), "cardinality": "one" }
    } }, "where": {
        "this": variable("p"), "a": variable(&names[0]), "b": variable(&names[1]),
        "best": variable(&names[2]), "best/key": key
    } })
}

/// What the concept answers, and what its relations read one by one do.
async fn zz_agree<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Option<(Vec<String>, Vec<String>)>> {
    let apart = vec![
        one("r/a", variable("va_v")),
        one("r/b", variable("vb_v")),
        json!({ "assert": { "the": best(), "cardinality": "one" }, "where": { "of": variable("p"), "is": variable("v"), "key": variable("k") } }),
    ];
    let mut found = vec![];
    for premises in [vec![zz_whole(2, "v", variable("k"))], apart] {
        let premises = premises
            .into_iter()
            .map(|p| Ok(Premise::Assert(serde_json::from_value::<Proposition>(p)?)))
            .collect::<Result<Vec<_>>>()?;
        let names = ["p", "va_v", "vb_v", "v", "k"];
        let select = PremiseQuery::new(premises, names)?.this("p")?;
        let rows = branch
            .query()
            .select(select)
            .perform(session)
            .try_vec()
            .await?;
        let mut rows: Vec<String> = rows
            .iter()
            .map(|row| format!("{:?}", names.map(|n| row.get(n).cloned())))
            .collect();
        rows.sort();
        found.push(rows);
    }
    let apart = found.pop().unwrap();
    let whole = found.pop().unwrap();
    Ok((!whole.is_empty() || !apart.is_empty()).then_some((whole, apart)))
}

fn zz_rule(dice: &mut impl FnMut(usize) -> usize) -> Option<(String, DeductiveRule)> {
    const R: [&str; 4] = ["r/a", "r/b", "r/c", "r/d"];
    const K: [&str; 3] = ["x", "y", "z"];
    let premise = |dice: &mut dyn FnMut(usize) -> usize, var: &str| -> (String, Json) {
        let the = R[dice(4)];
        match dice(11) {
            8..=10 => {
                let at = dice(3);
                let k = K[dice(3)];
                let (named, key) = match dice(3) {
                    0 => ("?".to_string(), variable(&format!("k_{var}"))),
                    _ => (k.to_string(), json!({ "text:": k })),
                };
                (format!("whole[{at}]({named})"), zz_whole(at, var, key))
            }
            0..=1 => (format!("{the}*"), each(the, var)),
            2..=4 => (the.into(), one(the, variable(var))),
            5..=6 => {
                let k = K[dice(3)];
                let card = ["one", "many"][dice(2)];
                (
                    format!("best.{k}:{card}"),
                    json!({ "assert": { "the": best(), "cardinality": card }, "where": { "of": variable("p"), "is": variable(var), "key": { "text:": k } } }),
                )
            }
            _ => (
                "best.?".into(),
                json!({ "assert": { "the": best(), "cardinality": "many" }, "where": { "of": variable("p"), "is": variable(var), "key": variable("k") } }),
            ),
        }
    };
    let elect = [None, None, Some("max")][dice(3)];
    let (read, first) = if dice(6) == 0 {
        ("e/at".to_string(), each("e/at", "t"))
    } else {
        premise(dice, "t")
    };
    let mut said = read.clone();
    let mut when = vec![first];
    let mut unless = vec![];
    if dice(3) == 0 {
        let (n, p) = premise(dice, "u");
        if dice(2) == 0 {
            said += &format!(", {n}");
            when.push(p)
        } else {
            said += &format!(", unless {n}");
            let (_, _) = (&n, &p);
            let p = serde_json::from_str::<Json>(&p.to_string().replace("\"u\"", "\"t\"")).ok()?;
            unless.push(p)
        }
    }
    let mut write = match dice(7) {
        0..=3 => {
            let the = R[dice(4)];
            said = format!("{the} <- {said}");
            json!({ "attribute": { "the": the, "cardinality": "one" }, "of": variable("p"), "is": variable("t") })
        }
        4..=5 => {
            let k = K[dice(3)];
            said = format!("best.{k} <- {said}");
            json!({ "attribute": { "the": best(), "cardinality": "one" }, "of": variable("p"), "key": { "text:": k }, "is": variable("t") })
        }
        _ => {
            said = format!("best.?k <- {said}, p/key");
            when.push(each("p/key", "k"));
            json!({ "attribute": { "the": best(), "cardinality": "one" }, "of": variable("p"), "key": variable("k"), "is": variable("t") })
        }
    };
    if let Some(by) = elect {
        write["elect"] = json!({ "apply": by });
        said = format!("MAX {said}");
    }
    let descriptor: DeduceDescriptor = serde_json::from_value(if unless.is_empty() {
        json!({ "deduce": [write], "when": when })
    } else {
        json!({ "deduce": [write], "when": when, "unless": unless })
    })
    .ok()?;
    let mut rule = descriptor.compile().ok()?;
    if dice(8) == 0 {
        let need = R[dice(4)];
        rule = rule.needing(vec![need.to_string()]).ok()?;
        said += &format!(" needing {need}");
    }
    Some((said, rule))
}

fn zz_kind(done: &Result<(), CommitError>) -> String {
    match done {
        Ok(()) => "ok".into(),
        Err(CommitError::InvalidRule { reason, .. }) => format!("{reason:?}")
            .split([' ', '{'])
            .next()
            .unwrap_or("")
            .to_string(),
        Err(other) => format!("{other:?}"),
    }
}

#[dialog_common::test]
async fn zz_loops() -> Result<()> {
    let get = |k: &str, d: u64| {
        std::env::var(k)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(d)
    };
    let mut tally: std::collections::BTreeMap<String, (usize, String)> = Default::default();
    let begun = std::time::Instant::now();
    let mut ran = 0;
    for seed in get("ZZ_FROM", 1).. {
        if begun.elapsed().as_secs() > get("ZZ_SECS", 60) {
            break;
        }
        ran += 1;
        let mut st = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut dice = |b: usize| {
            st ^= st << 13;
            st ^= st >> 7;
            st ^= st << 17;
            ((st >> 11) % b as u64) as usize
        };
        let (session, peer) = test_session_with_peer().await;
        let (session, repo) = (&session, test_repo(&session, &peer).await);
        let mut rules: Vec<(String, DeductiveRule)> = vec![];
        let size = 2 + dice(4);
        while rules.len() < size {
            if let Some(r) = zz_rule(&mut dice) {
                if !rules.iter().any(|k| k.1.this() == r.1.this()) {
                    rules.push(r);
                }
            }
        }
        let shown = rules
            .iter()
            .map(|r| r.0.clone())
            .collect::<Vec<_>>()
            .join("\n   ");
        if let Ok(only) = std::env::var("ZZ_KEEP") {
            let keep: Vec<usize> = only.split(',').map(|i| i.parse().unwrap()).collect();
            let mut at = 0;
            rules.retain(|_| {
                at += 1;
                keep.contains(&(at - 1))
            });
        }
        let shown = rules
            .iter()
            .map(|r| r.0.clone())
            .collect::<Vec<_>>()
            .join("\n   ");
        let mut note = |k: String| {
            let e = tally.entry(k).or_insert((0, shown.clone()));
            e.0 += 1;
            if shown.len() < e.1.len() {
                e.1 = shown.clone();
            }
        };
        let all: Vec<_> = rules.iter().map(|r| r.1.clone()).collect();
        let whole = repo.branch("whole").open().perform(session).await?;
        write(&whole, session, &FACTS).await?;
        write(
            &whole,
            session,
            &[
                ("r/a", 20),
                ("r/b", 21),
                ("app.best/x", 22),
                ("app.best/y", 23),
                ("app.best/z", 24),
            ],
        )
        .await?;
        let verdict = zz_kind(&together(&whole, session, &all).await);
        note(format!("verdict {verdict}"));
        let shown = format!("seed {seed}: {shown}");
        let electing = |s: &str| s.contains("MAX") && !s.contains("unless");
        let shape = format!(
            "whole read: {}, electing: {}",
            shown.contains("whole["),
            shown.contains("MAX")
        );
        if verdict == "ok" {
            match zz_agree(&whole, session).await? {
                None => note("answers: none".into()),
                Some((w, a)) if w == a => note(format!("answers agree, {shape}")),
                Some((w, a)) => note(if shown.contains("whole[") {
                    "known: the concept on its own loop".into()
                } else {
                    format!("BAD answers seed {seed} {shape} whole {w:?} apart {a:?}")
                }),
            }
            let aside = set_aside(&whole, session).await?;
            if aside > 0 {
                note(format!(
                    "accepted and set aside, elector and no unless: {}",
                    electing(&shown)
                ));
            }
        }
        for turn in 0..3 {
            let mut order = all.clone();
            for i in (1..order.len()).rev() {
                order.swap(i, dice(i + 1));
            }
            let branch = repo
                .branch(format!("t{turn}"))
                .open()
                .perform(session)
                .await?;
            write(&branch, session, &FACTS).await?;
            let mut split = "ok".to_string();
            let mut rest = &order[..];
            while !rest.is_empty() {
                let n = 1 + dice(rest.len());
                let done = zz_kind(&together(&branch, session, &rest[..n]).await);
                rest = &rest[n..];
                if done != "ok" {
                    split = done;
                    break;
                }
                if set_aside(&branch, session).await? > 0 {
                    note(format!(
                        "split accepted and set aside, elector and no unless: {}",
                        electing(&shown)
                    ));
                }
            }
            if (split == "ok") != (verdict == "ok") {
                note(format!("BAD seed {seed} whole {verdict} split {split}"));
            } else if split != verdict {
                note(format!("other kind: whole {verdict} split {split}"));
            }
        }
        if verdict == "ElectedRecursion" {
            let branch = repo.branch("peer").open().perform(session).await?;
            write(&branch, session, &FACTS).await?;
            write(
                &branch,
                session,
                &[
                    ("r/a", 20),
                    ("r/b", 21),
                    ("app.best/x", 22),
                    ("app.best/y", 23),
                    ("app.best/z", 24),
                ],
            )
            .await?;
            arriving(&branch, session, &all).await?;
            match zz_agree(&branch, session).await? {
                None => note("peer answers: none".into()),
                Some((w, a)) if w == a => note(format!("peer answers agree, {shape}")),
                Some((w, a)) => note(if shown.contains("whole[") {
                    "known: a peer's concept on its own loop".into()
                } else {
                    format!("BAD peer answers seed {seed} {shape} whole {w:?} apart {a:?}")
                }),
            }
            if set_aside(&branch, session).await? == 0 {
                note("over-refused: a peer's sets nothing aside".into());
            }
        }
    }
    println!("LOOPS {ran} programs");
    for (k, (n, s)) in tally {
        println!("LOOPS {k}: {n}\n   {s}");
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_small() -> Result<()> {
    let step = std::env::var("ZZ_STEP").unwrap_or_default();
    let (session, peer) = test_session_with_peer().await;
    let (session, repo) = (&session, test_repo(&session, &peer).await);
    let text = |key: &str| json!({ "text:": key });
    let top = entry(text("z"), Some("max"), vec![each("e/at", "t")])?;
    let any = entry(
        variable("k"),
        None,
        vec![best_of("p", "z"), each("p/key", "k")],
    )?;
    let main = repo.branch("main").open().perform(session).await?;
    write(&main, session, &FACTS).await?;
    main.transaction()
        .assert(AttributeStatement {
            the: Relation::from("p/key".parse::<CorpusRelation>()?),
            of: "p:1".parse()?,
            is: Value::String("copy".into()),
            cardinality: Some(Cardinality::Many),
        })
        .commit()
        .publish()
        .perform(session)
        .await?;
    if step == "commit" {
        println!(
            "SMALL top {:?}",
            together(&main, session, from_ref(&top)).await.is_ok()
        );
        println!(
            "SMALL any {}",
            zz_kind(&together(&main, session, from_ref(&any)).await)
        );
        return Ok(());
    }
    if step == "one" {
        println!(
            "SMALL both {}",
            zz_kind(&together(&main, session, &[top, any]).await)
        );
        return Ok(());
    }
    arriving(&main, session, &[top, any.clone()]).await?;
    println!("SMALL arrived");
    if step == "read" || step == "facts" {
        println!("SMALL aside {:?}", set_aside(&main, session).await?);
        println!(
            "SMALL z {:?} copy {:?}",
            entries(&main, session, "z").await?,
            entries(&main, session, "copy").await?
        );
        write(&main, session, &[("e/at", 7)]).await?;
        println!(
            "SMALL z {:?} copy {:?}",
            entries(&main, session, "z").await?,
            entries(&main, session, "copy").await?
        );
        println!("SMALL apart {}", zz_kind(&together(&main, session, &[rule(json!({ "attribute": { "the": "app/apart", "cardinality": "many" }, "of": variable("p"), "is": variable("t") }), vec![each("p/lo", "t")])?]).await));
        return Ok(());
    }
    println!(
        "SMALL one that writes any entry {}",
        zz_kind(
            &together(
                &main,
                session,
                &[entry(text("other"), None, vec![each("p/lo", "t")])?]
            )
            .await
        )
    );
    println!(
        "SMALL one that writes a computed entry {}",
        zz_kind(
            &together(
                &main,
                session,
                &[entry(
                    variable("k"),
                    None,
                    vec![each("p/lo", "t"), each("p/key", "k")]
                )?]
            )
            .await
        )
    );
    Ok(())
}

#[dialog_common::test]
async fn zz_orders() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (session, repo) = (&session, test_repo(&session, &peer).await);
    let text = |key: &str| json!({ "text:": key });
    let r = |the: &str, by: Option<&str>, when: Vec<Json>| {
        let mut w = json!({ "attribute": { "the": the, "cardinality": "one" }, "of": variable("p"), "is": variable("t") });
        if let Some(by) = by {
            w["elect"] = json!({ "apply": by });
        }
        rule(w, when)
    };
    let entry_read = |k: &str, var: &str| json!({ "assert": { "the": best(), "cardinality": "one" }, "where": { "of": variable("p"), "is": variable(var), "key": { "text:": k } } });
    let itself = r(
        "r/b",
        Some("max"),
        vec![one("r/b", variable("t")), entry_read("z", "u")],
    )?;
    let both = r(
        "r/b",
        Some("max"),
        vec![one("r/b", variable("t")), one("r/c", variable("u"))],
    )?;
    let each_itself = r(
        "r/b",
        Some("max"),
        vec![each("r/b", "t"), entry_read("z", "u")],
    )?;
    let loop_c = r("r/c", None, vec![one("r/b", variable("t"))])?;
    let elect_c = r(
        "r/b",
        Some("max"),
        vec![one("r/c", variable("t")), entry_read("z", "u")],
    )?;
    let x = entry(text("x"), None, vec![each("e/at", "t")])?;
    let z = entry(text("z"), None, vec![each("e/at", "t")])?;
    let plain = r("r/c", None, vec![each("e/at", "t")])?;
    for (name, rules) in [
        (
            "elector reads itself and best.z; best.x <- e/at",
            vec![itself.clone(), x.clone()],
        ),
        (
            "elector reads itself and best.z; best.z <- e/at",
            vec![itself.clone(), z.clone()],
        ),
        (
            "elector reads itself* and best.z; best.x",
            vec![each_itself, x.clone()],
        ),
        (
            "elector reads itself and r/c; r/c <- e/at",
            vec![both, plain.clone()],
        ),
        (
            "elector of r/b reads r/c and best.z; r/c <- r/b; best.x",
            vec![elect_c.clone(), loop_c.clone(), x.clone()],
        ),
        ("the elector alone", vec![itself.clone()]),
        (
            "elector of r/b reads r/c and best.z; r/c <- r/b",
            vec![elect_c, loop_c],
        ),
    ] {
        println!("CASE {name}");
        let mut n = 0;
        for (how, parts) in [
            ("together", vec![rules.clone()]),
            ("in order", rules.iter().map(|r| vec![r.clone()]).collect()),
            (
                "reversed",
                rules
                    .iter()
                    .rev()
                    .map(|r| vec![r.clone()])
                    .collect::<Vec<_>>(),
            ),
        ] {
            n += 1;
            let branch = repo
                .branch(format!(
                    "{}-{n}",
                    name.replace([' ', ';', '*', '<', '/', '.'], "")
                ))
                .open()
                .perform(session)
                .await?;
            write(&branch, session, &FACTS).await?;
            let mut said = vec![];
            for part in &parts {
                said.push(zz_kind(&together(&branch, session, part).await));
            }
            println!(
                "CASE    {how}: {said:?} then set aside {:?}",
                set_aside(&branch, session).await?
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_lost() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (session, repo) = (&session, test_repo(&session, &peer).await);
    let text = |key: &str| json!({ "text:": key });
    for by in ["max", "min"] {
        let named = |when: Vec<Json>| {
            rule(
                json!({ "attribute": { "the": "app/top", "cardinality": "one" }, "of": variable("p"), "is": variable("t"), "elect": { "apply": by } }),
                when,
            )
        };
        let plain_z = json!({ "assert": { "the": best(), "cardinality": "one" }, "where": { "of": variable("p"), "is": variable("u"), "key": { "text:": "z" } } });
        let x = entry(text("x"), None, vec![each("p/lo", "t")])?;
        for (name, rules) in [
            (
                "alone",
                vec![named(vec![each("e/at", "t"), plain_z.clone()])?],
            ),
            (
                "best.x derived",
                vec![named(vec![each("e/at", "t"), plain_z.clone()])?, x.clone()],
            ),
            (
                "no read of best, best.x derived",
                vec![named(vec![each("e/at", "t")])?, x.clone()],
            ),
        ] {
            let branch = repo
                .branch(format!("{by}{}", name.replace([' ', '.', ','], "")))
                .open()
                .perform(session)
                .await?;
            write(&branch, session, &FACTS).await?;
            write(&branch, session, &[("app.best/z", 4), ("e/at", 3)]).await?;
            install(&branch, session, &rules).await?;
            let rows = branch
                .query()
                .select(read("app/top")?)
                .perform(session)
                .try_vec()
                .await?;
            println!(
                "LOST {by} of 1, 3, 5; {name}: {:?}",
                rows.iter()
                    .map(|row| row.get("value").cloned())
                    .collect::<Vec<_>>()
            );
        }
    }
    let itself = rule(
        json!({ "attribute": { "the": "r/b", "cardinality": "one" }, "of": variable("p"), "is": variable("t"), "elect": { "apply": "max" } }),
        vec![
            one("r/b", variable("t")),
            json!({ "assert": { "the": best(), "cardinality": "one" }, "where": { "of": variable("p"), "is": variable("u"), "key": { "text:": "z" } } }),
        ],
    )?;
    let x = entry(text("x"), None, vec![each("p/lo", "t")])?;
    let branch = repo.branch("peer").open().perform(session).await?;
    write(&branch, session, &FACTS).await?;
    arriving(&branch, session, from_ref(&itself)).await?;
    println!(
        "LOST a peer's loop alone: set aside {}",
        set_aside(&branch, session).await?
    );
    install(&branch, session, from_ref(&x)).await?;
    println!(
        "LOST then best.x is derived: set aside {}",
        set_aside(&branch, session).await?
    );
    Ok(())
}

#[dialog_common::test]
async fn zz_same() -> Result<()> {
    let get = |k: &str, d: u64| {
        std::env::var(k)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(d)
    };
    let (session, peer) = test_session_with_peer().await;
    let (session, repo) = (&session, test_repo(&session, &peer).await);
    let begun = std::time::Instant::now();
    let (mut ran, mut bad, mut seed) = (
        0,
        std::collections::BTreeMap::<String, (usize, String)>::new(),
        get("ZZ_FROM", 1),
    );
    let values = |rows: &[PremiseRow]| {
        rows.iter()
            .map(|r| format!("{:?}", r.get("value")))
            .collect::<Vec<_>>()
    };
    while begun.elapsed().as_secs() < get("ZZ_SECS", 60) {
        seed += 1;
        let mut st = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut dice = |b: usize| {
            st ^= st << 13;
            st ^= st >> 7;
            st ^= st << 17;
            ((st >> 11) % b as u64) as usize
        };
        let by = ["max", "min"][dice(2)];
        let from: Vec<i128> = (0..2 + dice(4)).map(|_| dice(40) as i128).collect();
        let shape = dice(5);
        let when = match shape {
            0 => vec![
                each("e/t", "t"),
                json!({ "assert": { "the": best(), "cardinality": "one" }, "where": { "of": variable("p"), "is": variable("u"), "key": { "text:": "z" } } }),
            ],
            1 => vec![
                each("e/t", "t"),
                json!({ "assert": { "the": best(), "cardinality": "many" }, "where": { "of": variable("p"), "is": variable("u"), "key": variable("k") } }),
            ],
            2 => vec![each("e/t", "t"), each("app.best/z", "u")],
            3 => vec![each("e/t", "t"), each("r/other", "u")],
            _ => vec![each("e/t", "t")],
        };
        let mut write_to = json!({ "attribute": { "the": "app/top", "cardinality": "one" }, "of": variable("p"), "is": variable("t"), "elect": { "apply": by } });
        let layered = dice(4) == 0;
        if layered {
            write_to["in"] = json!(":primary");
        }
        let Ok(top) = rule(write_to, when) else {
            continue;
        };
        let more = [
            entry(json!({ "text:": "x" }), None, vec![each("p/lo", "t")])?,
            rule(
                json!({ "attribute": { "the": "r/other", "cardinality": "one" }, "of": variable("p"), "is": variable("t") }),
                vec![each("p/lo", "t")],
            )?,
            entry(json!({ "text:": "z" }), None, vec![each("p/lo", "t")])?,
        ];
        let extra = more[dice(3)].clone();
        let branch = repo
            .branch(format!("s{seed}"))
            .open()
            .perform(session)
            .await?;
        write(
            &branch,
            session,
            &[("p/lo", 3), ("app.best/z", 4), ("r/other", 6)],
        )
        .await?;
        for t in &from {
            write(&branch, session, &[("e/t", *t)]).await?;
        }
        install(&branch, session, &[top, extra]).await?;
        let rows = branch
            .query()
            .select(read("app/top")?)
            .perform(session)
            .try_vec()
            .await?;
        let want = if by == "max" {
            from.iter().max()
        } else {
            from.iter().min()
        }
        .unwrap();
        ran += 1;
        let got = values(&rows);
        if got != [format!("Some(UnsignedInt({want}))")] {
            let e = bad
                .entry(format!("shape {shape}, layered {layered}"))
                .or_insert((0, format!("{by} {from:?} gave {got:?}")));
            e.0 += 1;
        }
    }
    println!("SAME {ran} ran");
    for (k, (n, s)) in bad {
        println!("SAME BAD {k}: {n}, {s}");
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_rare() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (session, repo) = (&session, test_repo(&session, &peer).await);
    let text = |key: &str| json!({ "text:": key });
    let many_x = json!({ "assert": { "the": best(), "cardinality": "many" }, "where": { "of": variable("p"), "is": variable("t"), "key": { "text:": "x" } } });
    let top_z = |from: Json| entry(text("z"), Some("max"), vec![from]);
    let x_loop = entry(text("x"), None, vec![many_x])?;
    let any = entry(
        variable("k"),
        Some("max"),
        vec![each("r/c", "t"), each("p/key", "k")],
    )?;
    let any_full = entry(
        variable("k"),
        Some("max"),
        vec![
            each("r/c", "t"),
            one("r/c", variable("u")),
            each("p/key", "k"),
        ],
    )?;
    let any_plain = entry(
        variable("k"),
        None,
        vec![each("r/c", "t"), each("p/key", "k")],
    )?;
    let z = top_z(one("r/d", variable("t")))?;
    let z_plain = entry(text("z"), None, vec![one("r/d", variable("t"))])?;
    let feed = entry(text("x"), None, vec![each("p/lo", "t")])?;
    let mut n = 0;
    for (name, rules) in [
        (
            "the three as found",
            vec![z.clone(), x_loop.clone(), any_full],
        ),
        ("the three", vec![z.clone(), x_loop.clone(), any.clone()]),
        ("max ?k, x reads x", vec![x_loop.clone(), any.clone()]),
        (
            "max ?k, x reads x, x fed",
            vec![x_loop.clone(), any.clone(), feed.clone()],
        ),
        (
            "z plain, x reads x, max ?k",
            vec![z_plain, x_loop.clone(), any],
        ),
        (
            "max z, x reads x, ?k plain",
            vec![z.clone(), x_loop.clone(), any_plain],
        ),
        ("max z, x reads x", vec![z, x_loop]),
    ] {
        for (at, order) in orders(&rules).into_iter().enumerate() {
            for (how, parts) in [
                ("whole", vec![order.clone()]),
                (
                    "one by one",
                    order.iter().map(|r| vec![r.clone()]).collect::<Vec<_>>(),
                ),
                ("peer", vec![]),
            ] {
                n += 1;
                let branch = repo.branch(format!("r{n}")).open().perform(session).await?;
                write(&branch, session, &FACTS).await?;
                write(
                    &branch,
                    session,
                    &[
                        ("r/c", 4),
                        ("r/c", 9),
                        ("r/c", 6),
                        ("r/d", 2),
                        ("app.best/x", 7),
                    ],
                )
                .await?;
                branch
                    .transaction()
                    .assert(AttributeStatement {
                        the: Relation::from("p/key".parse::<CorpusRelation>()?),
                        of: "p:1".parse()?,
                        is: Value::String("x".into()),
                        cardinality: Some(Cardinality::Many),
                    })
                    .commit()
                    .publish()
                    .perform(session)
                    .await?;
                let mut said = vec![];
                for part in &parts {
                    said.push(zz_kind(&together(&branch, session, part).await));
                }
                if how == "peer" {
                    arriving(&branch, session, &order).await?;
                }
                println!(
                    "RARE {name} {at} {how}: {said:?} aside {} x {:?} z {:?}",
                    set_aside(&branch, session).await?,
                    entries(&branch, session, "x").await,
                    entries(&branch, session, "z").await
                );
            }
        }
    }
    Ok(())
}
