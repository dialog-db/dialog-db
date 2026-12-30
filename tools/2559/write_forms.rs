//! Every pair of a `the` and a pick that 0.5.1 writes, in each place of a rule:
//! prints one JSON line a rule, with the bytes 0.5.1 stores.
use dialog_query::InductiveRule;
use dialog_query::rule::DeductiveRuleDescriptor;
use serde_json::{Value as Json, json};

fn main() {
    let dict = json!({"domain": "doc.tags", "keyed": "dictionary"});
    let seq = json!({"domain": "doc.tags", "keyed": "sequence"});
    let thes = [
        ("relation", json!("doc/tag")),
        ("dictionary", dict.clone()),
        ("sequence", seq.clone()),
        ("dictionary-text", json!("doc.tags/[symbol]")),
        ("listed-dictionary", json!([dict])),
        ("chain-relations", json!(["doc/tag", "doc/other"])),
        ("chain-dictionary-relation", json!([dict, "doc/other"])),
        ("chain-relation-dictionary", json!(["doc/other", dict])),
        ("chain-dictionary-sequence", json!([dict, seq])),
    ];
    let kinds = [
        ("none", Json::Null),
        ("text", json!("text:")),
        ("listed", json!(["x", "y"])),
    ];
    let picks = ["", "last:", "all:", "top:", "max:", "min:", "card-many"];
    let layers = [("", Json::Null), ("in", json!("layer:draft"))];
    for (t, the) in &thes {
        for (k, kind) in &kinds {
            for pick in picks {
                for (l, layer) in &layers {
                    let mut a = json!({"the": the});
                    if !kind.is_null() {
                        a["as"] = kind.clone();
                    }
                    match pick {
                        "" => {}
                        "card-many" => a["cardinality"] = json!("many"),
                        pick => a["pick"] = json!(pick),
                    }
                    if !layer.is_null() {
                        a["in"] = layer.clone();
                    }
                    let keyed = t.contains("dictionary") || t.contains("sequence");
                    let key = if t.contains("sequence") { "N1" } else { "a" };
                    let var = |n: &str| json!({"?": {"name": n}});
                    let read = |attribute: &Json, keyed: bool| {
                        let mut at = json!({"this": var("this"), "tag": var("tag")});
                        if keyed {
                            at["tag/key"] = json!(key);
                        }
                        json!({"assert": {"with": {"tag": attribute}}, "where": at})
                    };
                    let plain = json!({"the": "doc/text", "as": "text:", "pick": "all:"});
                    let own = json!({"the": "doc/lone", "as": "text:", "pick": "all:"});
                    let mut head_when = read(&plain, false);
                    if keyed {
                        head_when = json!({"assert": {"with": {"tag": {
                            "the": {"domain": "doc.from", "keyed": if t.contains("sequence") {"sequence"} else {"dictionary"}},
                            "as": "text:"}}},
                            "where": {"this": var("this"), "tag": var("tag"), "tag/key": var("tag/key")}});
                    }
                    let rules = [
                        ("premise", json!({"deduce": {"with": {"tag": own}}, "when": [read(&a, false)]})),
                        ("premise-key", json!({"deduce": {"with": {"tag": own}}, "when": [read(&a, keyed)]})),
                        ("head", json!({"deduce": {"with": {"tag": a}}, "when": [head_when]})),
                        ("unless", json!({"deduce": {"with": {"tag": own}}, "when": [read(&plain, false)], "unless": [read(&a, keyed)]})),
                        ("trigger", json!({"assert!": {"with": {"tag": own}}, "when": [read(&a, false)]})),
                        ("writes", json!({"assert!": {"with": {"tag": a}}, "when": [head_when]})),
                        ("retracts", json!({"retract!": {"with": {"tag": a}}, "when": [head_when]})),
                    ];
                    for (place, rule) in rules {
                        let name = format!("{t}|{k}|{}|{l}|{place}", pick);
                        let stored = if place == "trigger" || place == "writes" || place == "retracts" {
                            serde_json::from_value::<InductiveRule>(rule.clone())
                                .map(|r| (r.this().to_string(), r.encode()))
                                .map_err(|e| e.to_string())
                        } else {
                            serde_json::from_value::<DeductiveRuleDescriptor>(rule.clone())
                                .map_err(|e| e.to_string())
                                .and_then(|r| r.compile().map_err(|e| e.to_string()))
                                .map(|r| (r.this().to_string(), r.encode()))
                        };
                        match stored {
                            Ok((this, bytes)) => {
                                let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
                                println!("{}", json!({"name": name, "this": this, "hex": hex}));
                            }
                            Err(e) => println!("{}", json!({"name": name, "refused": e.chars().take(160).collect::<String>()})),
                        }
                    }
                }
            }
        }
    }
}
