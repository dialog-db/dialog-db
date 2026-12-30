//! Reads what 0.5.1 stored (one JSON line a rule) and says what the upgrade
//! makes of each.
use dialog_query::migration::{Rewritten, rewrite_body};
use dialog_query::{DeductiveRule, InductiveRule};
use serde_json::{Value as Json, json};
use std::io::BufRead as _;

fn main() {
    for line in std::io::stdin().lock().lines() {
        let row: Json = serde_json::from_str(&line.expect("a line")).expect("json");
        let Some(hex) = row["hex"].as_str() else { continue };
        let name = row["name"].as_str().expect("a name");
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
            .collect();
        let read = |bytes: &[u8]| -> Result<(String, Vec<u8>), String> {
            let place = name.rsplit('|').next().expect("a place");
            if ["trigger", "writes", "retracts"].contains(&place) {
                InductiveRule::decode(bytes).map(|r| (r.this().to_string(), r.encode()))
            } else {
                DeductiveRule::decode(bytes).map(|r| (r.this().to_string(), r.encode()))
            }
        };
        let mut twice = false;
        let (what, result) = match rewrite_body(&bytes) {
            Ok(Rewritten::Unchanged) => ("unchanged", read(&bytes)),
            Ok(Rewritten::Rewritten(new)) => {
                let again = rewrite_body(&new);
                twice = !(again == Ok(Rewritten::Unchanged)
                    || again == Ok(Rewritten::Rewritten(new.clone())));
                ("rewritten", read(&new))
            }
            Ok(Rewritten::Unmapped(why)) => {
                let why: Vec<String> = why.iter().map(ToString::to_string).collect();
                println!("{}", json!({"name": name, "what": "unmapped", "why": why}));
                continue;
            }
            Err(e) => {
                println!("{}", json!({"name": name, "what": "error", "why": e}));
                continue;
            }
        };
        match result {
            Ok((this, encoded)) => {
                let same = read(&encoded).map(|r| r.0 == this).unwrap_or(false);
                println!("{}", json!({"name": name, "what": what, "this": this, "stored-reads-back": same, "twice": twice}));
            }
            Err(e) => println!("{}", json!({"name": name, "what": what, "undecodable": e.chars().take(200).collect::<String>()})),
        }
    }
}
