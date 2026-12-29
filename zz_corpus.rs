//! Review of #2404: read rule bodies (hex, one a line, from stdin) and write
//! the identity each has here, the same rule under a number of other writings,
//! and how its variables are written, so two commits can be compared.
//!   /home/user/target-pr/release/zz_corpus < bodies > identities
use std::io::BufRead as _;

use dialog_query::{DeductiveRule, InductiveRule};

fn main() {
    for line in std::io::stdin().lock().lines() {
        let line = line.unwrap();
        let body: Vec<u8> = (0..line.len() / 2)
            .map(|at| u8::from_str_radix(&line[2 * at..2 * at + 2], 16).unwrap())
            .collect();
        let (identity, text) = match (DeductiveRule::decode(&body), InductiveRule::decode(&body)) {
            (Ok(rule), _) => (rule.this().to_string(), serde_json::to_string(&rule).unwrap_or_default()),
            (_, Ok(rule)) => (rule.this().to_string(), serde_json::to_string(&rule.canonical_descriptor()).unwrap_or_default()),
            (Err(one), Err(_)) => ("unread".into(), one),
        };
        println!("{line}\t{identity}\t{text}");
    }
}
