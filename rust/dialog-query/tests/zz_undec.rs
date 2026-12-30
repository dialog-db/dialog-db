#![cfg(not(target_arch = "wasm32"))]
use dialog_query::DeductiveRule;
use dialog_query::migration::{Rewritten, rewrite_body};
#[test]
fn zz_undecodable() {
    let text = std::fs::read_to_string(std::env::var("ZZ_RULES").unwrap()).unwrap();
    for line in text.lines() {
        let row: Vec<&str> = line.split('\t').collect();
        if row[5] != "bytes" {
            continue;
        }
        let bytes: Vec<u8> = (0..row[6].len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&row[6][i..i + 2], 16).unwrap())
            .collect();
        let said = match rewrite_body(&bytes) {
            Ok(Rewritten::Rewritten(bytes)) => format!(
                "rewritten {:?}",
                DeductiveRule::decode(&bytes).map(|_| "decodes")
            ),
            Ok(Rewritten::Unchanged) => format!(
                "unchanged {:?}",
                DeductiveRule::decode(&bytes).map(|_| "decodes")
            ),
            Ok(Rewritten::Unmapped(why)) => format!("unmapped {why:?}"),
            Err(error) => format!("no body {error:?}"),
        };
        println!("ZZ {} last {} entries {}: {said}", row[0], row[1], row[2]);
    }
}
