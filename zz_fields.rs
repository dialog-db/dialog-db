//! Review of #2417: which of the fields its comparison tries a concept takes.
use dialog_query::proposition::Proposition;
use serde_json::json;
fn main() {
    for the in [json!("doc/v"), json!({"symbol:": "doc/w"}), json!({"domain": "app.list", "keyed": "dictionary"})] {
        for kind in ["", "text:", "natural:", "integer:", "float:", "entity:", "symbol:", "boolean:", "bytes:", "any:", "composite:"] {
            let mut took = Vec::new();
            for (what, extra) in [("plain", json!({})), ("optional", json!({"optional": true})), ("many", json!({"cardinality": "many"})), ("in", json!({"in": "memory:"})), ("in ?", json!({"in": {"?": {"name": "where"}}})),
                ("conforms", json!({"conforms": {"with": {"t": {"the": "doc/t", "as": "text:"}}}}))] {
                let mut field = json!({"the": the});
                if !kind.is_empty() { field["as"] = json!(kind); }
                for (k, v) in extra.as_object().unwrap() { field[k] = v.clone(); }
                let read = json!({"assert": {"with": {"v": field, "u": {"the": "doc/there", "as": "text:"}}}, "where": {"this": {"?": {"name": "this"}}, "v": {"?": {"name": "v"}}}});
                match serde_json::from_value::<Proposition>(read) { Ok(_) => took.push(what), Err(e) if what == "plain" => println!("   {e}"), _ => {} }
            }
            println!("{the} {kind} {took:?}");
        }
    }
}
