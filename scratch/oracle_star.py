path = "rust/dialog-notation/tests/conformance.rs"
with open(path) as f:
    text = f.read()
text = text.replace(
    '"(claim (:oracle/p{at} any) {{:the :app.oracle/p{at} :cardinality :many}})\\n\\',
    '"(claim (:oracle/p{at}* any) :app.oracle/p{at})\\n\\',
)
text = text.replace(
    "(rule ({subject} :oracle/p{at} {{:at true {}}}) {})",
    "(rule ({subject} :oracle/p{at}* {{:at true {}}}) {})",
)
text = text.replace(
    'format!("(select ({} :oracle/p{at} ?r))", self.subject)',
    'format!("(select ({} :oracle/p{at}* ?r))", self.subject)',
)
text = text.replace("(rule (b:1 :oracle/p2 {:v0", "(rule (b:1 :oracle/p2* {:v0")
with open(path, "w") as f:
    f.write(text)
print(text.count("oracle/p{at}*"))
