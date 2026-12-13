import re
path = "rust/dialog-notation/tests/levels.rs"
with open(path) as f:
    text = f.read()

text = text.replace('''impl Receiver {
    fn new(watched: &mut Watched) -> Result<Self> {
        Ok(Self {
            mount: Mount::new(watched.chains()?.to_vec())?,
            log: TextLog::default(),
        })
    }

    /// Apply the frame the view says, and check that a receiver given
    /// only the snapshot holds the same rows. A frame needs no poll: the
    /// patch path stays closed.
    async fn step(&mut self, watched: &mut Watched, notebook: &Notebook) -> Result<String> {
        let frame = watched.frame(&notebook.operator).await?;''', '''impl Receiver {
    fn new(watched: &Leveled) -> Result<Self> {
        Ok(Self {
            mount: Mount::new(watched.chains().to_vec())?,
            log: TextLog::default(),
        })
    }

    /// Apply the frame the view says, and check that a receiver given
    /// only the snapshot holds the same rows.
    async fn step(&mut self, watched: &mut Leveled, notebook: &Notebook) -> Result<String> {
        let frame = watched.poll(&notebook.operator).await?;''')

for view in ["todo/byline", "todo/apart"]:
    old = '''live.watch_plan(
        plan_of(&format!("{AUTHORED}\\n(select (%s ?t is: ?line))"))?,
        None,
    )?''' % view
    new = '''live.watch(&shaped(&format!(
        "{AUTHORED}\\n(select (?t :%s {{:html ?line}}))"
    ))?)?''' % view
    print(view, text.count(old))
    text = text.replace(old, new)

text = text.replace("Receiver::new(&mut watched)", "Receiver::new(&watched)")
text = text.replace("watched.chains()?.len()", "watched.chains().len()")
text = text.replace(".frame_between(", ".poll_between(")
text = text.replace("watched.frame(&notebook.operator)", "watched.poll(&notebook.operator)")
with open(path, "w") as f:
    f.write(text)
print("watch_plan left:", text.count("watch_plan"))
