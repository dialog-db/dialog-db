import sys
p=sys.argv[1]; t=open(p).read()
o="""        assert_eq!(
            self.html(),
            dialog_html::render(places, frame)?,
            "the page held is the page drawn afresh"
        );"""
if o in t: open(p,'w').write(t.replace(o,"""        let fresh = dialog_html::render(places, frame)?;
        if self.html() != fresh { anyhow::bail!("HELD {} FRESH {fresh}", self.html()); }"""))
