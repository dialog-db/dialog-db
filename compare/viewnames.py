"""Holds the views of library/ to the rule tonk finds them by: a view shows the
concept `a.b/c` under the name `a.b.c.view/<facet>`. viewnames.py, from anywhere;
it prints what is off and ends with 1."""
import glob,os,re,sys
# What these show is no concept of one name: a person's label, a table and a
# notebook, whose fields are each a concept.
APART={'xyz.tonk.account','xyz.tonk.table','xyz.tonk.notebook'}
here=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','library')
concepts=set();views={}
for path in glob.glob(os.path.join(here,'**','*.clj'),recursive=True):
    text=re.sub(r'(?m)^\s*;.*$','',open(path).read())
    for full in re.findall(r'\(concept\s+:\S+\s+:the\s+([^\s)]+)',text):
        if '.view/' in full: views[full]=os.path.basename(path)
        else: concepts.add(full.replace('/','.'))
off=[(full,path) for full,path in sorted(views.items())
     if full.split('.view/')[0] not in concepts|APART]
for full,path in off: print(path,full,'shows no concept')
print(len(views),'views',len(off),'off')
sys.exit(bool(off))
