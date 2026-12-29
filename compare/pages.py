"""Holds what a page names to what the library has. pages.py, from anywhere; it
prints what is missing and ends with 1.

- Every route's concept has the view `ui`: `/notebook` shows
  `xyz.tonk.notebook/index-route` by `xyz.tonk.notebook.index-route.view/ui`.
- So has what a name first points to: `id:tonk/space` is a space's home.
- Every view a `tonk-display` names by constants exists: its `:model`, and its
  `:view`, or `ui` with an `:entity` and `directory` without one.
- Every custom element the library makes or defines is tonk's own by its prefix,
  `tonk-`, `ui-` or `wa-`, or is in `listed.txt`, with its hyphenated attributes or none.
  One that is not is taken for a person's, `Html::owning`.

A display that names its concept by a variable is counted, not checked."""
import glob,os,re,sys
here=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','library')
views=set();routes=set();shown=[];told=0;tags=set()
def element(text,at):
    """The attributes of the element whose map opens first after `at`."""
    start=text.index('{',at); depth=0; quoted=False
    for i in range(start,len(text)):
        c=text[i]
        if c=='"' and text[i-1]!='\\': quoted=not quoted
        elif quoted: continue
        elif c in '{[(': depth+=1
        elif c in '}])':
            depth-=1
            if not depth: return text[start:i+1]
for path in sorted(glob.glob(os.path.join(here,'**','*.clj'),recursive=True)):
    text=re.sub(r'(?m)^\s*;.*$','',open(path).read()); name=os.path.basename(path)
    views|=set(re.findall(r'\(concept\s+:\S+\s+:the\s+(\S+\.view/[^\s)]+)',text))
    for full in re.findall(r':route/concept\s+:([^\s)]+)',text)+re.findall(r':seed/route!\s+\{[^}]*:concept\s+:([^\s}]+)',text):
        if '/' in full and '.' in full: routes.add((full,name))
    for full in re.findall(r':seed/name!\s+\{:entity\s+:([^\s}]+)',text): routes.add((full,name))
    tags|=set(re.findall(r'\[:([a-z][a-z0-9]*-[a-z0-9-]+)',text))|set(re.findall(r'id:(\S+)\s+:name/referent\s+tonk:element/',text))
    for m in re.finditer(r'\[:tonk-display\s',text):
        given=element(text,m.start())
        model=re.search(r':model\s+(\S+?)[\s}]',given)[1]; view=re.search(r':view\s+(\S+?)[\s}]',given)
        if model.startswith('?') or view and view[1].startswith('?'): told+=1; continue
        facet=view[1].strip('"') if view else 'ui' if re.search(r':entity\s',given) else 'directory'
        shown.append((model.strip(':"'),facet,name))
named=lambda full,facet: full.replace('/','.')+'.view/'+facet
off=[f'{at}: {full} is a page and has no {named(full,"ui")}' for full,at in sorted(routes) if named(full,'ui') not in views]
off+=[f'{at}: a display names {named(full,facet)}, which is missing' for full,facet,at in sorted(set(shown)) if named(full,facet) not in views]
listed={line.split()[0] for line in open(os.path.join(here,'..','listed.txt')) if line.split()}
off+=[f'listed.txt: {tag} is missing' for tag in sorted(tags-listed) if not tag.startswith(('tonk-','ui-','wa-'))]
print(*off,sep='\n' if off else ''); print(len(routes),'pages',len(shown),'displays by constants',told,'by variables',len(tags),'elements',len(off),'off')
sys.exit(bool(off))
