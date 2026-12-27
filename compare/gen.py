"""One list of commands written as YAML documents and as notation, for a comparison."""
import json
C=[('table/create-sheet',{'table':'e:t:tb','name':'S2','order':'5.0','time':'1.0'}),
('table/create-column',{'sheet':'e:t:sh','at':'n:2','width':'120.0','time':'1.0'}),
('table/create-row',{'sheet':'e:t:sh','at':'n:3','height':'20.0','time':'1.0'}),
('table/create-cell',{'sheet':'e:t:sh','at':'B2','content':'=A1','time':'1.0'}),
('table/rename-sheet',{'sheet':'e:id:table/book/sheet1','name':'Renamed'}),
('table/edit-cell',{'cell':'e:id:table/book/s1!A1','content':'Edited'}),
('table/clear-cell',{'cell':'e:id:table/book/s1!A2'}),
('block/edit',{'subject':'e:bk:1','source':'one','notebook':'e:nb:1'}),
('block/edit',{'subject':'e:bk:2','source':'two','notebook':'e:nb:1'}),
('block/edit',{'subject':'e:bk:3','source':'three','notebook':'e:nb:1'}),
('block/place',{'subject':'e:bk:1','notebook':'e:nb:1','key':'N1'}),
('block/place',{'subject':'e:bk:2','notebook':'e:nb:1','key':'N5'}),
('block/place',{'subject':'e:bk:3','notebook':'e:nb:1','key':'N9'}),
('block/move',{'subject':'e:bk:1','notebook':'e:nb:1','from':'N1','key':'N7'}),
('block/remove',{'subject':'e:bk:3','notebook':'e:nb:1','key':'N9'}),
('notebook/retitle',{'subject':'e:nb:1','title':'Plans'}),
('block/insert',{'notebook':'e:nb:1','source':'tail','next':'e:case:none','prev':'e:bk:1'}),
('block/insert',{'notebook':'e:nb:1','source':'head','next':'e:bk:2','prev':'e:tonk:notebook/edge'})]
import re
fl={'time':lambda v:str(int(float(v)))}
def val(v): return v[2:] if v[:2]=='e:' else json.dumps(v[2:] if v[:2]=='n:' else v)
y=open('g.yaml','w'); w=open('g.txt','w')
for i,(c,a) in enumerate(C):
    f={k:(fl[k](v) if k in fl else val(v)) for k,v in a.items()}
    y.write(('---\n' if i else '')+c+'!:\n'+''.join(f'  {k}: {v}\n' for k,v in f.items()))
    c2={'block/insert':'block/insert'}.get(c,c)
    w.write(f'> (:{c2}! {{'+' '.join(f':{k} {v}' for k,v in f.items())+'})\n')
for q in ['(?s :sheet/name ?n)','(?s :sheet/table ?n)','(?s :cell/content ?n)','(?s :cell/at ?n)','(?s :column/width ?n)','(?s :row/height ?n)','(nb:1 :notebook/at* {?k ?e})','(?b :block/source ?s)','(?b :notebook/title ?s)']: w.write(f'> (select {q})\n')
