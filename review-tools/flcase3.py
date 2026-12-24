from flcase2 import fresh,say,R
for v in 'op':
    d=fresh('p'+v); a=R(0,v,d); b=R(1,'f',d); print('== only pulls, beside',v); say(a,'put a','push'); say(b,'pull','level','push'); say(a,'put b','push'); say(b,'pull','level','push','look'); say(a,'pull','put c','push'); say(b,'put mine','level'); a.stop(); b.stop()
