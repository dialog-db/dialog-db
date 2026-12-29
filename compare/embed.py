"""Prints a library file with each `"@include ./path"` the text of that file:
embed.py FILE.clj DIR...
The first DIR that has the file gives it: the port's own `library/`, then tonk's."""
import os,re,sys
def text(m): return '"'+open(next(p for d in sys.argv[2:] if os.path.exists(p:=f'{d}/{m[1]}'))).read().replace('\\','\\\\').replace('"','\\"')+'"'
sys.stdout.write(re.sub(r'"@include (\./[^"]+)"',text,open(sys.argv[1]).read()))
