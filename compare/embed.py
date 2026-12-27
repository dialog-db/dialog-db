"""Prints a library file with each `"@include ./path"` the text of that file:
embed.py FILE.clj DIR"""
import re,sys
def text(m): return '"'+open(f'{sys.argv[2]}/{m[1]}').read().replace('\\','\\\\').replace('"','\\"')+'"'
sys.stdout.write(re.sub(r'"@include (\./[^"]+)"',text,open(sys.argv[1]).read()))
