. /tmp/claude-0/s/632662052882/scratchpad/tonkturn.sh
t concept add person --field name:text:one >/dev/null
six make=six,make=seven,up=six,write=seven
t branch
t switch six
t assert person --name Alice
t query person
t switch seven
t switch main
t branch
six list,delete=seven,list
t branch
t query person
