. /tmp/claude-0/s/632662052882/scratchpad/tonkturn.sh
t concept add person --field name:text:one
t assert person alice --name Alice
t branch
six list,make=six,list
t branch
t status
six up=six,make=gone,list,delete=gone,list
t branch
six switch=six
t branch
t status
t show
t switch main
t branch
six list
