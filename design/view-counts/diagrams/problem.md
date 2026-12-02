# Problem diagram: a count and a repeat need the same host

```text
                     one host row
                 channel / notebook
                  /              \
       count hole                  repeated children
   message/block count          messages / blocks by key
          ^                              ^
          |                              |
   aggregate fold                 nested level chain
          |                              |
          +---------- no frame relationship ---------+

The mount can change holes in a row broadcast by that row's own chain.
It cannot currently use one fold's group result to set a hole in a row
owned by another chain.
```
