# Indra

The idea behind indra is to be a AP distributed system that
allows users to propagate a single quic stream to an infinite amount of peers
Essentially, one person would connect to a proxy between the host server (the source of the stream) and child nodes to forward the QUIC stream to


I think I can use iroh.computer for this, and hopefully that means I can compile it down to wasm to make it super duper fast on the web.


There will be a WASM library, and a rust binary that gets shipped. The rust binary is for the host video stream


# Problems To Think About

## Churn
Since the ideal topology for the nodes would be a tree , when users join and leave, we have to make sure that interruption is minimal to child nodes.


## Leader Election
If the leader dies, a new node will have to connect to the source server and become the root of the tree.


## Relay Infra
Im not sure if there is a way to block a connection if two nodes on the network cant directory communicate.
Maybe I give the option to users to block or allow relays to be used. The only problem being that relays can get overloaded really fast if they have to relay hundereds of video streams at once.
