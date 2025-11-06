# TCPChat (NetCat-like group chat)

Simple NetCat-like server/client in Go implementing a group chat.

Usage:

- Start server on default port 8989:

  ./TCPChat server

- Start server on custom port:

  ./TCPChat server 9000

- Start client:

  ./TCPChat client 127.0.0.1 8989

Allowed packages: io, log, os, fmt, net, sync, time, bufio, errors, strings, reflect
