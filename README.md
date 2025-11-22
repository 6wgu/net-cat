# TCPChat

Simple terminal-based multi-client TCP chat server written in Go.

Supports:
- Server & Client mode
- Custom port selection
- Unique & ASCII-only usernames
- Timestamped messages
- Chat history for new joins
- Max 10 concurrent clients

---

## Usage

```sh
# Start server on default port 8989
./TCPChat

# Start server on custom port
./TCPChat 2525
./TCPChat server 2525

# Start client
./TCPChat client 127.0.0.1 8989
```
---

## Project Structure
```console
-NET-CAT/
- │
- ├── main.go
- ├── go.mod
- ├── README.md
- └── Functions/
-    ├── client.go
-    ├── server.go
-    └── utils.go
```
---

## Example 
# Server
```sh
$ ./TCPChat
listening on :8989
```
# Client
```sh
listening on :8989
2025-11-22 14:32:11 - John joined
2025-11-22 14:32:25 - [2025-11-22 14:32:25][John]: Hello Reboot :)
2025-11-22 14:33:02 - John left
```

---

## Authors:

### Abbas Al Abdulwahab (aalabdulw)
### Hussain Madan (humadan)
