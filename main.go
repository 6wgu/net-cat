package main

import (
	"fmt"
	"os"
	"strconv"
)

func usage() {
	fmt.Println("[USAGE]: ./TCPChat                # start server on default port 8989")
	fmt.Println("[USAGE]: ./TCPChat $port           # start server on given port")
	fmt.Println("[USAGE]: ./TCPChat server $port    # explicit server mode")
	fmt.Println("[USAGE]: ./TCPChat client $host $port # explicit client mode")
}

func isNumeric(s string) bool {
	_, err := strconv.Atoi(s)
	return err == nil
}

func main() {
	// Accept multiple invocation styles for convenience:
	//  - no args: start server on 8989
	//  - one numeric arg: start server on that port
	//  - two args where one is numeric and the other is host: client mode (port+host any order)
	//  - explicit: server $port or client $host $port

	args := os.Args
	if len(args) == 1 {
		// no args -> default server
		StartServer("8989")
		return
	}

	// len >=2
	// explicit modes first
	if args[1] == "server" {
		port := "8989"
		if len(args) >= 3 {
			port = args[2]
		}
		StartServer(port)
		return
	}
	if args[1] == "client" {
		if len(args) != 4 {
			usage()
			return
		}
		host := args[2]
		port := args[3]
		StartClient(host, port)
		return
	}

	// shorthand: single numeric arg -> server on that port
	if len(args) == 2 {
		if isNumeric(args[1]) {
			StartServer(args[1])
			return
		}
		usage()
		return
	}

	// anything else: print usage (require explicit 'server' or 'client' for multi-arg forms)
	usage()
}
