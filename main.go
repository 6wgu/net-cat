package main

import (
	"fmt"
	"os"
	"strconv"
	"tcpchat/functions"
)

func usage() {
	fmt.Println("[USAGE]: ./TCPChat                		# start server on default port 8989")
	fmt.Println("[USAGE]: ./TCPChat $port           	# start server on given port")
	fmt.Println("[USAGE]: ./TCPChat server $port    	# explicit server mode")
	fmt.Println("[USAGE]: ./TCPChat client $host $port 	# explicit client mode")
}

func isNumeric(s string) bool {
	_, err := strconv.Atoi(s)
	return err == nil
}

func main() {
	args := os.Args
	if len(args) == 1 {
		functions.StartServer("8989")
		return
	}

	if args[1] == "server" {
		port := "8989"
		if len(args) >= 3 {
			port = args[2]
		}
		functions.StartServer(port)
		return
	}
	if args[1] == "client" {
		if len(args) != 4 {
			usage()
			return
		}
		host := args[2]
		port := args[3]
		functions.StartClient(host, port)
		return
	}

	if len(args) == 2 {
		if isNumeric(args[1]) {
			functions.StartServer(args[1])
			return
		}
		usage()
		return
	}

	usage()
}
