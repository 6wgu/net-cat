package main

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"
)

func StartClient(host, port string) {
	addr := net.JoinHostPort(host, port)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		log.Fatalln("failed to connect:", err)
	}
	defer conn.Close()

	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)

	// start goroutine to print incoming server messages continuously
	go func() {
		for {
			msg, err := r.ReadString('\n')
			if err != nil {
				log.Println("connection closed")
				os.Exit(0)
			}
			fmt.Print(strings.TrimRight(msg, "\n") + "\n")
		}
	}()

	// prompt locally for name and send it. This lets nc clients still type on the server prompt
	stdin := bufio.NewReader(os.Stdin)
	fmt.Print("Enter your name: ")
	name, err := stdin.ReadString('\n')
	if err != nil {
		log.Fatalln("failed to read name:", err)
	}
	name = strings.TrimSpace(name)
	if name == "" {
		fmt.Println("invalid name")
		return
	}
	w.WriteString(name + "\n")
	w.Flush()

	// read stdin and send to server
	for {
		text, err := stdin.ReadString('\n')
		if err != nil {
			break
		}
		text = strings.TrimRight(text, "\n")
		if text == "" {
			continue
		}
		// allow client to type /quit
		if text == "/quit" {
			fmt.Println("bye")
			return
		}
		w.WriteString(text + "\n")
		w.Flush()
	}
	time.Sleep(100 * time.Millisecond)
}
