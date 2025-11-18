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

// ASCII filter (added)
func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 32 || s[i] > 126 {
			return false
		}
	}
	return true
}

func StartClient(host, port string) {
	addr := net.JoinHostPort(host, port)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		log.Fatalln("failed to connect:", err)
	}
	defer conn.Close()

	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)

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

	stdin := bufio.NewReader(os.Stdin)
	fmt.Print("Enter your name: ")
	name, err := stdin.ReadString('\n')
	if err != nil {
		log.Fatalln("failed to read name:", err)
	}
	name = strings.TrimSpace(name)

	// ASCII validation (added)
	if !isASCII(name) {
		fmt.Println("[client]: only ASCII name allowed")
		return
	}

	if name == "" {
		fmt.Println("invalid name")
		return
	}
	w.WriteString(name + "\n")
	w.Flush()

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

		// ASCII restriction (added)
		if !isASCII(text) {
			fmt.Println("[client]: only ASCII allowed")
			continue
		}

		w.WriteString(text + "\n")
		w.Flush()
	}
	time.Sleep(100 * time.Millisecond)
}
