package functions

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

	go func() {
		for {
			msg, err := r.ReadString('\n')
			if err != nil {
				log.Println("connection closed")
				os.Exit(0)
			}
			line := strings.TrimSpace(msg)
			if ShouldSkip(line) {
				continue
			}
			fmt.Println(line)
		}
	}()

	stdin := bufio.NewReader(os.Stdin)
	fmt.Print("Enter your name: ")
	name, _ := stdin.ReadString('\n')
	name = strings.TrimSpace(name)
	if name == "" {
		fmt.Println("invalid name")
		return
	}
	w.WriteString(name + "\n")
	w.Flush()
	SetMyName(name)

	for {
		text, err := stdin.ReadString('\n')
		if err != nil {
			break
		}
		text = strings.TrimSpace(text)
		if text == "" {
			continue
		}
		if text == "/quit" {
			fmt.Println("bye")
			return
		}
		if !IsASCII(text) {
			fmt.Println("[client]: Only ASCII characters are allowed!")
			continue
		}
		w.WriteString(text + "\n")
		w.Flush()
		fmt.Printf("[%s][%s]:\n", time.Now().Format("2006-01-02 15:04:05"), name)
		time.Sleep(20 * time.Millisecond)
	}
}
