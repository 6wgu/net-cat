// client.go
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

	// === الاستقبال بدون تكرار ===
	go func() {
		for {
			msg, err := r.ReadString('\n')
			if err != nil {
				log.Println("connection closed")
				os.Exit(0)
			}

			line := strings.TrimSpace(msg)

			// تجاهل الرسائل التي تحتوي اسمك + النص اللي انت كتبته
			// مثال: [time][you]: hello
			if shouldSkip(line) {
				continue
			}

			fmt.Println(line)
		}
	}()

	// === إرسال الاسم ===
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

	// نخزن الاسم علشان نعرف رسائلنا
	setMyName(name)

	// === إرسال الرسائل ===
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

		// نرسل الرسالة
		w.WriteString(text + "\n")
		w.Flush()

		// نطبع فقط الهيدر
		fmt.Printf("[%s][%s]:\n", time.Now().Format("2006-01-02 15:04:05"), name)

		time.Sleep(20 * time.Millisecond)
	}
}

var myName string

func setMyName(n string) {
	myName = n
}

func shouldSkip(msg string) bool {
	// يمنع طباعة:
	// [time][myname]: رسالتي
	if strings.Contains(msg, "]["+myName+"]") &&
		strings.Contains(msg, ": ") {
		return true
	}
	return false
}
