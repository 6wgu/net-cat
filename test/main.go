package main

import (
    "fmt"
    "net"
    "sync"
    "time"
)

func main() {
    const n = 1000
    var wg sync.WaitGroup
    for i := 0; i < n; i++ {
        wg.Add(1)
        go func(id int) {
            defer wg.Done()
            conn, err := net.Dial("tcp", "127.0.0.1:8989")
            if err != nil {
                return
            }
            defer conn.Close()
            fmt.Fprintf(conn, "user%d\n", id)
            time.Sleep(time.Millisecond * 10)
            fmt.Fprintf(conn, "hello%d\n", id)
        }(i)
    }
    wg.Wait()
	fmt.Println("All clients have finished.")
}