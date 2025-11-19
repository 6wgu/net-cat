package main

import (
	"bufio"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"reflect"
	"strings"
	"sync"
	"time"
)

type Client struct {
	Conn     net.Conn
	Name     string
	Outgoing chan string
}

type Server struct {
	Addr      string
	listener  net.Listener
	clients   map[string]*Client
	mu        sync.Mutex
	history   []string
	broadcast chan string
	join      chan *Client
	leave     chan *Client
	quit      chan struct{}
}

// isASCII checks if all characters in the string are ASCII
func isASCII(s string) bool {
	for _, c := range s {
		if c > 127 {
			return false
		}
	}
	return true
}

func StartServer(port string) {
	s := &Server{
		Addr:    ":" + port,
		clients: make(map[string]*Client),
		history: make([]string, 0),
		// make broadcast buffered so manage goroutine can enqueue messages
		broadcast: make(chan string, 32),
		join:      make(chan *Client),
		leave:     make(chan *Client),
		quit:      make(chan struct{}),
	}
	if err := s.run(); err != nil {
		log.Println("server error:", err)
		os.Exit(1)
	}
}

func (s *Server) run() error {
	ln, err := net.Listen("tcp", s.Addr)
	if err != nil {
		return err
	}
	s.listener = ln
	log.Println("listening on", s.Addr)

	go s.manage()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.quit:
				return nil
			default:
				log.Println("accept error:", err)
				continue
			}
		}
		go s.handleConn(conn)
	}
}

func (s *Server) manage() {
	for {
		select {
		case msg := <-s.broadcast:
			log.Println("broadcast:", msg)
			s.mu.Lock()
			s.history = append(s.history, msg)
			for _, c := range s.clients {
				select {
				case c.Outgoing <- msg:
				default:
				}
			}
			s.mu.Unlock()
		case c := <-s.join:
			log.Println("client joined:", c.Name)
			s.mu.Lock()
			s.clients[c.Name] = c
			clientsCopy := make(map[string]*Client, len(s.clients))
			for k, v := range s.clients {
				clientsCopy[k] = v
			}
			s.mu.Unlock()

			go s.sendHistory(c)

			msg := fmt.Sprintf("%s has joined our chat...", c.Name)
			for name, cl := range clientsCopy {
				if name == c.Name {
					continue
				}
				select {
				case cl.Outgoing <- msg:
				default:
				}
			}
		case c := <-s.leave:
			log.Println("client left:", c.Name)
			s.mu.Lock()
			delete(s.clients, c.Name)
			s.mu.Unlock()
			s.broadcast <- fmt.Sprintf("%s has left our chat...", c.Name)
		case <-s.quit:
			s.listener.Close()
			s.mu.Lock()
			for _, c := range s.clients {
				c.Conn.Close()
			}
			s.mu.Unlock()
			return
		}
	}
}

func (s *Server) sendHistory(c *Client) {
	// protect against the client.Outgoing being closed while we're sending history
	defer func() {
		if r := recover(); r != nil {
			log.Println("recovered in sendHistory:", r)
		}
	}()
	s.mu.Lock()
	history := make([]string, len(s.history))
	copy(history, s.history)
	s.mu.Unlock()
	for _, m := range history {
		if strings.Contains(m, c.Name+" has joined") || strings.Contains(m, c.Name+" has left") {
			continue
		}
		select {
		case c.Outgoing <- m:
		default:
		}
	}
}

func (s *Server) handleConn(conn net.Conn) {
	// control max clients to connect
	s.mu.Lock()
	if len(s.clients) >= 10 {
		s.mu.Unlock()
		conn.Write([]byte("[server]: max connections reached\n"))
		conn.Close()
		return
	}
	s.mu.Unlock()

	r := bufio.NewReader(conn)
	// send welcome banner and linux ASCII art, then prompt for name (no newline so nc users can type on same line)
	banner := "Welcome to TCP-Chat!\n"
	banner += "         _nnnn_\n"
	banner += "        dGGGGMMb\n"
	banner += "       @p~qp~~qMb\n"
	banner += "       M|@||@) M|\n"
	banner += "       @,----.JM|\n"
	banner += "      JS^\\__/  qKL\n"
	banner += "     dZP        qKRb\n"
	banner += "    dZP          qKKb\n"
	banner += "   fZP            SMMb\n"
	banner += "   HZM            MMMM\n"
	banner += "   FqM            MMMM\n"
	banner += " __| \".        |\\dS\"qML\n"
	banner += " |    `.       | `' \\Zq\n"
	banner += "_)      \\.___.,|     .'\n"
	banner += "\\____   )MMMMMP|   .'\n"
	banner += "     `-'       `--'\n"
	// prompt without newline so nc clients can type the name on same line
	prompt := "[ENTER YOUR NAME]: "
	conn.Write([]byte(banner + prompt))
	nameRaw, err := r.ReadString('\n')
	if err != nil {
		conn.Close()
		return
	}
	name := strings.TrimSpace(nameRaw)
	if name == "" {
		conn.Write([]byte("invalid name\n"))
		conn.Close()
		return
	}

	// ensure unique name; let user retry until they provide a unique non-empty name
	for {
		s.mu.Lock()
		_, exists := s.clients[name]
		s.mu.Unlock()
		if !exists {
			break
		}
		conn.Write([]byte("name already taken\n" + prompt))
		nameRaw, err = r.ReadString('\n')
		if err != nil {
			conn.Close()
			return
		}
		name = strings.TrimSpace(nameRaw)
		if name == "" {
			conn.Write([]byte("invalid name\n" + prompt))
			continue
		}
	}

	client := &Client{Conn: conn, Name: name, Outgoing: make(chan string, 16)}

	// register
	s.join <- client

	// start write pump
	go func() {
		w := bufio.NewWriter(conn)
		for msg := range client.Outgoing {
			w.WriteString(msg + "\n")
			w.Flush()
		}
	}()

	// read loop
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			break
		}
		text := strings.TrimSpace(line)
		if text == "" {
			// do not broadcast empty messages
			continue
		}
		// checks if the message is only ASCIIs or not
		if !isASCII(text) {
			conn.Write([]byte("Error: Only ASCII characters are allowed!\n"))
			continue
		}

		msg := fmt.Sprintf("[%s][%s]: %s", time.Now().Format("2006-01-02 15:04:05"), client.Name, text)
		s.broadcast <- msg
	}

	s.leave <- client
	client.Conn.Close()
	close(client.Outgoing)
}

func _used() {
	_ = reflect.TypeOf(0)
	_ = errors.New("x")
}
