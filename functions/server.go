package functions

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"time"
)

type Client struct {
	Conn     net.Conn
	Name     string
	Outgoing chan string
	Quit     chan struct{}
}

type Server struct {
	Addr     string
	listener net.Listener

	mu          sync.Mutex
	clients     map[string]*Client
	history     []string
	connections int // <-- ADDED

	join  chan *Client
	leave chan *Client
	quit  chan struct{}
}

func StartServer(port string) {
	s := &Server{
		Addr:    ":" + port,
		clients: make(map[string]*Client),
		history: make([]string, 0),
		join:    make(chan *Client),
		leave:   make(chan *Client),
		quit:    make(chan struct{}),
	}
	if err := s.run(); err != nil {
		log.Println("server error:", err)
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

		// ---- EDIT ADDED HERE ----
		s.mu.Lock()
		if s.connections >= 10 {
			s.mu.Unlock()
			conn.Write([]byte("[server]: max connections reached\n"))
			conn.Close()
			continue
		}
		s.connections++
		s.mu.Unlock()
		// -------------------------

		go s.handleConn(conn)
	}
}

func (s *Server) manage() {
	for {
		select {
		case c := <-s.join:
			s.mu.Lock()
			s.clients[c.Name] = c
			s.mu.Unlock()

			fmt.Println(time.Now().Format("2006-01-02 15:04:05"), "-", c.Name, "joined chat")

			go s.sendHistory(c)
			c.Outgoing <- PatternSending(c.Name)

			joinMsg := fmt.Sprintf("\n%s has joined our chat...", c.Name)
			for _, cl := range s.snapshotClients() {
				if cl != c {
					select {
					case cl.Outgoing <- joinMsg + "\n" + PatternSending(cl.Name):
					default:
					}
				}
			}

		case c := <-s.leave:
			s.mu.Lock()
			delete(s.clients, c.Name)
			s.mu.Unlock()

			fmt.Println(time.Now().Format("2006-01-02 15:04:05"), "-", c.Name, "left chat")
			close(c.Quit)
			c.Conn.Close()

			leaveMsg := fmt.Sprintf("\n%s has left our chat...", c.Name)
			for _, cl := range s.snapshotClients() {
				if cl != c {
					select {
					case cl.Outgoing <- leaveMsg + "\n" + PatternSending(cl.Name):
					default:
					}
				}
			}

		case <-s.quit:
			s.listener.Close()
			for _, c := range s.clients {
				close(c.Quit)
				c.Conn.Close()
			}
			s.clients = make(map[string]*Client)
			return
		}
	}
}

func (s *Server) snapshotClients() []*Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Client, 0, len(s.clients))
	for _, c := range s.clients {
		out = append(out, c)
	}
	return out
}

func (s *Server) sendHistory(c *Client) {
	s.mu.Lock()
	history := make([]string, len(s.history))
	copy(history, s.history)
	s.mu.Unlock()

	for _, m := range history {
		if strings.Contains(m, c.Name+" has joined") || strings.Contains(m, c.Name+" has left") {
			continue
		}
		select {
		case c.Outgoing <- m + "\n":
		default:
		}
	}
}

func (s *Server) broadcastMessage(msg string, sender *Client) {
	s.mu.Lock()
	s.history = append(s.history, msg)
	s.mu.Unlock()

	fmt.Println(msg)

	for _, client := range s.snapshotClients() {
		if client != sender {
			select {
			case client.Outgoing <- "\n" + msg + "\n" + PatternSending(client.Name):
			default:
			}
		}
	}
}

func (s *Server) handleConn(conn net.Conn) {

	// ---- EDIT ADDED HERE ----
	defer func() {
		s.mu.Lock()
		s.connections--
		s.mu.Unlock()
	}()
	// -------------------------

	s.mu.Lock()
	if len(s.clients) >= 10 {
		s.mu.Unlock()
		conn.Write([]byte("[server]: max connections reached\n"))
		conn.Close()
		return
	}
	s.mu.Unlock()

	r := bufio.NewReader(conn)
	banner := "Welcome to TCP-Chat!\n" +
		"         nnnn\n" +
		"        dGGGGMMb\n" +
		"       @p~qp~~qMb\n" +
		"       M|@||@) M|\n" +
		"       @,----.JM|\n" +
		"      JS^\\__/  qKL\n" +
		"     dZP        qKRb\n" +
		"    dZP          qKKb\n" +
		"   fZP            SMMb\n" +
		"   HZM            MMMM\n" +
		"   FqM            MMMM\n" +
		" __| \".        |\\dS\"qML\n" +
		" |    `.       | `' \\Zq\n" +
		")      \\.__.,|     .'\n" +
		"\\__   )MMMMMP|   .'\n" +
		"     `-'       `--'\n"

	conn.Write([]byte(banner))

	prompt := "[ENTER YOUR NAME]: "
	var client *Client

	for {
		conn.Write([]byte(prompt))
		nameRaw, err := r.ReadString('\n')
		if err != nil {
			conn.Close()
			return
		}
		name := strings.TrimSpace(nameRaw)

		if name == "" {
			conn.Write([]byte("Invalid name\n"))
			continue
		}
		if !IsASCII(name) {
			conn.Write([]byte("[server]: Only ASCII allowed\n"))
			continue
		}
		s.mu.Lock()
		_, exists := s.clients[name]
		s.mu.Unlock()
		if exists {
			conn.Write([]byte("Name already taken\n"))
			continue
		}

		client = &Client{
			Conn:     conn,
			Name:     name,
			Outgoing: make(chan string, 16),
			Quit:     make(chan struct{}),
		}
		s.join <- client
		break
	}

	// writer
	go func(c *Client) {
		w := bufio.NewWriter(c.Conn)
		for {
			select {
			case msg := <-c.Outgoing:
				if _, err := w.WriteString(msg); err != nil {
					return
				}
				if err := w.Flush(); err != nil {
					return
				}
			case <-c.Quit:
				return
			}
		}
	}(client)

	// reader
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			break
		}
		text := strings.TrimSpace(line)
		if text == "" {
			client.Outgoing <- PatternSending(client.Name)
			continue
		}
		if !IsASCII(text) {
			client.Outgoing <- "[server]: Only ASCII allowed\n" + PatternSending(client.Name)
			continue
		}
		msg := fmt.Sprintf("[%s][%s]: %s", time.Now().Format("2006-01-02 15:04:05"), client.Name, text)
		s.broadcastMessage(msg, client)
		client.Outgoing <- PatternSending(client.Name)
	}

	s.leave <- client
}

func PatternSending(clientName string) string {
	return fmt.Sprintf("[%s][%s]: ", time.Now().Format("2006-01-02 15:04:05"), clientName)
}
