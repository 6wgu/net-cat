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
}

type Server struct {
	Addr     string
	listener net.Listener
	clients  map[string]*Client
	mu       sync.Mutex
	history  []string
	join     chan *Client
	leave    chan *Client
	quit     chan struct{}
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
			fmt.Println(time.Now().Format("2006-01-02 15:04:05"), "-", c.Name, "joined chat") // log to server console (join)

			// Send chat history first
			go func() {
				s.sendHistory(c)
				c.Outgoing <- PatternSending(c.Name)
			}()

			// Notify other clients
			joinMsg := fmt.Sprintf("\n%s has joined our chat...", c.Name)
			s.mu.Lock()
			for _, cl := range s.clients {
				if cl != c {
					outMsg := joinMsg + "\n" + PatternSending(cl.Name)
					select {
					case cl.Outgoing <- outMsg:
					default:
					}
				}
			}
			s.mu.Unlock()

		case c := <-s.leave:
			s.mu.Lock()
			delete(s.clients, c.Name)
			s.mu.Unlock()

			fmt.Println(time.Now().Format("2006-01-02 15:04:05"), "-", c.Name, "left chat") // log to server console (leave)

			leaveMsg := fmt.Sprintf("\n%s has left our chat...", c.Name)
			s.mu.Lock()
			for _, cl := range s.clients {
				outMsg := leaveMsg + "\n" + PatternSending(cl.Name)
				select {
				case cl.Outgoing <- outMsg:
				default:
				}
			}
			s.mu.Unlock()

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
	fmt.Println(msg) // log to server console (Message)
	for _, client := range s.clients {
		if client != sender {
			outMsg := "\n" + msg + "\n" + PatternSending(client.Name)
			select {
			case client.Outgoing <- outMsg:
			default:
			}
		}
	}
	s.mu.Unlock()
}

func (s *Server) handleConn(conn net.Conn) {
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
		"         _nnnn_\n" +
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
		"_)      \\.___.,|     .'\n" +
		"\\____   )MMMMMP|   .'\n" +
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

		// empty check
		if name == "" {
			conn.Write([]byte("invalid name\n"))
			continue
		}

		// ASCII-only check
		if !IsASCII(name) {
			conn.Write([]byte("[server]: Only ASCII allowed\n"))
			continue
		}

		// name already taken
		s.mu.Lock()
		_, exists := s.clients[name]
		s.mu.Unlock()
		if exists {
			conn.Write([]byte("name already taken\n"))
			continue
		}

		client = &Client{Conn: conn, Name: name, Outgoing: make(chan string, 16)}
		s.join <- client
		break
	}

	// start write pump
	go func(c *Client) {
		w := bufio.NewWriter(c.Conn)
		for msg := range c.Outgoing {
			w.WriteString(msg)
			w.Flush()
		}
	}(client)

	// read loop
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

		// reject non-ASCII messages
		if !IsASCII(text) {
			client.Outgoing <- "[server]: Only ASCII allowed\n" + PatternSending(client.Name)
			continue
		}

		msg := fmt.Sprintf("[%s][%s]: %s", time.Now().Format("2006-01-02 15:04:05"), client.Name, text)
		s.broadcastMessage(msg, client)
		client.Outgoing <- PatternSending(client.Name)
	}

	s.leave <- client
	client.Conn.Close()
	close(client.Outgoing)
}

func PatternSending(clientName string) string {
	return fmt.Sprintf("[%s][%s]: ", time.Now().Format("2006-01-02 15:04:05"), clientName)
}
