package functions

import (
	"bufio"
	"context"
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
	ctx      context.Context
	cancel   context.CancelFunc
}

type Server struct {
	Addr     string
	listener net.Listener

	mu      sync.Mutex
	clients map[string]*Client
	history []string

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
		go s.handleConn(conn)
	}
}

func (s *Server) manage() {
	for {
		select {
		case c := <-s.join:
			// add client
			s.mu.Lock()
			s.clients[c.Name] = c
			s.mu.Unlock()

			fmt.Println(time.Now().Format("2006-01-02 15:04:05"), "-", c.Name, "joined chat")

			// send history + prompt to the new client
			go func(cl *Client) {
				s.sendHistory(cl)
				cl.Outgoing <- PatternSending(cl.Name)
			}(c)

			// notify others
			joinMsg := fmt.Sprintf("\n%s has joined our chat...", c.Name)
			clients := s.snapshotClients()
			for _, cl := range clients {
				if cl == c {
					continue
				}
				outMsg := joinMsg + "\n" + PatternSending(cl.Name)
				select {
				case cl.Outgoing <- outMsg:
				default:
				}
			}

		case c := <-s.leave:
			// remove client and clean up
			s.mu.Lock()
			delete(s.clients, c.Name)
			s.mu.Unlock()

			fmt.Println(time.Now().Format("2006-01-02 15:04:05"), "-", c.Name, "left chat")

			// cancel the client context and close its conn
			c.cancel()
			c.Conn.Close()

			leaveMsg := fmt.Sprintf("\n%s has left our chat...", c.Name)
			clients := s.snapshotClients()
			for _, cl := range clients {
				if cl == c {
					continue
				}
				outMsg := leaveMsg + "\n" + PatternSending(cl.Name)
				select {
				case cl.Outgoing <- outMsg:
				default:
				}
			}

		case <-s.quit:
			// server shutdown
			s.listener.Close()
			s.mu.Lock()
			for _, c := range s.clients {
				c.cancel()
				c.Conn.Close()
			}
			s.clients = make(map[string]*Client)
			s.mu.Unlock()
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
	// store in history
	s.mu.Lock()
	s.history = append(s.history, msg)
	s.mu.Unlock()

	fmt.Println(msg) // log to server console

	clients := s.snapshotClients()
	for _, client := range clients {
		if client == sender {
			continue
		}
		outMsg := "\n" + msg + "\n" + PatternSending(client.Name)
		select {
		case client.Outgoing <- outMsg:
		default:
		}
	}
}

func (s *Server) handleConn(conn net.Conn) {
	// simple max connection check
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

		if name == "" {
			conn.Write([]byte("invalid name\n"))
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
			conn.Write([]byte("name already taken\n"))
			continue
		}

		ctx, cancel := context.WithCancel(context.Background())
		client = &Client{
			Conn:     conn,
			Name:     name,
			Outgoing: make(chan string, 16),
			ctx:      ctx,
			cancel:   cancel,
		}

		s.join <- client
		break
	}

	// writer goroutine
	go func(c *Client) {
		w := bufio.NewWriter(c.Conn)
		for {
			select {
			case <-c.ctx.Done():
				return
			case msg := <-c.Outgoing:
				if _, err := w.WriteString(msg); err != nil {
					return
				}
				if err := w.Flush(); err != nil {
					return
				}
			}
		}
	}(client)

	// reader loop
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

		msg := fmt.Sprintf("[%s][%s]: %s",
			time.Now().Format("2006-01-02 15:04:05"),
			client.Name,
			text,
		)
		s.broadcastMessage(msg, client)
		client.Outgoing <- PatternSending(client.Name)
	}

	// tell server this client is gone
	s.leave <- client
}

func PatternSending(clientName string) string {
	return fmt.Sprintf("[%s][%s]: ",
		time.Now().Format("2006-01-02 15:04:05"),
		clientName,
	)
}
