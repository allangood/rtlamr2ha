package rtltcptest

import (
	"context"
	"io"
	"net"
	"sync"
)

// After says what the server does once Samples have been sent.
type After int

const (
	// Close the connection.
	Close After = iota
	// Stall keeps the connection open but sends nothing more.
	Stall
	// Loop sends Samples again, forever.
	Loop
)

// Server is a fake rtl_tcp server. It serves one client at a time. Set the
// exported fields before Start.
type Server struct {
	Header  Header // zero value: valid magic, tuner 5 (R820T), 29 gains
	Samples []byte // streamed right after the header
	Then    After

	ln       net.Listener
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	commands []Command
	closed   bool
	cmdCond  *sync.Cond
}

// Start listens on addr ("127.0.0.1:0" for a free port) and serves clients.
func (s *Server) Start(addr string) error {
	if s.Header == (Header{}) {
		s.Header = Header{Magic: Magic, Tuner: 5, GainCount: 29}
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", addr)
	if err != nil {
		return err
	}
	s.ln = ln
	s.conns = make(map[net.Conn]struct{})
	s.cmdCond = sync.NewCond(&s.mu)
	s.wg.Add(1)
	go s.serve()
	return nil
}

// Addr returns the listening address.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Close stops the server and disconnects any client.
func (s *Server) Close() error {
	s.mu.Lock()
	s.closed = true
	for c := range s.conns {
		_ = c.Close()
	}
	s.cmdCond.Broadcast()
	s.mu.Unlock()
	err := s.ln.Close()
	s.wg.Wait()
	return err
}

// Commands returns the commands received so far, from all clients.
func (s *Server) Commands() []Command {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Command(nil), s.commands...)
}

// WaitCommands blocks until at least n commands were received or the server
// is closed, and returns them.
func (s *Server) WaitCommands(n int) []Command {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.commands) < n && !s.closed {
		s.cmdCond.Wait()
	}
	return append([]Command(nil), s.commands...)
}

func (s *Server) serve() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		s.handle(conn)

		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
	}
}

func (s *Server) handle(conn net.Conn) {
	defer conn.Close()

	cmdDone := make(chan struct{})
	go func() {
		defer close(cmdDone)
		var b [CommandSize]byte
		for {
			if _, err := io.ReadFull(conn, b[:]); err != nil {
				return
			}
			s.mu.Lock()
			s.commands = append(s.commands, DecodeCommand(b))
			s.cmdCond.Broadcast()
			s.mu.Unlock()
		}
	}()

	if _, err := conn.Write(s.Header.Encode()); err != nil {
		return
	}
	for {
		if len(s.Samples) > 0 {
			if _, err := conn.Write(s.Samples); err != nil {
				return
			}
		}
		if s.Then != Loop || len(s.Samples) == 0 {
			break
		}
	}

	switch s.Then {
	case Stall:
		<-cmdDone // until the client or Close disconnects
	default:
		// Half-close so buffered samples still reach the client.
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
		<-cmdDone
	}
}
