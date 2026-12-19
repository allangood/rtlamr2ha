package rtltcptest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"reflect"
	"testing"
	"time"
)

func start(t *testing.T, s *Server) net.Conn {
	t.Helper()
	if err := s.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })

	var d net.Dialer
	conn, err := d.DialContext(context.Background(), "tcp", s.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	return conn
}

func TestServerSendsHeaderSamplesThenCloses(t *testing.T) {
	samples := []byte{1, 2, 3, 4, 5, 6}
	conn := start(t, &Server{Samples: samples, Then: Close})

	h, err := ReadHeader(conn)
	if err != nil {
		t.Fatal(err)
	}
	if h.Tuner != 5 || h.GainCount != 29 {
		t.Errorf("default header = %+v", h)
	}
	got, err := io.ReadAll(conn) // ends when the server half-closes
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, samples) {
		t.Fatalf("samples = %v, want %v", got, samples)
	}
}

func TestServerLoopsSamples(t *testing.T) {
	conn := start(t, &Server{Samples: []byte{7, 8}, Then: Loop})
	if _, err := ReadHeader(conn); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 7)
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatal(err)
	}
	if want := []byte{7, 8, 7, 8, 7, 8, 7}; !bytes.Equal(got, want) {
		t.Fatalf("stream = %v, want %v", got, want)
	}
}

func TestServerStallKeepsConnectionOpen(t *testing.T) {
	conn := start(t, &Server{Samples: []byte{1, 2}, Then: Stall})
	if _, err := ReadHeader(conn); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 2)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatal(err)
	}

	_ = conn.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	_, err := conn.Read(buf)
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("read after samples: %v, want a timeout (connection still open)", err)
	}
}

func TestServerRecordsCommands(t *testing.T) {
	s := &Server{Then: Stall}
	conn := start(t, s)
	if _, err := ReadHeader(conn); err != nil {
		t.Fatal(err)
	}

	want := []Command{
		{ID: CmdCenterFreq, Param: 912600155},
		{ID: CmdSampleRate, Param: 2359296},
		{ID: CmdTunerGainMode, Param: 0},
	}
	for _, c := range want {
		if _, err := conn.Write(c.Encode()); err != nil {
			t.Fatal(err)
		}
	}
	if got := s.WaitCommands(len(want)); !reflect.DeepEqual(got, want) {
		t.Fatalf("commands = %+v, want %+v", got, want)
	}
}

func TestReadHeaderRejectsOtherServers(t *testing.T) {
	if _, err := ReadHeader(bytes.NewReader([]byte("HTTP/1.1 400"))); err == nil {
		t.Fatal("non-rtl_tcp header accepted")
	}
}

func TestCloseDisconnectsStalledClient(t *testing.T) {
	s := &Server{Then: Stall}
	conn := start(t, s)
	if _, err := ReadHeader(conn); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(conn); err != nil {
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			t.Fatal("client still connected after Close")
		}
	}
}
