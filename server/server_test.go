package server

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"testing"

	"bitcask-kv/store"
)

func TestTCPProtocol(t *testing.T) {
	st, err := store.Open(t.TempDir(), store.DefaultOptions)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	srv := New(st)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ctx)

	conn, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)
	send := func(cmd string) string {
		fmt.Fprintln(conn, cmd)
		line, _ := r.ReadString('\n')
		return line[:len(line)-1]
	}

	cases := []struct{ in, want string }{
		{"PING", "PONG"},
		{"SET city new delhi", "OK"},
		{"GET city", "$new delhi"},
		{"DEL city", "OK"},
		{"GET city", "(nil)"},
		{"FLY away", "ERR unknown command or wrong number of arguments"},
	}
	for _, c := range cases {
		if got := send(c.in); got != c.want {
			t.Errorf("%q: got %q want %q", c.in, got, c.want)
		}
	}
}
