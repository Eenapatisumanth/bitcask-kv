// Package server exposes a Store over TCP with a small Redis-like text protocol.
//
//	SET key value   -> OK
//	GET key         -> $value  | (nil)
//	DEL key         -> OK
//	KEYS            -> one key per line, then END
//	STATS           -> keys=.. files=.. disk=.. live=..
//	COMPACT         -> OK
//	PING            -> PONG
package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"

	"bitcask-kv/store"
)

type Server struct {
	store *store.Store
	ln    net.Listener
	wg    sync.WaitGroup
}

func New(s *store.Store) *Server { return &Server{store: s} }

// ListenAndServe binds addr and serves until ctx is cancelled.
func (srv *Server) ListenAndServe(ctx context.Context, addr string) error {
	if err := srv.Listen(addr); err != nil {
		return err
	}
	return srv.Serve(ctx)
}

// Listen binds the TCP address without accepting connections yet.
func (srv *Server) Listen(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv.ln = ln
	return nil
}

// Serve accepts connections until ctx is cancelled, then waits for in-flight
// connections to finish (graceful shutdown).
func (srv *Server) Serve(ctx context.Context) error {
	ln := srv.ln
	go func() {
		<-ctx.Done()
		ln.Close()
	}()
	log.Printf("listening on %s", ln.Addr())
	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				srv.wg.Wait()
				return nil
			}
			return err
		}
		srv.wg.Add(1)
		go func() {
			defer srv.wg.Done()
			srv.handle(conn)
		}()
	}
}

// Addr returns the bound address (useful when listening on port 0 in tests).
func (srv *Server) Addr() net.Addr { return srv.ln.Addr() }

func (srv *Server) handle(conn net.Conn) {
	defer conn.Close()
	r := bufio.NewScanner(conn)
	w := bufio.NewWriter(conn)
	for r.Scan() {
		fmt.Fprintln(w, srv.Execute(r.Text()))
		w.Flush()
	}
}

// Execute runs one command line and returns the response text.
func (srv *Server) Execute(line string) string {
	parts := strings.SplitN(strings.TrimSpace(line), " ", 3)
	cmd := strings.ToUpper(parts[0])
	switch {
	case cmd == "PING":
		return "PONG"
	case cmd == "SET" && len(parts) == 3:
		if err := srv.store.Put(parts[1], []byte(parts[2])); err != nil {
			return "ERR " + err.Error()
		}
		return "OK"
	case cmd == "GET" && len(parts) == 2:
		v, err := srv.store.Get(parts[1])
		if errors.Is(err, store.ErrNotFound) {
			return "(nil)"
		} else if err != nil {
			return "ERR " + err.Error()
		}
		return "$" + string(v)
	case cmd == "DEL" && len(parts) == 2:
		if err := srv.store.Delete(parts[1]); err != nil {
			return "ERR " + err.Error()
		}
		return "OK"
	case cmd == "KEYS":
		return strings.Join(append(srv.store.Keys(), "END"), "\n")
	case cmd == "STATS":
		st := srv.store.Stats()
		return fmt.Sprintf("keys=%d files=%d disk=%d live=%d", st.Keys, st.DataFiles, st.DiskBytes, st.LiveBytes)
	case cmd == "COMPACT":
		if err := srv.store.Compact(); err != nil {
			return "ERR " + err.Error()
		}
		return "OK"
	default:
		return "ERR unknown command or wrong number of arguments"
	}
}
