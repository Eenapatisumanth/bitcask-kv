// Command kv is a CLI and TCP server for the bitcask-kv store.
//
//	kv -dir ./data set name ada
//	kv -dir ./data get name
//	kv -dir ./data serve -addr :6380
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"bitcask-kv/server"
	"bitcask-kv/store"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: kv [-dir DIR] <command> [args]

commands:
  set KEY VALUE     store a value
  get KEY           print a value
  del KEY           delete a key
  keys              list all keys
  stats             show disk usage
  compact           reclaim space from old records
  serve [-addr A]   run the TCP server (default :6380)`)
	os.Exit(2)
}

func main() {
	dir := flag.String("dir", "./kvdata", "data directory")
	flag.Usage = usage
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
	}

	s, err := store.Open(*dir, store.DefaultOptions)
	if err != nil {
		fmt.Fprintln(os.Stderr, "open:", err)
		os.Exit(1)
	}
	defer s.Close()

	switch args[0] {
	case "set":
		need(args, 3)
		check(s.Put(args[1], []byte(args[2])))
	case "get":
		need(args, 2)
		v, err := s.Get(args[1])
		if errors.Is(err, store.ErrNotFound) {
			fmt.Fprintln(os.Stderr, "(not found)")
			os.Exit(1)
		}
		check(err)
		fmt.Println(string(v))
	case "del":
		need(args, 2)
		check(s.Delete(args[1]))
	case "keys":
		for _, k := range s.Keys() {
			fmt.Println(k)
		}
	case "stats":
		st := s.Stats()
		fmt.Printf("keys: %d\nfiles: %d\ndisk bytes: %d\nlive bytes: %d\n", st.Keys, st.DataFiles, st.DiskBytes, st.LiveBytes)
	case "compact":
		check(s.Compact())
	case "serve":
		fs := flag.NewFlagSet("serve", flag.ExitOnError)
		addr := fs.String("addr", ":6380", "listen address")
		fs.Parse(args[1:])
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		check(server.New(s).ListenAndServe(ctx, *addr))
	default:
		usage()
	}
}

func need(args []string, n int) {
	if len(args) != n {
		usage()
	}
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
