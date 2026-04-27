package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/streamdp/simple-queue/pkg/queue"
	"github.com/streamdp/simple-queue/pkg/server"
)

const httpServerDefaultPort = 8080

func main() {
	var (
		httpPort int
		showHelp bool
	)

	flag.BoolVar(&showHelp, "h", false, "display help")
	flag.IntVar(&httpPort, "http-port", httpServerDefaultPort, "http server port")
	flag.Parse()

	if showHelp {
		fmt.Printf("simple-queue is a test assignment task for the Go Developer position\n\n")
		flag.Usage()
		os.Exit(0)
	}

	l := log.New(os.Stderr, "SIMPLE-QUEUE: ", log.LstdFlags)

	if err := run(httpPort, l); err != nil {
		l.Fatal(err)
	}
}

func run(port int, l *log.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	q := queue.NewQueue()
	defer q.Close()

	srv := server.NewServer(l, port, q)
	defer func(srv *server.Server) {
		ctxTimeout, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()

		if err := srv.Close(ctxTimeout); err != nil {
			l.Println(err)
		}
	}(srv)

	go srv.Run()

	<-ctx.Done()

	return nil
}
