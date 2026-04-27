package server

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/streamdp/simple-queue/pkg/queue"
)

type Server struct {
	srv *http.Server
	l   *log.Logger

	queue *queue.Queue
}

func NewServer(l *log.Logger, port int, queue *queue.Queue) *Server {
	return &Server{
		srv: &http.Server{
			Addr:              net.JoinHostPort("", strconv.Itoa(port)),
			ReadHeaderTimeout: 5 * time.Second,
		},
		l:     l,
		queue: queue,
	}
}

func (s *Server) Run() {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", s.dequeue())
	mux.HandleFunc("PUT /", s.enqueue())

	s.srv.Handler = mux

	s.l.Printf("HTTP server listening at %s", s.srv.Addr)
	s.l.Fatal(s.srv.ListenAndServe())
}

func (s *Server) Close(ctx context.Context) error {
	if err := s.srv.Shutdown(ctx); err != nil {
		return fmt.Errorf("failed to close server: %w", err)
	}

	return nil
}

func (s *Server) dequeue() func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		var timeout int
		if timeoutStr := r.URL.Query().Get("timeout"); len(timeoutStr) > 0 {
			timeout, _ = strconv.Atoi(timeoutStr)
		}

		v := strings.Trim(r.URL.Path, "/")
		if len(v) == 0 {
			_ = writeResponse(w, http.StatusBadRequest, "")

			return
		}

		var (
			value string
			ok    bool
		)

		if timeout == 0 {
			value, ok = s.queue.Dequeue(v)
		} else {
			ctx, cancel := context.WithTimeout(r.Context(), time.Duration(timeout)*time.Second)
			defer cancel()

			value, ok = s.queue.DequeueCtx(ctx, v)
		}
		if !ok {
			_ = writeResponse(w, http.StatusNotFound, "")

			return
		}

		if err := writeResponse(w, http.StatusOK, value); err != nil {
			s.l.Println(err)
		}
	}
}

func (s *Server) enqueue() func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		key := strings.Trim(r.URL.Path, "/")
		if len(key) == 0 {
			_ = writeResponse(w, http.StatusBadRequest, "")

			return
		}

		value := r.URL.Query().Get("v")
		if len(value) == 0 {
			_ = writeResponse(w, http.StatusBadRequest, "")

			return
		}

		s.queue.Enqueue(key, value)

		_ = writeResponse(w, http.StatusOK, "")
	}
}

func writeResponse(w http.ResponseWriter, status int, response string) error {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)

	if response == "" {
		return nil
	}

	if _, err := w.Write([]byte(response)); err != nil {
		return fmt.Errorf("failed to write response: %w", err)
	}

	return nil
}
