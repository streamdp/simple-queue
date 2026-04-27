package queue

import (
	"context"
	"sync"
)

const defaultQueueLength = 100

type Queue struct {
	q  map[string]chan string
	mu *sync.Mutex
}

func NewQueue() *Queue {
	return &Queue{
		q:  make(map[string]chan string),
		mu: new(sync.Mutex),
	}
}

func (q *Queue) Enqueue(key string, val string) {
	q.queue(key) <- val
}

func (q *Queue) Dequeue(key string) (string, bool) {
	queue := q.queue(key)

	select {
	case v := <-queue:
		return v, true
	default:
		return "", false
	}
}

func (q *Queue) DequeueCtx(ctx context.Context, key string) (string, bool) {
	queue := q.queue(key)

	select {
	case <-ctx.Done():
		return "", false
	case v := <-queue:
		return v, true
	}
}

func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()

	for _, v := range q.q {
		close(v)
	}
}

func (q *Queue) queue(key string) chan string {
	q.mu.Lock()
	defer q.mu.Unlock()

	if _, ok := q.q[key]; !ok {
		q.q[key] = make(chan string, defaultQueueLength)
	}

	return q.q[key]
}
