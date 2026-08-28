package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sangiya/distributed-lock-service/internal/lock"
)

func main() {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	rc := redis.NewClient(&redis.Options{Addr: addr})
	c := lock.NewClient(rc)

	const workers = 5
	var wg sync.WaitGroup
	for i := 1; i <= workers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			l, err := c.TryAcquire(ctx, "critical-section", 2*time.Second, 50*time.Millisecond)
			if err != nil {
				log.Printf("worker %d: failed to acquire lock: %v", id, err)
				return
			}
			fmt.Printf("worker %d: acquired lock\n", id)
			time.Sleep(200 * time.Millisecond) // simulate critical section
			if err := l.Release(ctx); err != nil {
				log.Printf("worker %d: release error: %v", id, err)
				return
			}
			fmt.Printf("worker %d: released lock\n", id)
		}(i)
	}
	wg.Wait()
}
