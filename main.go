package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
)

var (
	initialMem  uint64
	memTracker  []uint64
	sentCounter int
)

func subNatsSync(ctx context.Context, nc *nats.Conn, s string) {
	sub, err := nc.SubscribeSync(s)
	if err != nil {
		fmt.Printf("nc.SubscribeSync(): %e\n", err)
		return
	}
	for {
		_, err := sub.NextMsgWithContext(ctx)
		if err != nil {
			if !strings.Contains(err.Error(), "context canceled") {
				fmt.Printf("sub.NextMsgWithContext(): %e\n", err)
			}
			return
		}
	}
}

func subNatsAsync(ctx context.Context, nc *nats.Conn, s string) {
	sub, err := nc.Subscribe(s, func(msg *nats.Msg) {})
	if err != nil {
		fmt.Printf("nc.Subscribe(): %e\n", err)
		return
	}
	defer sub.Unsubscribe()
	<-ctx.Done()
}

func subRedis(ctx context.Context, pubsub *redis.PubSub, s string) {
	if err := pubsub.Subscribe(ctx, s); err != nil {
		fmt.Printf("pubsub.Subscribe(): %e\n", err)
		return
	}
}

func printUsage() {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	if initialMem == 0 {
		initialMem = m.Sys / 1024 / 1024
	} else {
		memTracker = append(memTracker, m.Sys/1024/1024)
	}

	fmt.Printf("Alloc = %v MiB", m.Alloc/1024/1024)
	fmt.Printf("\tTotalAlloc = %v MiB", m.TotalAlloc/1024/1024)
	fmt.Printf("\tSys = %v MiB", m.Sys/1024/1024)
	fmt.Printf("\tNumGC = %v\n", m.NumGC)
}

func main() {
	numSubs := flag.Int("count", 1000, "How many random subscriptions to create")
	testSuite := flag.String("test", "", "Which product to test, [nats-async, nats-sync, redis]")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	fmt.Println("Creating", *numSubs, "subscription subjects")
	subjects := make([]string, *numSubs)
	for i := range *numSubs {
		subjects[i] = uuid.New().String()
	}

	// Print memory usage once every 5 seconds
	go func() {
		for {
			time.Sleep(5 * time.Second)
			printUsage()
		}
	}()

	switch *testSuite {
	case "nats-sync":
		nc, err := nats.Connect(nats.DefaultURL)
		if err != nil {
			fmt.Printf("nats.Connect(): %e", err)
			os.Exit(1)
		}
		defer nc.Close()

		fmt.Println("---The following memory usage is prior to any subscriptions---")
		printUsage()

		for _, s := range subjects {
			go subNatsSync(ctx, nc, s)
		}
		fmt.Println("All NATS Sync subscriptions have started")

		// Send some test messages
		for _, s := range subjects {
			go func(s string) {
				for {
					waitTime := rand.Intn(5000-20+1) + 20
					time.Sleep(time.Millisecond * time.Duration(waitTime))
					err := nc.Publish(s, []byte("this is a test"))
					if err != nil {
						if strings.Contains(err.Error(), "context canceled") {
							return
						}
						fmt.Println("error publishing test:", s, "err:", err)
					}
				}
			}(s)
		}
	case "nats-async":
		nc, err := nats.Connect(nats.DefaultURL)
		if err != nil {
			fmt.Printf("nats.Connect(): %e", err)
			os.Exit(1)
		}
		defer nc.Close()

		fmt.Println("---The following memory usage is prior to any subscriptions---")
		printUsage()

		for _, s := range subjects {
			go subNatsAsync(ctx, nc, s)
		}
		fmt.Println("All NATS Async subscriptions have started")

		// Send some test messages
		for _, s := range subjects {
			go func(s string) {
				for {
					waitTime := rand.Intn(5000-20+1) + 20
					time.Sleep(time.Millisecond * time.Duration(waitTime))
					err := nc.Publish(s, []byte("this is a test"))
					if err != nil {
						if strings.Contains(err.Error(), "context canceled") {
							return
						}
						fmt.Println("error publishing test:", s, "err:", err)
					}
				}
			}(s)
		}
	case "redis":
		var redisdb *redis.Client
		redisdb = redis.NewClient(&redis.Options{
			Addr: "localhost:6379",
		})

		cmd := redisdb.Ping(ctx)
		if err := cmd.Err(); err != nil {
			fmt.Printf("Error connecting to redis: %e", err)
			os.Exit(0)
		}

		fmt.Println("---The following memory usage is prior to any subscriptions---")
		printUsage()

		pubsub := redisdb.Subscribe(ctx)
		defer pubsub.Close()
		for _, s := range subjects {
			go subRedis(ctx, pubsub, s)
		}

		ch := pubsub.Channel()
		go func() {
			for _ = range ch {
				continue
			}
		}()

		fmt.Println("All Redis subscriptions have started")

		// Send some test messages
		for _, s := range subjects {
			go func(s string) {
				for {
					waitTime := rand.Intn(5000-20+1) + 20
					time.Sleep(time.Millisecond * time.Duration(waitTime))
					_, err := redisdb.Publish(ctx, s, "this is a test").Result()
					if err != nil {
						if strings.Contains(err.Error(), "context canceled") {
							return
						}
						fmt.Println("error publishing test:", s, "err:", err)
					}
				}
			}(s)
		}

	default:
		fmt.Println("No test suite selected")
		stop()
	}

	<-ctx.Done()
	fmt.Println("Running the numbers...")
	var totalCounted uint64
	for _, c := range memTracker {
		totalCounted += (c - initialMem)
	}
	avgMem := float64(totalCounted) / float64(len(memTracker))
	fmt.Printf("Average Memory per Subscription: %v\n", avgMem/float64(*numSubs))
}
