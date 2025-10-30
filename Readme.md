# NATSvsRedis

Tool to test memory usage by subject/channel on NATS compared to Redis.

## Usage

You must be running a local NATS server or Redis server for these tests to work.

```shell
go run main.go -count 1000 -test nats-sync
go run main.go -count 1000 -test nats-async
go run main.go -count 1000 -test redis
```

## Expected Output

```shell
Creating 1000 subscription subjects
---The following memory usage is prior to any subscriptions---
Alloc = 0 MiB   TotalAlloc = 0 MiB      Sys = 8 MiB     NumGC = 0
All NATS Sync subscriptions have started
Alloc = 502 MiB TotalAlloc = 502 MiB    Sys = 523 MiB   NumGC = 2
^C Running the numbers...
Average Memory per Subscription: 0.515

Creating 1000 subscription subjects
---The following memory usage is prior to any subscriptions---
Alloc = 0 MiB   TotalAlloc = 0 MiB      Sys = 8 MiB     NumGC = 0
All NATS Async subscriptions have started
Alloc = 2 MiB   TotalAlloc = 3 MiB      Sys = 21 MiB    NumGC = 1
^C Running the numbers...
Average Memory per Subscription: 0.013

Creating 1000 subscription subjects
---The following memory usage is prior to any subscriptions---
Alloc = 0 MiB   TotalAlloc = 0 MiB      Sys = 8 MiB     NumGC = 0
All Redis subscriptions have started
Alloc = 2 MiB   TotalAlloc = 7 MiB      Sys = 17 MiB    NumGC = 3
^C Running the numbers...
Average Memory per Subscription: 0.009
```
