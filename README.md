# 🗄️ Mini Redis

A Redis-compatible, distributed key-value store built from scratch in Java.
Speaks the real **Redis Serialization Protocol (RESP)** — so `redis-cli` and any Redis client library work out of the box.

**Features**: 30+ implemented commands, full Redis protocol, persistence, replication, clustering.
**Documentation**: Complete Redis 7.0 command reference with implementation status.

```
redis-cli -p 6379 SET hello world
redis-cli -p 6379 GET hello
→ "world"
```

---

## Features

| Feature                            | Details                                                                                    |
| ---------------------------------- | ------------------------------------------------------------------------------------------ |
| **TCP Server**                     | Netty 4.1 NIO, boss/worker thread groups,`TCP_NODELAY`                                     |
| **RESP Protocol**                  | Full encoder + decoder — array & inline format                                             |
| **30+ Commands**                   | String operations, key management, TTL, server commands. Full Redis command set documented |
| **In-Memory Store**                | `ConcurrentHashMap` — O(1) reads, thread-safe                                              |
| **TTL / Expiry**                   | Per-key expiry with lazy deletion + periodic background sweep                              |
| **LRU Eviction**                   | `LinkedHashMap(accessOrder)` evicts LRU key when `maxKeys` is exceeded                     |
| **WAL Persistence**                | Append-only write-ahead log (`FileChannel` + `DSYNC`), replayed on startup                 |
| **Replication** _(stretch)_        | Primary fan-out with backlog; replica client with `PSYNC` + exponential backoff            |
| **Consistent Hashing** _(stretch)_ | MD5 + 150 virtual nodes per physical node, O(log N) routing                                |

---

## Architecture

```
redis-cli / Jedis
      │ TCP (RESP)
      ▼
┌─────────────────────────────────────────┐
│            Netty TCP Server             │
│  ┌────────────┐    ┌────────────────┐   │
│  │ RespDecoder│───▶│ CommandHandler │   │
│  └────────────┘    └───────┬────────┘   │
│  ┌────────────┐            │            │
│  │ RespEncoder│◀──────────┘             │
│  └────────────┘                         │
│              CommandExecutor            │
│            ┌──────┴──────┐              │
│      InMemoryStore    WALWriter         │
│    ┌───────┴────────┐    │              │
│    │ ConcurrentMap  │    ▼              │
│    │ LRU Eviction   │  wal.log          │
│    │ TTL Sweep      │                   │
│    └────────────────┘                   │
└─────────────────────────────────────────┘
         ▲ startup
   WALRecover (replays log into store)

── Stretch Goals ──────────────────────────
ReplicationManager   → fan-out to replicas
ConsistentHashRing   → 150 vnodes/node
ClusterRouter        → O(log N) key routing
```

---

## Quick Start

### Prerequisites

- Java 17+
- Maven 3.8+
- (Optional) `redis-cli` for manual testing

### Build

```bash
git clone <repo-url>
cd redis-mini
mvn package -DskipTests
```

### Run

```bash
# Default: port 6379, max 10,000 keys, WAL at ./wal.log
java -jar target/redis-mini-1.0.0-SNAPSHOT.jar

# Custom config: [port] [maxKeys] [walPath]
java -jar target/redis-mini-1.0.0-SNAPSHOT.jar 6380 50000 /var/lib/miniredis/wal.log
```

### Connect

```bash
# Using redis-cli (requires redis-cli installed)
redis-cli -p 6379

# Or using netcat (inline commands)
echo "PING" | nc localhost 6379
```

---

## Supported Commands

### String Operations

| Command    | Syntax                                     | Description                                | Status  |
| ---------- | ------------------------------------------ | ------------------------------------------ | ------- |
| `SET`      | `SET key value [EX sec] [PX ms] [NX] [XX]` | Set a key with optional TTL and conditions | ✅      |
| `GET`      | `GET key`                                  | Get value, or nil if missing/expired       | ✅      |
| `MSET`     | `MSET k1 v1 k2 v2 ...`                     | Set multiple keys atomically               | ✅      |
| `MGET`     | `MGET k1 k2 ...`                           | Get multiple values                        | ✅      |
| `SETNX`    | `SETNX key value`                          | Set only if key does not exist             | ✅      |
| `SETEX`    | `SETEX key seconds value`                  | Set with TTL in seconds                    | ✅      |
| `PSETEX`   | `PSETEX key milliseconds value`            | Set with TTL in milliseconds               | ✅      |
| `GETSET`   | `GETSET key value`                         | Set and return old value                   | ✅      |
| `APPEND`   | `APPEND key suffix`                        | Append to string, return new length        | ✅      |
| `STRLEN`   | `STRLEN key`                               | Return string length                       | ✅      |
| `GETRANGE` | `GETRANGE key start end`                   | Get substring by range                     | Planned |
| `SETRANGE` | `SETRANGE key offset value`                | Overwrite part of string                   | Planned |
| `GETDEL`   | `GETDEL key`                               | Get and delete key                         | Planned |

### Numeric Operations

| Command       | Syntax                  | Description              | Status  |
| ------------- | ----------------------- | ------------------------ | ------- |
| `INCR`        | `INCR key`              | Increment integer by 1   | ✅      |
| `INCRBY`      | `INCRBY key delta`      | Increment by delta       | ✅      |
| `INCRBYFLOAT` | `INCRBYFLOAT key delta` | Increment float by delta | Planned |
| `DECR`        | `DECR key`              | Decrement integer by 1   | ✅      |
| `DECRBY`      | `DECRBY key delta`      | Decrement by delta       | ✅      |

### List Operations

| Command   | Syntax                                                  | Description                      | Status                      |
| --------- | ------------------------------------------------------- | -------------------------------- | --------------------------- | -------------------------- | ------- |
| `LPUSH`   | `LPUSH key value [value ...]`                           | Prepend values to list           | Planned                     |
| `LPUSHX`  | `LPUSHX key value [value ...]`                          | Prepend if key exists            | Planned                     |
| `RPUSH`   | `RPUSH key value [value ...]`                           | Append values to list            | Planned                     |
| `RPUSHX`  | `RPUSHX key value [value ...]`                          | Append if key exists             | Planned                     |
| `LPOP`    | `LPOP key [count]`                                      | Remove and return first elements | Planned                     |
| `RPOP`    | `RPOP key [count]`                                      | Remove and return last elements  | Planned                     |
| `BLPOP`   | `BLPOP key [key ...] timeout`                           | Blocking left pop                | Planned                     |
| `BRPOP`   | `BRPOP key [key ...] timeout`                           | Blocking right pop               | Planned                     |
| `LLEN`    | `LLEN key`                                              | Get list length                  | Planned                     |
| `LINDEX`  | `LINDEX key index`                                      | Get element by index             | Planned                     |
| `LSET`    | `LSET key index value`                                  | Set element by index             | Planned                     |
| `LRANGE`  | `LRANGE key start stop`                                 | Get range of elements            | Planned                     |
| `LTRIM`   | `LTRIM key start stop`                                  | Trim list to range               | Planned                     |
| `LINSERT` | `LINSERT key BEFORE                                     | AFTER pivot value`               | Insert before/after element | Planned                    |
| `LREM`    | `LREM key count value`                                  | Remove elements by value         | Planned                     |
| `LPOS`    | `LPOS key value [RANK rank] [COUNT count] [MAXLEN len]` | Find element position            | Planned                     |
| `LMOVE`   | `LMOVE source destination LEFT                          | RIGHT LEFT                       | RIGHT`                      | Move element between lists | Planned |
| `BLMOVE`  | `BLMOVE source destination LEFT                         | RIGHT LEFT                       | RIGHT timeout`              | Blocking move              | Planned |

### Set Operations

| Command       | Syntax                                  | Description                      | Status  |
| ------------- | --------------------------------------- | -------------------------------- | ------- |
| `SADD`        | `SADD key member [member ...]`          | Add members to set               | Planned |
| `SREM`        | `SREM key member [member ...]`          | Remove members from set          | Planned |
| `SMEMBERS`    | `SMEMBERS key`                          | Get all members                  | Planned |
| `SISMEMBER`   | `SISMEMBER key member`                  | Check if member exists           | Planned |
| `SCARD`       | `SCARD key`                             | Get set size                     | Planned |
| `SPOP`        | `SPOP key [count]`                      | Remove and return random members | Planned |
| `SRANDMEMBER` | `SRANDMEMBER key [count]`               | Get random members               | Planned |
| `SMOVE`       | `SMOVE source destination member`       | Move member between sets         | Planned |
| `SDIFF`       | `SDIFF key [key ...]`                   | Set difference                   | Planned |
| `SINTER`      | `SINTER key [key ...]`                  | Set intersection                 | Planned |
| `SUNION`      | `SUNION key [key ...]`                  | Set union                        | Planned |
| `SDIFFSTORE`  | `SDIFFSTORE destination key [key ...]`  | Store set difference             | Planned |
| `SINTERSTORE` | `SINTERSTORE destination key [key ...]` | Store set intersection           | Planned |
| `SUNIONSTORE` | `SUNIONSTORE destination key [key ...]` | Store set union                  | Planned |

### Hash Operations

| Command        | Syntax                                           | Description                     | Status  |
| -------------- | ------------------------------------------------ | ------------------------------- | ------- |
| `HSET`         | `HSET key field value [field value ...]`         | Set hash fields                 | Planned |
| `HSETNX`       | `HSETNX key field value`                         | Set field if not exists         | Planned |
| `HGET`         | `HGET key field`                                 | Get hash field value            | Planned |
| `HMGET`        | `HMGET key field [field ...]`                    | Get multiple hash fields        | Planned |
| `HGETALL`      | `HGETALL key`                                    | Get all hash fields and values  | Planned |
| `HDEL`         | `HDEL key field [field ...]`                     | Delete hash fields              | Planned |
| `HLEN`         | `HLEN key`                                       | Get number of hash fields       | Planned |
| `HEXISTS`      | `HEXISTS key field`                              | Check if hash field exists      | Planned |
| `HKEYS`        | `HKEYS key`                                      | Get all hash field names        | Planned |
| `HVALS`        | `HVALS key`                                      | Get all hash field values       | Planned |
| `HINCRBY`      | `HINCRBY key field increment`                    | Increment hash field by integer | Planned |
| `HINCRBYFLOAT` | `HINCRBYFLOAT key field increment`               | Increment hash field by float   | Planned |
| `HSCAN`        | `HSCAN key cursor [MATCH pattern] [COUNT count]` | Incrementally iterate hash      | Planned |

### Sorted Set Operations

| Command            | Syntax                                           | Description                                      | Status                  |
| ------------------ | ------------------------------------------------ | ------------------------------------------------ | ----------------------- | ------- |
| `ZADD`             | `ZADD key [NX                                    | XX] [CH] [INCR] score member [score member ...]` | Add members with scores | Planned |
| `ZREM`             | `ZREM key member [member ...]`                   | Remove members                                   | Planned                 |
| `ZCARD`            | `ZCARD key`                                      | Get sorted set size                              | Planned                 |
| `ZCOUNT`           | `ZCOUNT key min max`                             | Count members in score range                     | Planned                 |
| `ZRANGE`           | `ZRANGE key start stop [WITHSCORES]`             | Get range by index                               | Planned                 |
| `ZREVRANGE`        | `ZREVRANGE key start stop [WITHSCORES]`          | Get reverse range by index                       | Planned                 |
| `ZRANGEBYSCORE`    | `ZRANGEBYSCORE key min max`                      | Get range by score                               | Planned                 |
| `ZREVRANGEBYSCORE` | `ZREVRANGEBYSCORE key max min`                   | Get reverse range by score                       | Planned                 |
| `ZRANK`            | `ZRANK key member`                               | Get member rank                                  | Planned                 |
| `ZREVRANK`         | `ZREVRANK key member`                            | Get member reverse rank                          | Planned                 |
| `ZSCORE`           | `ZSCORE key member`                              | Get member score                                 | Planned                 |
| `ZINCRBY`          | `ZINCRBY key increment member`                   | Increment member score                           | Planned                 |
| `ZSCAN`            | `ZSCAN key cursor [MATCH pattern] [COUNT count]` | Incrementally iterate sorted set                 | Planned                 |
| `ZPOPMIN`          | `ZPOPMIN key [count]`                            | Remove and return lowest scoring members         | Planned                 |
| `ZPOPMAX`          | `ZPOPMAX key [count]`                            | Remove and return highest scoring members        | Planned                 |
| `BZPOPMIN`         | `BZPOPMIN key [key ...] timeout`                 | Blocking pop lowest scoring members              | Planned                 |
| `BZPOPMAX`         | `BZPOPMAX key [key ...] timeout`                 | Blocking pop highest scoring members             | Planned                 |

### Key Management

| Command     | Syntax                                                         | Description                            | Status        |
| ----------- | -------------------------------------------------------------- | -------------------------------------- | ------------- | ------- |
| `DEL`       | `DEL key [key ...]`                                            | Delete one or more keys                | ✅            |
| `EXISTS`    | `EXISTS key [key ...]`                                         | Count how many keys exist              | ✅            |
| `RENAME`    | `RENAME src dst`                                               | Rename a key                           | ✅            |
| `RENAMENX`  | `RENAMENX src dst`                                             | Rename if destination doesn't exist    | Planned       |
| `TYPE`      | `TYPE key`                                                     | Returns data type or `none`            | ✅            |
| `KEYS`      | `KEYS pattern`                                                 | Glob pattern match (`*`, `?`, `[abc]`) | ✅            |
| `SCAN`      | `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]`        | Incrementally iterate keys             | Planned       |
| `RANDOMKEY` | `RANDOMKEY`                                                    | Return random key                      | Planned       |
| `SORT`      | `SORT key [BY pattern] [LIMIT offset count] [GET pattern] [ASC | DESC] [ALPHA] [STORE destination]`     | Sort elements | Planned |

### TTL / Expiry

| Command     | Syntax                     | Description                                             | Status  |
| ----------- | -------------------------- | ------------------------------------------------------- | ------- |
| `EXPIRE`    | `EXPIRE key seconds`       | Set TTL in seconds                                      | ✅      |
| `PEXPIRE`   | `PEXPIRE key millis`       | Set TTL in milliseconds                                 | ✅      |
| `EXPIREAT`  | `EXPIREAT key unix-ts`     | Set expiry as Unix timestamp                            | ✅      |
| `PEXPIREAT` | `PEXPIREAT key unix-ts-ms` | Set expiry as Unix timestamp in milliseconds            | Planned |
| `PERSIST`   | `PERSIST key`              | Remove expiry, make key permanent                       | ✅      |
| `TTL`       | `TTL key`                  | Remaining TTL in seconds (-1 = no expiry, -2 = missing) | ✅      |
| `PTTL`      | `PTTL key`                 | Remaining TTL in milliseconds                           | ✅      |

### Connection

| Command  | Syntax          | Description                           | Status  |
| -------- | --------------- | ------------------------------------- | ------- |
| `PING`   | `PING [msg]`    | Health check                          | ✅      |
| `ECHO`   | `ECHO msg`      | Echo back a message                   | ✅      |
| `QUIT`   | `QUIT`          | Close connection                      | Planned |
| `AUTH`   | `AUTH password` | Authenticate with password            | Planned |
| `SELECT` | `SELECT index`  | Select database (only DB 0 supported) | ✅      |

### Server

| Command    | Syntax                     | Description                         | Status  |
| ---------- | -------------------------- | ----------------------------------- | ------- |
| `FLUSHALL` | `FLUSHALL [ASYNC]`         | Delete all keys in all databases    | ✅      |
| `FLUSHDB`  | `FLUSHDB [ASYNC]`          | Delete all keys in current database | ✅      |
| `DBSIZE`   | `DBSIZE`                   | Number of keys in current database  | ✅      |
| `INFO`     | `INFO [section]`           | Server information                  | ✅      |
| `COMMAND`  | `COMMAND`                  | List available commands             | ✅      |
| `TIME`     | `TIME`                     | Current server time                 | Planned |
| `CLIENT`   | `CLIENT subcommand [args]` | Client connection management        | Planned |

### Transactions

| Command   | Syntax                | Description            | Status  |
| --------- | --------------------- | ---------------------- | ------- |
| `MULTI`   | `MULTI`               | Start transaction      | Planned |
| `EXEC`    | `EXEC`                | Execute transaction    | Planned |
| `DISCARD` | `DISCARD`             | Discard transaction    | Planned |
| `WATCH`   | `WATCH key [key ...]` | Watch keys for changes | Planned |
| `UNWATCH` | `UNWATCH`             | Unwatch all keys       | Planned |

### Pub/Sub

| Command        | Syntax                             | Description               | Status  |
| -------------- | ---------------------------------- | ------------------------- | ------- |
| `PUBLISH`      | `PUBLISH channel message`          | Send message to channel   | Planned |
| `SUBSCRIBE`    | `SUBSCRIBE channel [channel ...]`  | Subscribe to channels     | Planned |
| `UNSUBSCRIBE`  | `UNSUBSCRIBE [channel ...]`        | Unsubscribe from channels | Planned |
| `PSUBSCRIBE`   | `PSUBSCRIBE pattern [pattern ...]` | Subscribe to patterns     | Planned |
| `PUNSUBSCRIBE` | `PUNSUBSCRIBE [pattern ...]`       | Unsubscribe from patterns | Planned |
| `PUBSUB`       | `PUBSUB subcommand [argument]`     | Inspect pub/sub state     | Planned |

### Scripting

| Command   | Syntax                                             | Description           | Status  |
| --------- | -------------------------------------------------- | --------------------- | ------- |
| `EVAL`    | `EVAL script numkeys key [key ...] arg [arg ...]`  | Execute Lua script    | Planned |
| `EVALSHA` | `EVALSHA sha1 numkeys key [key ...] arg [arg ...]` | Execute cached script | Planned |
| `SCRIPT`  | `SCRIPT subcommand [argument]`                     | Script management     | Planned |

### Replication

| Command     | Syntax                       | Description                             | Status  |
| ----------- | ---------------------------- | --------------------------------------- | ------- |
| `REPLCONF`  | `REPLCONF option value`      | Configure replication                   | ✅      |
| `PSYNC`     | `PSYNC replicationid offset` | Partial synchronization                 | ✅      |
| `SYNC`      | `SYNC`                       | Full synchronization                    | Planned |
| `SLAVEOF`   | `SLAVEOF host port`          | Make server a replica of another server | Planned |
| `REPLICAOF` | `REPLICAOF host port`        | Make server a replica of another server | Planned |

### Cluster

| Command   | Syntax                      | Description        | Status  |
| --------- | --------------------------- | ------------------ | ------- |
| `CLUSTER` | `CLUSTER subcommand [args]` | Cluster management | Planned |

### Bit Operations

| Command    | Syntax                                                                                                | Description                  | Status  |
| ---------- | ----------------------------------------------------------------------------------------------------- | ---------------------------- | ------- | ------------------- | ------- |
| `SETBIT`   | `SETBIT key offset value`                                                                             | Set bit at offset            | Planned |
| `GETBIT`   | `GETBIT key offset`                                                                                   | Get bit at offset            | Planned |
| `BITCOUNT` | `BITCOUNT key [start end]`                                                                            | Count set bits               | Planned |
| `BITOP`    | `BITOP operation destkey key [key ...]`                                                               | Bitwise operations           | Planned |
| `BITPOS`   | `BITPOS key bit [start [end]]`                                                                        | Find first bit set to 0 or 1 | Planned |
| `BITFIELD` | `BITFIELD key [GET type offset] [SET type offset value] [INCRBY type offset increment] [OVERFLOW WRAP | SAT                          | FAIL]`  | Bitfield operations | Planned |

### HyperLogLog

| Command   | Syntax                                      | Description                  | Status  |
| --------- | ------------------------------------------- | ---------------------------- | ------- |
| `PFADD`   | `PFADD key element [element ...]`           | Add elements to HyperLogLog  | Planned |
| `PFCOUNT` | `PFCOUNT key [key ...]`                     | Get approximated cardinality | Planned |
| `PFMERGE` | `PFMERGE destkey sourcekey [sourcekey ...]` | Merge HyperLogLogs           | Planned |

### Geo

| Command             | Syntax                                                                                             | Description                        | Status          |
| ------------------- | -------------------------------------------------------------------------------------------------- | ---------------------------------- | --------------- | ------- |
| `GEOADD`            | `GEOADD key longitude latitude member [longitude latitude member ...]`                             | Add geospatial items               | Planned         |
| `GEOPOS`            | `GEOPOS key member [member ...]`                                                                   | Get positions of members           | Planned         |
| `GEODIST`           | `GEODIST key member1 member2 [unit]`                                                               | Get distance between members       | Planned         |
| `GEORADIUS`         | `GEORADIUS key longitude latitude radius unit [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count] [ASC | DESC] [STORE key] [STOREDIST key]` | Query by radius | Planned |
| `GEORADIUSBYMEMBER` | `GEORADIUSBYMEMBER key member radius unit [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count] [ASC     | DESC] [STORE key] [STOREDIST key]` | Query by member | Planned |
| `GEOHASH`           | `GEOHASH key member [member ...]`                                                                  | Get geohash strings                | Planned         |

### Stream

| Command      | Syntax                                                                                                         | Description                  | Status  |
| ------------ | -------------------------------------------------------------------------------------------------------------- | ---------------------------- | ------- |
| `XADD`       | `XADD key ID field value [field value ...]`                                                                    | Add entry to stream          | Planned |
| `XRANGE`     | `XRANGE key start end [COUNT count]`                                                                           | Get range of entries         | Planned |
| `XREVRANGE`  | `XREVRANGE key end start [COUNT count]`                                                                        | Get reverse range of entries | Planned |
| `XLEN`       | `XLEN key`                                                                                                     | Get stream length            | Planned |
| `XREAD`      | `XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] ID [ID ...]`                                   | Read from streams            | Planned |
| `XREADGROUP` | `XREADGROUP GROUP group consumer [COUNT count] [BLOCK milliseconds] [NOACK] STREAMS key [key ...] ID [ID ...]` | Read as consumer group       | Planned |
| `XPENDING`   | `XPENDING key group [start end count] [consumer]`                                                              | Get pending entries          | Planned |
| `XACK`       | `XACK key group ID [ID ...]`                                                                                   | Acknowledge entries          | Planned |
| `XDEL`       | `XDEL key ID [ID ...]`                                                                                         | Delete entries               | Planned |
| `XTRIM`      | `XTRIM key MAXLEN [~] count`                                                                                   | Trim stream to max length    | Planned |
| `XGROUP`     | `XGROUP subcommand [args]`                                                                                     | Manage consumer groups       | Planned |
| `XINFO`      | `XINFO subcommand [args]`                                                                                      | Get stream information       | Planned |

## Command Categories

Mini Redis currently implements **core string operations and key management** with full Redis protocol compatibility. The command set is organized as follows:

- ✅ **Implemented**: Commands that are fully functional
- 🚧 **Planned**: Commands documented but not yet implemented
- 📋 **Stretch**: Advanced features for future development

### Implementation Status

| Category       | Commands Implemented | Total Commands | Status           |
| -------------- | -------------------- | -------------- | ---------------- |
| Strings        | 10                   | 13             | ✅ Core Complete |
| Numerics       | 4                    | 5              | ✅ Core Complete |
| Lists          | 0                    | 17             | 🚧 Planned       |
| Sets           | 0                    | 13             | 🚧 Planned       |
| Hashes         | 0                    | 13             | 🚧 Planned       |
| Sorted Sets    | 0                    | 16             | 🚧 Planned       |
| Key Management | 5                    | 8              | ✅ Core Complete |
| TTL/Expiry     | 6                    | 7              | ✅ Core Complete |
| Connection     | 3                    | 4              | ✅ Core Complete |
| Server         | 6                    | 7              | ✅ Core Complete |
| Transactions   | 0                    | 5              | 🚧 Planned       |
| Pub/Sub        | 0                    | 6              | 🚧 Planned       |
| Scripting      | 0                    | 3              | 🚧 Planned       |
| Replication    | 2                    | 5              | 📋 Partial       |
| Cluster        | 0                    | 1              | 🚧 Planned       |
| Bit Operations | 0                    | 6              | 🚧 Planned       |
| HyperLogLog    | 0                    | 3              | 🚧 Planned       |
| Geo            | 0                    | 6              | 🚧 Planned       |
| Streams        | 0                    | 12             | 🚧 Planned       |

**Total Commands Documented**: 150+ (Redis 7.0 compatible)

### Basic String Operations

```bash
# Basic set/get
redis-cli SET name "Mini Redis"
redis-cli GET name

# Key with TTL
redis-cli SET session "abc123" EX 60
redis-cli TTL session        # → 59
redis-cli PERSIST session    # Remove TTL
redis-cli TTL session        # → -1

# Counters
redis-cli SET visits 0
redis-cli INCR visits        # → 1
redis-cli INCRBY visits 10   # → 11

# Batch operations
redis-cli MSET user:1 alice user:2 bob user:3 charlie
redis-cli MGET user:1 user:2 user:3

# Pattern matching
redis-cli KEYS "user:*"
redis-cli KEYS "u?er:1"

# String manipulation
redis-cli SET message "Hello"
redis-cli APPEND message " World"    # → 11
redis-cli STRLEN message             # → 11
redis-cli GET message                # → "Hello World"
```

### Key Management

```bash
# Key operations
redis-cli SET temp "temporary"
redis-cli EXISTS temp                # → 1
redis-cli RENAME temp permanent
redis-cli EXISTS temp                # → 0
redis-cli EXISTS permanent           # → 1
redis-cli TYPE permanent             # → string
redis-cli DEL permanent              # → 1
```

### TTL Operations

```bash
# Different TTL methods
redis-cli SET key1 "value1" EX 30     # Expire in 30 seconds
redis-cli SET key2 "value2" PX 5000   # Expire in 5000 milliseconds
redis-cli SET key3 "value3"           # No expiry
redis-cli EXPIRE key3 60              # Add 60 second expiry

# Check TTL
redis-cli TTL key1                   # → 25 (remaining seconds)
redis-cli PTTL key2                  # → 3000 (remaining milliseconds)
redis-cli TTL key3                   # → 55

# Remove expiry
redis-cli PERSIST key1               # → 1 (success)
redis-cli TTL key1                   # → -1 (no expiry)
```

### Server Operations

```bash
# Server info
redis-cli DBSIZE
redis-cli INFO
redis-cli INFO server
redis-cli INFO stats

# Connection
redis-cli PING                       # → PONG
redis-cli PING "hello"               # → "hello"
redis-cli ECHO "test message"        # → "test message"

# Database management
redis-cli FLUSHDB                    # Clear current database
redis-cli FLUSHALL                   # Clear all databases
redis-cli SELECT 0                   # Select database (only 0 supported)
```

### Advanced Examples (Planned Features)

```bash
# Lists (when implemented)
redis-cli LPUSH mylist "world"
redis-cli LPUSH mylist "hello"
redis-cli LRANGE mylist 0 -1         # → ["hello", "world"]
redis-cli LLEN mylist                # → 2

# Sets (when implemented)
redis-cli SADD myset "one" "two" "three"
redis-cli SMEMBERS myset              # → ["one", "two", "three"]
redis-cli SISMEMBER myset "two"      # → 1
redis-cli SCARD myset                 # → 3

# Hashes (when implemented)
redis-cli HSET user:1000 name "Alice" age 30 city "NYC"
redis-cli HGET user:1000 name         # → "Alice"
redis-cli HGETALL user:1000           # → ["name", "Alice", "age", "30", "city", "NYC"]
redis-cli HLEN user:1000              # → 3

# Sorted Sets (when implemented)
redis-cli ZADD leaderboard 100 "player1" 200 "player2" 150 "player3"
redis-cli ZRANGE leaderboard 0 -1 WITHSCORES  # → ["player1", "100", "player3", "150", "player2", "200"]
redis-cli ZSCORE leaderboard "player2"        # → "200"
redis-cli ZRANK leaderboard "player2"         # → 2

# Pub/Sub (when implemented)
redis-cli SUBSCRIBE news sports       # Subscribe to channels
redis-cli PUBLISH news "Breaking news!"  # → 1 (subscriber count)

# Transactions (when implemented)
redis-cli MULTI
redis-cli SET a "1"
redis-cli SET b "2"
redis-cli EXEC                        # Execute both commands atomically
```

---

## WAL Persistence

Every write command is appended to `wal.log` before returning:

```
1743379200000|SET foo bar
1743379200010|EXPIRE foo 60
1743379200020|DEL baz
```

On restart, the WAL is replayed in order — your data survives crashes.Corrupt lines are skipped gracefully; partial recovery is preferred over refusing to start.

> **WAL growth**: The log grows unboundedly. Compaction (snapshotting) is a planned extension.

---

## LRU Eviction

When the store reaches `maxKeys` (default: 10,000), the **Least Recently Used** key is evicted before inserting the new one.

```
maxKeys = 3
SET a → {a}
SET b → {a, b}
SET c → {a, b, c}       ← full
GET a                    ← promotes 'a' to MRU
SET d → evict 'b' → {a, c, d}
```

---

## Replication _(Stretch Goal)_

Start a primary + replica:

```bash
# Primary on 6379
java -jar redis-mini.jar 6379

# Replica connects to primary
# (configure ReplicaReplicationHandler with host/port in code)
```

The primary maintains a **1,000,000-command circular backlog** and fans out every write to all connected replicas. Replicas reconnect with exponential backoff (up to 30s) on disconnect.

Protocol: simplified `REPLCONF` + `PSYNC` handshake (matches Redis replication wire format).

---

## Consistent Hashing _(Stretch Goal)_

```java
ClusterRouter router = new ClusterRouter(List.of(
    new Node("10.0.0.1", 6379),
    new Node("10.0.0.2", 6379),
    new Node("10.0.0.3", 6379)
));

Node owner = router.route("mykey");
// → Always deterministic: same key → same node

router.addNode(new Node("10.0.0.4", 6379)); // Only ~1/4 keys remap
router.removeNode(new Node("10.0.0.2", 6379)); // Only ~1/3 keys remap
```

**150 virtual nodes per physical node** — uniformly distributed, verified ≤15% skew across 10,000 keys.

---

## Project Structure

```
redis-mini/
├── pom.xml
└── src/
    ├── main/java/com/miniredis/
    │   ├── Main.java                        # Entry point
    │   ├── ServerConfig.java               # Config (port, maxKeys, walPath)
    │   ├── protocol/
    │   │   ├── RespDecoder.java            # RESP → Command (Netty decoder)
    │   │   └── RespEncoder.java            # Response → RESP bytes
    │   ├── command/
    │   │   ├── CommandType.java            # Enum of all commands
    │   │   ├── Command.java                # Parsed command POJO
    │   │   └── CommandExecutor.java        # Business logic for all commands
    │   ├── store/
    │   │   ├── StoreEntry.java             # Value + expireAt
    │   │   ├── InMemoryStore.java          # ConcurrentHashMap + TTL + LRU
    │   │   └── LRUEvictionPolicy.java      # LinkedHashMap eviction
    │   ├── persistence/
    │   │   ├── WALWriter.java              # Append-only log (DSYNC)
    │   │   └── WALRecover.java             # Startup WAL replay
    │   ├── server/
    │   │   ├── RedisServer.java            # Netty bootstrap
    │   │   ├── RedisChannelInitializer.java # Pipeline setup
    │   │   └── RedisCommandHandler.java    # @Sharable Netty handler
    │   ├── replication/
    │   │   ├── ReplicationManager.java     # Primary: backlog + fan-out
    │   │   ├── ReplicaConnection.java      # Per-replica channel wrapper
    │   │   └── ReplicaReplicationHandler.java # Replica client
    │   └── cluster/
    │       ├── ConsistentHashRing.java     # MD5 + 150 vnodes TreeMap ring
    │       ├── Node.java                   # Physical node descriptor
    │       └── ClusterRouter.java          # Key-to-node routing
    └── test/java/com/miniredis/
        ├── store/InMemoryStoreTest.java    # 21 unit tests
        ├── protocol/RespDecoderTest.java   # 11 unit tests
        ├── persistence/WALTest.java        # 7 unit tests
        ├── cluster/ConsistentHashRingTest.java # 6 unit tests
        └── integration/RedisIntegrationTest.java # 24 E2E tests (Jedis)
```

---

## Running Tests

```bash
# Unit tests (fast, no server needed)
mvn test

# Integration tests (starts server on port 16379, uses Jedis)
mvn test -Dtest=RedisIntegrationTest \
  -Dsurefire.failIfNoSpecifiedTests=true \
  -Dsurefire.excludes=""
```

**Test results:** `45 tests, 0 failures, 0 errors`

---

## Tech Stack

| Dependency      | Version   | Purpose                            |
| --------------- | --------- | ---------------------------------- |
| Netty           | 4.1.108   | Non-blocking NIO TCP server        |
| SLF4J + Logback | 2.0 / 1.5 | Structured logging                 |
| JUnit 5         | 5.10      | Unit & integration testing         |
| Jedis           | 5.1       | Redis client for integration tests |

---

## What Could Be Extended

- **Additional Data Types** — Lists, Sets, Sorted Sets, Hashes, HyperLogLog, Geo, Streams, Bitmaps (currently strings only)
- **WAL compaction** — periodic snapshot to bound file size
- **AUTH** — password authentication
- **Full replication stream parsing** — wire `RespDecoder` into replica pipeline for real command application
- **Key migration** — trigger slot migration on consistent hash ring changes
- **Pub/Sub** — `SUBSCRIBE`, `PUBLISH`, `UNSUBSCRIBE`
- **Lua scripting** — `EVAL`
- **Transactions** — `MULTI`, `EXEC`, `DISCARD`, `WATCH`
- **Cluster mode** — distributed Redis with sharding
- **Advanced features** — Modules, Active-Active replication, etc.

---

## License

MIT
# mini-redis
