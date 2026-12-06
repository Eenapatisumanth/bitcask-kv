# bitcask-kv

A persistent, crash-safe key-value store in Go, based on the [Bitcask](https://riak.com/assets/bitcask-intro.pdf) log-structured design used by Riak. It ships as an embeddable library, a CLI and a TCP server with a Redis-like protocol. It uses only the Go standard library.

## How it works

```
             write path                                   read path
Put(k, v) ─► append record to active file      Get(k) ─► keydir[k] ─► (file, offset) ─► one disk read
          └► keydir[k] = (file, offset, size)

data dir:  000001.data  000002.data  000003.data (active, append-only)
                     │ Compact(): copy only the latest live records into a new file, then delete old ones
```

- **Append-only writes.** Every write is a sequential append, which is the fastest way to write to disk, and existing data is never modified in place.
- **In-memory index ("keydir").** It maps each key to the location of its latest value, so a read needs one hash lookup and one seek.
- **Deletes** write a tombstone record.
- **File rotation:** the active file is closed once it reaches `MaxFileSize`.
- **Compaction** rewrites live records into a temporary file and atomically renames it, so a crash at any point leaves either the old files or the complete new one.
- **Integrity:** every record carries a CRC32 checksum, and corrupted records are detected on read.
- **Crash recovery:** at startup the index is rebuilt by replaying the data files. A half-written record at the end of a file (a torn write) is truncated.
- **Concurrency:** a `sync.RWMutex` allows parallel readers with a single writer.

Record format: `crc32 (4) | timestamp (8) | keyLen (4) | valLen (4) | key | value`

## Usage

```bash
git clone https://github.com/Eenapatisumanth/bitcask-kv.git
cd bitcask-kv/bitcask-kv

make build
./kv set language go
./kv get language            # go
./kv del language
./kv stats
./kv compact
./kv serve -addr :6380       # graceful shutdown on Ctrl-C
```

```bash
$ nc localhost 6380
SET city new delhi
OK
GET city
$new delhi
```

As a library:

```go
s, _ := store.Open("./data", store.DefaultOptions)
defer s.Close()
s.Put("user:42", []byte(`{"name":"ada"}`))
v, _ := s.Get("user:42")
```

## Tests and benchmarks

`go test -race ./...` covers overwrites, deletes, persistence across restarts, file rotation, compaction (data shrinks by more than 5x and survives reopening), recovery from a torn write, checksum corruption detection, and 8 goroutines writing concurrently.

Benchmarks with 100-byte values on a 2-core cloud VM, without fsync on each write:

| Operation | Latency |
|---|---|
| Put | ~2.0 µs/op |
| Get | ~2.0 µs/op |

## Trade-offs

- **All keys must fit in RAM.** This is Bitcask's main limitation. An LSM tree, as used by LevelDB and RocksDB, avoids it but makes reads more complex.
- **No range scans.** The index is a hash map, so keys are not ordered.
- **Durability is configurable.** `SyncWrites: true` fsyncs every write: it is safe against power loss but much slower.

## Possible extensions

Hint files for faster startup, background compaction triggered by a dead-bytes ratio, TTLs, and replication.
