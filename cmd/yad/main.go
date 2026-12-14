package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kvclient"
	"github.com/theaveasso/YAD/internal/lsm"
	"github.com/theaveasso/YAD/internal/memstore"
	"github.com/theaveasso/YAD/internal/metrics"
	"github.com/theaveasso/YAD/internal/naive"
)

var errUsage = errors.New("usage")

const usage = `commands:
  put <key> <value>     set a key
  get <key>             read a key
  del <key>             delete a key
  scan <start> [end]    list keys in [start, end)
  begin <key> [serializable]
                        start a transaction in <key>'s shard (--engine remote);
                        get/put/del then work inside it until commit or abort
  scan <prefix> [limit] inside a transaction: the keys under a {tag} prefix at its
                        snapshot (serializable: a later insert there aborts the commit)
  commit | abort        finish the open transaction
  stats                 latency percentiles per command
  help                  show this
  exit                  quit`

func main() {
	engineName := flag.String("engine", "mem", "storage engine: mem | naive | lsm | remote")
	dataDir := flag.String("dir", "./data", "data directory for persistent engines")
	addresses := flag.String("addrs", "127.0.0.1:8000,127.0.0.1:8001,127.0.0.1:8002", "cluster HTTP addresses for --engine remote")
	demo := flag.String("demo", "", "run a demo against --engine remote and exit: write-skew | phantom | cdc | reads")
	readMode := flag.String("read", "", "with --engine remote: how GETs are served: log | readindex | lease | follower (default: the server's, readindex)")
	watch := flag.String("watch", "", "with --engine remote: print the change feed of shards (all, or e.g. 3,5) until Ctrl-C")
	from := flag.String("from", "now", "with --watch: start at now, snapshot (print the keys first), or after a position")
	flag.Parse()

	store, err := openStore(*engineName, *dataDir, *addresses)
	if err != nil {
		fmt.Fprintln(os.Stderr, "yad:", err)
		os.Exit(2)
	}
	defer store.Close()

	var begin beginFunc
	remote, isRemote := store.(*kvclient.RemoteStore)
	if isRemote {
		remote.ReadMode = *readMode
		begin = remoteBegin(remote)
	}
	if (*demo != "" || *watch != "") && !isRemote {
		fmt.Fprintln(os.Stderr, "yad: --demo and --watch need --engine remote")
		os.Exit(2)
	}
	if *watch != "" {
		exitOn(watchFeed(remote, *watch, *from))
		return
	}
	switch *demo {
	case "":
	case "write-skew":
		exitOn(runWriteSkewDemo(beginWith(remote), os.Stdout))
		return
	case "phantom":
		exitOn(runPhantomDemo(beginWith(remote), os.Stdout))
		return
	case "cdc":
		exitOn(runCDCDemo(remote, os.Stdout))
		return
	case "reads":
		exitOn(runReadLatencyDemo(func(mode string) kv.Store {
			store := kvclient.NewRemoteStore(strings.Split(*addresses, ","))
			store.ReadMode = mode
			return store
		}, 300, os.Stdout))
		return
	default:
		fmt.Fprintln(os.Stderr, "yad: --demo wants write-skew, phantom, cdc or reads")
		os.Exit(2)
	}
	fmt.Printf("yad (%s engine). Type 'help' for commands.\n", *engineName)
	runShellWith(store, begin, os.Stdin, os.Stdout)
}

func exitOn(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "yad:", err)
		os.Exit(1)
	}
}

func watchFeed(store *kvclient.RemoteStore, shardsText, from string) error {
	shards, err := parseShards(shardsText)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	return runWatch(ctx, store, shards, from, &lockedWriter{writer: os.Stdout})
}

func openStore(engineName, dataDir, addresses string) (kv.Store, error) {
	switch engineName {
	case "mem":
		return memstore.New(), nil
	case "naive":
		if err := os.MkdirAll(dataDir, 0o755); err != nil {
			return nil, err
		}
		return naive.Open(filepath.Join(dataDir, "naive.log"))
	case "lsm":
		return lsm.Open(dataDir, lsm.DefaultOptions())
	case "remote":
		return kvclient.NewRemoteStore(strings.Split(addresses, ",")), nil
	default:
		return nil, fmt.Errorf("unknown engine %q (want mem | naive | lsm | remote)", engineName)
	}
}

func runShell(store kv.Store, input io.Reader, output io.Writer) {
	runShellWith(store, nil, input, output)
}

func runShellWith(store kv.Store, begin beginFunc, input io.Reader, output io.Writer) {
	session := &txnSession{begin: begin}
	latencies := map[string]*metrics.Histogram{}
	lineScanner := bufio.NewScanner(input)

	for {
		fmt.Fprint(output, "> ")
		if !lineScanner.Scan() {
			return
		}
		words := strings.Fields(lineScanner.Text())
		if len(words) == 0 {
			continue
		}
		command, args := words[0], words[1:]

		switch command {
		case "exit", "quit":
			return
		case "help":
			fmt.Fprintln(output, usage)
			continue
		case "stats":
			printStats(output, latencies)
			continue
		}

		startedAt := time.Now()
		var result string
		var err error
		if session.handles(command) {
			result, err = session.run(command, args)
		} else {
			result, err = runCommand(store, command, args)
		}
		elapsed := time.Since(startedAt)

		if errors.Is(err, errUsage) {
			fmt.Fprintln(output, usage)
			continue
		}
		if latencies[command] == nil {
			latencies[command] = &metrics.Histogram{}
		}
		latencies[command].Record(elapsed)

		if err != nil {
			fmt.Fprintf(output, "error: %v  (%v)\n", err, elapsed)
			continue
		}
		fmt.Fprintf(output, "%s  (%v)\n", result, elapsed)
	}
}

func runCommand(store kv.Store, command string, args []string) (string, error) {
	switch {
	case command == "put" && len(args) == 2:
		return "OK", store.Put([]byte(args[0]), []byte(args[1]))
	case command == "get" && len(args) == 1:
		value, err := store.Get([]byte(args[0]))
		return string(value), err
	case command == "del" && len(args) == 1:
		return "OK", store.Delete([]byte(args[0]))
	case command == "scan" && (len(args) == 1 || len(args) == 2):
		var endKey []byte
		if len(args) == 2 {
			endKey = []byte(args[1])
		}
		pairs, err := store.Scan([]byte(args[0]), endKey)
		var lines strings.Builder
		for _, pair := range pairs {
			fmt.Fprintf(&lines, "%s = %s\n", pair.Key, pair.Value)
		}
		fmt.Fprintf(&lines, "%d keys", len(pairs))
		return lines.String(), err
	default:
		return "", errUsage
	}
}

func printStats(output io.Writer, latencies map[string]*metrics.Histogram) {
	if len(latencies) == 0 {
		fmt.Fprintln(output, "no commands yet")
		return
	}
	for _, command := range []string{"put", "get", "del", "scan"} {
		histogram := latencies[command]
		if histogram == nil {
			continue
		}
		fmt.Fprintf(output, "%-5s count=%-6d p50=%-10v p99=%-10v max=%v\n",
			command, histogram.Count(),
			histogram.Percentile(50), histogram.Percentile(99), histogram.Percentile(100))
	}
}
