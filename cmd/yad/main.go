package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/theaveasso/YAD/internal/kv"
	"github.com/theaveasso/YAD/internal/kvraft"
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
  commit | abort        finish the open transaction
  stats                 latency percentiles per command
  help                  show this
  exit                  quit`

func main() {
	engineName := flag.String("engine", "mem", "storage engine: mem | naive | lsm | remote")
	dataDir := flag.String("dir", "./data", "data directory for persistent engines")
	addresses := flag.String("addrs", "127.0.0.1:8000,127.0.0.1:8001,127.0.0.1:8002", "cluster HTTP addresses for --engine remote")
	demo := flag.String("demo", "", "run a demo against --engine remote and exit: write-skew")
	flag.Parse()

	store, err := openStore(*engineName, *dataDir, *addresses)
	if err != nil {
		fmt.Fprintln(os.Stderr, "yad:", err)
		os.Exit(2)
	}
	defer store.Close()

	var begin beginFunc
	remote, isRemote := store.(*kvraft.RemoteStore)
	if isRemote {
		begin = remoteBegin(remote)
	}
	if *demo != "" {
		if *demo != "write-skew" || !isRemote {
			fmt.Fprintln(os.Stderr, "yad: --demo write-skew needs --engine remote")
			os.Exit(2)
		}
		if err := runWriteSkewDemo(beginWith(remote), os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "yad:", err)
			os.Exit(1)
		}
		return
	}
	fmt.Printf("yad (%s engine). Type 'help' for commands.\n", *engineName)
	runShellWith(store, begin, os.Stdin, os.Stdout)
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
		return kvraft.NewRemoteStore(strings.Split(addresses, ",")), nil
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
