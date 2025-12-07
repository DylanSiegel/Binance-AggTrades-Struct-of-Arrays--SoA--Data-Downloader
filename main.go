package main

import (
	"fmt"
	"os"
	"runtime"
	"time"
)

func main() {
	if len(os.Args) < 2 {
		printHelp()
		os.Exit(1)
	}

	cmd := os.Args[1]
	start := time.Now()

	switch cmd {
	case "update":
		runUpdater()
	case "check":
		runCheck()
	case "help", "-h", "--help":
		printHelp()
	default:
		fmt.Printf("Unknown command: %s\n", cmd)
		printHelp()
		os.Exit(1)
	}

	fmt.Printf("\n[sys] Finished in %s | Mem: %s | GOMAXPROCS=%d\n",
		time.Since(start), getMemUsage(), runtime.GOMAXPROCS(0))
}

func printHelp() {
	fmt.Println("AggTrade Data Manager (TBV1 SoA, uncompressed, zero-copy ready)")
	fmt.Println("Usage:")
	fmt.Println("  go run . update   -> Download missing days for coins in config.go")
	fmt.Println("  go run . check    -> Verify integrity and check for gaps / overlaps")
	fmt.Println("  go run . help     -> Show this help message")
}

func getMemUsage() string {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return fmt.Sprintf("%d MB", m.Alloc/1024/1024)
}
