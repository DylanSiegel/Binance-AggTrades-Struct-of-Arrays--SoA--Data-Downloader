package main

import "runtime"

// TargetSymbols: The list of coins you want to maintain.
// The 'update' command will iterate over these, check what days
// are missing from FallbackDt until Yesterday, and download them.
var TargetSymbols = []string{
	"BTCUSDT",
	"ETHUSDT",
	"SOLUSDT",
	"BNBUSDT",
	"XRPUSDT",
	"DOGEUSDT",
	"HYPEUSDT",
	"ASTERUSDT",
}

// Config Constants
const (
	BaseDir      = "data"        // Directory to store GNC files
	FallbackDt   = "2020-01-01"  // Start date if no data exists
	IdxMagic     = "QIDX"        // Index file magic header
	IdxVersion   = 1             // Index file version
	GNCMagic     = "GNC3"        // Data file magic header
	PxScale      = 100_000_000.0 // Price fixed-point scale
	QtScale      = 100_000_000.0 // Qty fixed-point scale
	GNCChunkSize = 65536         // Rows per compressed block
)

// MaxThreads is tuned at runtime instead of being a compile-time constant.
// On a Ryzen 9 7900X this will default to 24, but respects any explicit
// GOMAXPROCS or container cgroup limits.
var MaxThreads = runtime.GOMAXPROCS(0)
