package main

import (
	"path/filepath"
	"runtime"
)

// TargetSymbols: The list of coins you want to maintain.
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
var (
	// BaseDir uses filepath.Join to ensure Windows/Linux compatibility
	BaseDir = filepath.Join("data")
)

const (
	FallbackDt   = "2020-01-01"  // Start date if no data exists
	IdxMagic     = "QIDX"        // Index file magic header
	IdxVersion   = 1             // Index file version
	GNCMagic     = "GNC3"        // Data file magic header
	PxScale      = 100_000_000.0 // Price fixed-point scale
	QtScale      = 100_000_000.0 // Qty fixed-point scale
	GNCChunkSize = 65536         // Rows per compressed block
)

// MaxThreads defaults to logical CPU count (approx 24 on Ryzen 9 7900X)
// but respects container limits via runtime.GOMAXPROCS.
var MaxThreads = runtime.GOMAXPROCS(0)
