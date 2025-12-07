package main

import (
	"path/filepath"
	"runtime"
	"strings"

	"unique"
)

// SymbolID is the canonical, interned symbol identifier.
type SymbolID = unique.Handle[string]

// MakeSymbol interns a symbol string and returns its handle.
func MakeSymbol(s string) SymbolID {
	return unique.Make(strings.TrimSpace(s))
}

// SymbolName returns the canonical string for a symbol handle.
func SymbolName(id SymbolID) string {
	return id.Value()
}

// TargetSymbols: list of coins to maintain (interned).
var TargetSymbols = []SymbolID{
	MakeSymbol("BTCUSDT"),
	MakeSymbol("ETHUSDT"),
	MakeSymbol("SOLUSDT"),
	MakeSymbol("BNBUSDT"),
	MakeSymbol("XRPUSDT"),
	MakeSymbol("DOGEUSDT"),
	MakeSymbol("HYPEUSDT"),
	MakeSymbol("ASTERUSDT"),
}

var (
	// BaseDir is the root for all data (relative by default).
	BaseDir = filepath.Join("data")
)

const (
	FallbackDt = "2020-01-01" // Start date if no data exists

	// Index format
	IdxMagic   = "QIDX"
	IdxVersion = 1

	// Trade-block format (SoA layout)
	TBMagic   = "TBV1"
	TBVersion = 1

	// Zen 4 cache line size and alignment unit for columns.
	CacheLine = 64

	// Trade-block header size (fixed).
	TBHdrSize = 64
)

// MaxThreads defaults to logical CPU count but respects GOMAXPROCS.
var MaxThreads = runtime.GOMAXPROCS(0)

// CanonicalPath constructs a clean, OS-agnostic path and trims whitespace.
func CanonicalPath(elem ...string) string {
	cleanElem := make([]string, len(elem))
	for i, e := range elem {
		cleanElem[i] = strings.TrimSpace(e)
	}
	return filepath.Join(cleanElem...)
}
