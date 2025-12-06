Here is a comprehensive `README.md` tailored for your project. It highlights the specific optimizations for the Ryzen 9 7900X and Go 1.25 architecture, documents the custom GNC3 format, and explains the build process with PGO and Green Tea GC.

-----

# GNC Data Manager (Zen 4 Edition)

**High-performance cryptocurrency trade data ingestion engine.**

Designed for **Go 1.25+** running on **AMD Ryzen 7000-series (Zen 4)** processors. This tool downloads, verifies, and compresses Binance `aggTrades` data into a custom, analytics-optimized binary format (**GNC3**).

## ⚡ Performance & Architecture

This application is strictly optimized for the following environment:

  * **Target CPU:** AMD Ryzen 9 7900X (AVX-512, 64-byte cache lines).
  * **Runtime:** Go 1.25.5 (incorporating `GOEXPERIMENT=greenteagc,jsonv2`).
  * **Concurrency:** Container-aware worker pools defaulting to 24 threads (12C/24T).

### Key Technical Features

  * **GNC3 Format:** A custom **Struct-of-Arrays (SoA)** binary format designed for vectorization. It uses delta compression for timestamps/prices and dictionary encoding for quantities.
  * **Zero-Allocation Hot Paths:** Heavy use of `sync.Pool` for ingest buffers to keep GC pressure minimal.
  * **Green Tea GC Ready:** Optimized memory topology (contiguous arrays) to leverage Go 1.25's locality-aware garbage collector.
  * **Weak Pointers:** Uses the standard library `weak` package (Go 1.24+) for directory locking to prevent memory leaks in long-running processes.
  * **Modern Iterators:** Utilizes the `iter` package for efficient, push-based file walking and data streaming.

-----

## 🚀 Usage

### 1\. Configuration

Edit `config.go` to set your target symbols and data directory:

```go
var TargetSymbols = []string{
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    // ...
}
const BaseDir = "data" 
```

### 2\. Update Data

Downloads missing days (from `FallbackDt` to Yesterday), validates CSV checksums, and transcodes to GNC3.

```bash
go run . update
```

  * **Behavior:** Checks local index -\> Downloads ZIP -\> Streams CSV -\> Compresses to GNC3 -\> Appends to `data.quantdev`.
  * **Concurrency:** auto-scales to `GOMAXPROCS`.

### 3\. Verify Integrity

Scans the entire dataset for corruption, missing files, or index mismatches.

```bash
go run . check
```

  * **Output:** Verifies SHA256 checksums of every blob and structural integrity of GNC headers.

-----

## 🛠 Build & Optimization

To achieve maximum throughput on Zen 4, you must build with specific flags.

### Standard Build (Development)

```bash
go build -o gnc-manager.exe .
```

### Optimized Build (Production)

Enable **AVX-512** instructions (`v4`), the **Green Tea GC**, and **PGO**.

1.  **Generate a Profile (PGO):**
    Run the updater on a small subset of symbols to generate a CPU profile.

    ```bash
    go test -bench=. -cpuprofile=default.pgo
    ```

    *(Note: Requires a benchmark file, or running the binary with `runtime/pprof` enabled).*

2.  **Compile with Optimizations:**

    ```bash
    # Windows PowerShell
    $env:GOAMD64="v4"
    $env:GOEXPERIMENT="greenteagc,jsonv2"
    $env:GOGC="200"

    go build -pgo=default.pgo -ldflags="-s -w" -o gnc-manager-opt.exe .
    ```

**Flags Explained:**

  * `GOAMD64=v4`: Allows the compiler to emit AVX-512 instructions supported by Zen 4.
  * `greenteagc`: Enables the locality-aware GC.
  * `GOGC=200`: Trades slightly higher memory usage for significantly reduced GC frequency (throughput focus).

-----

## 💾 The GNC3 File Format

GNC3 files (`data.quantdev`) contain concatenated blobs. Each blob represents one day of trading data.

### Blob Structure

| Section | Size | Description |
| :--- | :--- | :--- |
| **File Header** | 32 bytes | Magic `GNC3`, Total Rows, Base Time/Price, Footer Offset. |
| **Chunks** | Variable | Sequence of compressed blocks (\~65k rows each). |
| **Footer** | Variable | Quantity Dictionary + Chunk Offsets table. |

### Compression Strategy

  * **Time/Price:** Delta-encoded integers.
  * **Quantity:** Dictionary encoded (mapped to `uint32` IDs).
  * **Sides:** Bit-packed bitmap.
  * **Layout:** Columnar (SoA). All Timestamps are stored contiguously, followed by all Prices, etc. This allows `memmove` and vector operations during analysis.

-----

## 📂 Directory Structure

```text
data/
└── BTCUSDT/
    └── 2025/
        └── 01/
            ├── data.quantdev   # Appended GNC3 blobs
            └── index.quantdev  # Fast lookup index (Date -> Offset/Checksum)
```

-----

## ⚠️ Requirements

  * **OS:** Windows 10/11 (or Linux/macOS, but optimized for the specified Win11 env).
  * **Go:** Version 1.25.5 or higher.
  * **Network:** High-speed internet (Binance Vision downloads are bandwidth-intensive).