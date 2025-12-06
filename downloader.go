package main

import (
	"archive/zip"
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"iter" // Go 1.23+ Iterators
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"weak" // Go 1.24+ Weak Pointers
)

const (
	HostData = "data.binance.vision"
	S3Prefix = "data/futures/um"
	DataSet  = "aggTrades"
)

var httpClient = &http.Client{
	Timeout: 30 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
	},
}

// Directory lock registry using weak pointers to avoid leaks.
var dirLockRegistry = struct {
	mu sync.Mutex
	m  map[string]weak.Pointer[sync.Mutex]
}{
	m: make(map[string]weak.Pointer[sync.Mutex]),
}

func getDirLock(path string) *sync.Mutex {
	dirLockRegistry.mu.Lock()
	defer dirLockRegistry.mu.Unlock()

	if wp, ok := dirLockRegistry.m[path]; ok {
		if mu := wp.Value(); mu != nil {
			return mu
		}
		delete(dirLockRegistry.m, path)
	}

	mu := &sync.Mutex{}
	dirLockRegistry.m[path] = weak.Make(mu)
	return mu
}

func runUpdater() {
	fmt.Println(">>> UNIVERSAL DATA UPDATER <<<")
	fmt.Printf("    Target Symbols: %d | MaxThreads: %d\n", len(TargetSymbols), MaxThreads)

	for _, sym := range TargetSymbols {
		updateSymbol(sym)
	}
}

func updateSymbol(sym string) {
	fmt.Printf("\n[job] Syncing %s... ", sym)

	start, err := time.Parse("2006-01-02", FallbackDt)
	if err != nil {
		fmt.Printf("invalid FallbackDt: %v\n", err)
		return
	}
	end := time.Now().UTC().AddDate(0, 0, -1) // Yesterday

	// 1. Identify Missing Days
	var missingDays []time.Time

	for d := start; !d.After(end); d = d.AddDate(0, 0, 1) {
		y, m, day := d.Year(), int(d.Month()), d.Day()
		dirPath := filepath.Join(BaseDir, sym, fmt.Sprintf("%04d", y), fmt.Sprintf("%02d", m))
		idxPath := filepath.Join(dirPath, "index.quantdev")

		// If index exists and contains this day, skip. Otherwise add to task list.
		if !isDayIndexed(idxPath, day) {
			missingDays = append(missingDays, d)
		}
	}

	if len(missingDays) == 0 {
		fmt.Println("Up to date.")
		return
	}
	fmt.Printf("Downloading %d missing days.\n", len(missingDays))

	// 2. Worker Pool
	jobs := make(chan time.Time, len(missingDays))
	results := make(chan string, len(missingDays))
	var wg sync.WaitGroup

	for i := 0; i < MaxThreads; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for d := range jobs {
				results <- processDay(sym, d)
			}
		}()
	}

	for _, d := range missingDays {
		jobs <- d
	}
	close(jobs)
	wg.Wait()
	close(results)

	// 3. Stats
	stats := make(map[string]int)
	for r := range results {
		parts := strings.SplitN(r, " ", 2)
		key := parts[0]
		stats[key]++
		if strings.HasPrefix(key, "error") {
			fmt.Printf("      ! %s\n", r)
		}
	}
	fmt.Printf("      Result: %v\n", stats)
}

func processDay(sym string, d time.Time) string {
	y, m, day := d.Year(), int(d.Month()), d.Day()
	dateStr := d.Format("2006-01-02")

	dirPath := filepath.Join(BaseDir, sym, fmt.Sprintf("%04d", y), fmt.Sprintf("%02d", m))
	idxPath := filepath.Join(dirPath, "index.quantdev")
	dataPath := filepath.Join(dirPath, "data.quantdev")

	// First, check index without holding the lock to avoid unnecessary contention.
	if isDayIndexed(idxPath, day) {
		return "skip " + dateStr
	}

	// 1. Download ZIP
	url := fmt.Sprintf("https://%s/%s/daily/%s/%s/%s-%s-%s.zip",
		HostData, S3Prefix, DataSet, sym, sym, DataSet, dateStr)

	zipBytes, err := download(url)
	if err != nil {
		if err.Error() == "404" {
			return "missing_on_exchange " + dateStr
		}
		return fmt.Sprintf("error_dl %s %v", dateStr, err)
	}

	// 2. Parse CSV -> GNC Blob
	bufs := ingestBufferPool.Get().(*IngestBuffers)
	bufs.Reset()
	defer ingestBufferPool.Put(bufs)

	gncBlob, count, err := streamZipToGNCBlob(zipBytes, bufs)
	if err != nil {
		return fmt.Sprintf("error_parse %s %v", dateStr, err)
	}
	if count == 0 {
		return "empty " + dateStr
	}

	sum := sha256.Sum256(gncBlob)
	cSum := binary.LittleEndian.Uint64(sum[:8])

	// 3. Append to File (Thread Safe per-dir)
	mu := getDirLock(dirPath)
	mu.Lock()
	defer mu.Unlock()

	// Re-check index inside lock to avoid races.
	if isDayIndexed(idxPath, day) {
		return "skip_race " + dateStr
	}

	if err := os.MkdirAll(dirPath, 0o755); err != nil {
		return "error_mkdir " + dateStr
	}

	fData, err := os.OpenFile(dataPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return "error_io " + dateStr
	}

	stat, err := fData.Stat()
	if err != nil {
		fData.Close()
		return "error_stat " + dateStr
	}
	offset := stat.Size()

	if _, err := fData.Write(gncBlob); err != nil {
		fData.Close()
		return "error_write " + dateStr
	}
	if err := fData.Close(); err != nil {
		return "error_close " + dateStr
	}

	if err := appendToIndex(idxPath, day, offset, len(gncBlob), cSum); err != nil {
		return "error_idx " + dateStr
	}

	return "ok " + dateStr
}

func download(url string) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		resp, err := httpClient.Get(url)
		if err != nil {
			lastErr = err
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if resp.StatusCode == http.StatusNotFound {
			resp.Body.Close()
			return nil, fmt.Errorf("404")
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			lastErr = err
			time.Sleep(100 * time.Millisecond)
			continue
		}
		return data, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("download_failed")
	}
	return nil, lastErr
}

// Temporary struct for iterator exchange.
// Since GOGC=200 and Green Tea is active, these small structs are cheap.
type TradeRow struct {
	Price        int64
	Qty          uint64
	Time         int64
	IsBuyerMaker bool
	MatchCount   uint16
}

func streamZipToGNCBlob(zipData []byte, bufs *IngestBuffers) ([]byte, uint64, error) {
	r, err := zip.NewReader(bytes.NewReader(zipData), int64(len(zipData)))
	if err != nil {
		return nil, 0, err
	}

	for _, f := range r.File {
		if !strings.HasSuffix(f.Name, ".csv") {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			continue
		}

		// Consuming the iterator here:
		count := 0
		for row, err := range iterCSVTrades(rc) {
			if err != nil {
				// We now have the option to handle errors explicitly.
				// For this pipeline, we treat format errors as fatal for the day
				// to ensure data integrity.
				rc.Close()
				return nil, 0, err
			}

			bufs.Ps = append(bufs.Ps, row.Price)
			bufs.Qs = append(bufs.Qs, row.Qty)
			bufs.Ts = append(bufs.Ts, row.Time)
			bufs.Buys = append(bufs.Buys, !row.IsBuyerMaker)
			bufs.Ms = append(bufs.Ms, row.MatchCount)
			count++
		}

		rc.Close()
		return encodeGNC(bufs, count)
	}
	return nil, 0, fmt.Errorf("no_csv")
}

// iterCSVTrades yields parsed rows or errors.
// Uses bufio.Scanner internally for SIMD-friendly line splitting.
func iterCSVTrades(r io.Reader) iter.Seq2[TradeRow, error] {
	return func(yield func(TradeRow, error) bool) {
		scanner := bufio.NewScanner(r)
		buf := make([]byte, 0, 1024*1024)
		scanner.Buffer(buf, 10*1024*1024)

		firstLine := true

		for scanner.Scan() {
			line := scanner.Bytes()
			if len(line) == 0 {
				continue
			}
			if firstLine {
				firstLine = false
				// Skip header if present (starts with non-digit)
				if line[0] < '0' || line[0] > '9' {
					continue
				}
			}

			// Structural validation
			if bytes.Count(line, []byte{','}) < 6 {
				if !yield(TradeRow{}, fmt.Errorf("malformed line: missing columns")) {
					return
				}
				continue
			}

			var row TradeRow
			start, col := 0, 0
			var firstID, lastID int64

			// Parse fields
			for col < 7 && start <= len(line) {
				idx := bytes.IndexByte(line[start:], ',')
				var field []byte
				if idx == -1 {
					field = line[start:]
					start = len(line) + 1
				} else {
					field = line[start : start+idx]
					start += idx + 1
				}

				switch col {
				case 1: // price
					row.Price = fastParseFixed(field)
				case 2: // quantity
					rawQ := fastParseFixed(field)
					if rawQ < 0 {
						rawQ = -rawQ
					}
					row.Qty = uint64(rawQ)
				case 3: // first_trade_id
					firstID = fastParseInt(field)
				case 4: // last_trade_id
					lastID = fastParseInt(field)
				case 5: // transact_time
					row.Time = fastParseInt(field)
				case 6: // is_buyer_maker
					if len(field) > 0 {
						c := field[0]
						if c == 't' || c == 'T' {
							row.IsBuyerMaker = true
						}
					}
				}
				col++
			}

			matches := int64(1)
			if lastID >= firstID {
				matches = lastID - firstID + 1
			}
			if matches > 65535 {
				matches = 65535
			}
			row.MatchCount = uint16(matches)

			if !yield(row, nil) {
				return
			}
		}

		if err := scanner.Err(); err != nil {
			yield(TradeRow{}, err)
		}
	}
}

// fastParseFixed parses a decimal string into 1e8 fixed-point int64.
// It truncates beyond 8 decimal places and supports an optional leading '-'.
func fastParseFixed(b []byte) int64 {
	var num int64
	var dec int
	var seenDot bool
	var neg bool

	for i, c := range b {
		if i == 0 && c == '-' {
			neg = true
			continue
		}
		if c == '.' {
			if !seenDot {
				seenDot = true
			}
			continue
		}
		if c < '0' || c > '9' {
			continue
		}
		if !seenDot || dec < 8 {
			num = num*10 + int64(c-'0')
			if seenDot {
				dec++
			}
		}
	}
	for dec < 8 {
		num *= 10
		dec++
	}
	if neg {
		num = -num
	}
	return num
}

func fastParseInt(b []byte) int64 {
	var n int64
	var neg bool
	for i, c := range b {
		if i == 0 && c == '-' {
			neg = true
			continue
		}
		if c < '0' || c > '9' {
			continue
		}
		n = n*10 + int64(c-'0')
	}
	if neg {
		n = -n
	}
	return n
}

// --- Index Management ---

func isDayIndexed(idxPath string, day int) bool {
	f, err := os.Open(idxPath)
	if err != nil {
		return false
	}
	defer f.Close()
	return checkIndex(f, day)
}

func checkIndex(f *os.File, day int) bool {
	var hdr [16]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return false
	}
	if string(hdr[0:4]) != IdxMagic {
		return false
	}
	version := binary.LittleEndian.Uint32(hdr[4:8])
	if version != IdxVersion {
		return false
	}

	count := binary.LittleEndian.Uint64(hdr[8:16])
	var row [26]byte
	for i := uint64(0); i < count; i++ {
		if _, err := io.ReadFull(f, row[:]); err != nil {
			return false
		}
		if int(binary.LittleEndian.Uint16(row[0:2])) == day {
			return true
		}
	}
	return false
}

func appendToIndex(idxPath string, day int, offset int64, length int, csum uint64) error {
	f, err := os.OpenFile(idxPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		return err
	}

	if stat.Size() == 0 {
		var hdr [16]byte
		copy(hdr[0:], IdxMagic)
		binary.LittleEndian.PutUint32(hdr[4:], IdxVersion)
		// count starts at 0, hdr[8:16] already zeroed
		if _, err := f.Write(hdr[:]); err != nil {
			return err
		}
	}

	// Read current count
	if _, err := f.Seek(8, io.SeekStart); err != nil {
		return err
	}
	var count uint64
	if err := binary.Read(f, binary.LittleEndian, &count); err != nil {
		return err
	}

	// Append row
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		return err
	}

	var row [26]byte
	binary.LittleEndian.PutUint16(row[0:], uint16(day))
	binary.LittleEndian.PutUint64(row[2:], uint64(offset))
	binary.LittleEndian.PutUint64(row[10:], uint64(length))
	binary.LittleEndian.PutUint64(row[18:], csum)
	if _, err := f.Write(row[:]); err != nil {
		return err
	}

	// Update count
	if _, err := f.Seek(8, io.SeekStart); err != nil {
		return err
	}
	return binary.Write(f, binary.LittleEndian, count+1)
}
