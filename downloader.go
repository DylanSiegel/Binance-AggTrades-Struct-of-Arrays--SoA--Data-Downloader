package main

import (
	"archive/zip"
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	HostData = "data.binance.vision"
	S3Prefix = "data/futures/um"
	DataSet  = "aggTrades"
)

// Sentinel error for 404-not-found from Binance.
var errNotFound = errors.New("not_found")

// httpClient is tuned for many concurrent downloads.
var httpClient = &http.Client{
	Timeout: 120 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 256,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	},
}

type dayJob struct {
	Symbol SymbolID
	Day    time.Time
}

// ingestSem limits concurrent heavy "ZIP decode + CSV parse + SoA encoding" work.
var ingestSem chan struct{}

func init() {
	n := MaxThreads / 2
	if n < 2 {
		n = 2
	}
	if n > 16 {
		n = 16
	}
	ingestSem = make(chan struct{}, n)
}

// runUpdater: builds a global work queue and processes it with a worker pool.
func runUpdater() {
	fmt.Println(">>> UNIVERSAL DATA UPDATER (TBV1, SoA, uncompressed) <<<")
	fmt.Printf("    Target Symbols: %d | MaxThreads: %d\n", len(TargetSymbols), MaxThreads)

	var jobs []dayJob
	totalPerSymbol := make(map[string]int)

	for _, sym := range TargetSymbols {
		missing := computeMissingDays(sym)
		name := SymbolName(sym)

		if len(missing) == 0 {
			fmt.Printf("\n[job] %s: Up to date.\n", name)
			continue
		}

		first := missing[0].Format("2006-01-02")
		last := missing[len(missing)-1].Format("2006-01-02")
		fmt.Printf("\n[job] %s: Queued %d missing days (%s .. %s)\n",
			name, len(missing), first, last)

		totalPerSymbol[name] = len(missing)
		for _, d := range missing {
			jobs = append(jobs, dayJob{Symbol: sym, Day: d})
		}
	}

	if len(jobs) == 0 {
		fmt.Println("\nAll symbols up to date.")
		return
	}

	workers := MaxThreads * 2
	if workers < 4 {
		workers = 4
	}
	if workers > len(jobs) {
		workers = len(jobs)
	}
	if workers > 64 {
		workers = 64
	}

	jobCh := make(chan dayJob, workers)
	resultCh := make(chan string, len(jobs))

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobCh {
				res := processDay(j.Symbol, j.Day)
				resultCh <- fmt.Sprintf("%s %s", SymbolName(j.Symbol), res)
			}
		}()
	}

	go func() {
		for _, j := range jobs {
			jobCh <- j
		}
		close(jobCh)
	}()

	go func() {
		wg.Wait()
		close(resultCh)
	}()

	statsPerSymbol := make(map[string]map[string]int)
	donePerSymbol := make(map[string]int)

	totalJobs := len(jobs)
	processed := 0

	for r := range resultCh {
		processed++

		parts := strings.SplitN(r, " ", 3)
		if len(parts) < 2 {
			continue
		}
		sym := parts[0]
		status := parts[1]

		if _, ok := statsPerSymbol[sym]; !ok {
			statsPerSymbol[sym] = make(map[string]int)
		}
		statsPerSymbol[sym][status]++
		donePerSymbol[sym]++

		if strings.HasPrefix(status, "error") {
			fmt.Printf("      ! %s\n", r)
		}

		if mod := donePerSymbol[sym] % 50; mod == 0 || donePerSymbol[sym] == totalPerSymbol[sym] {
			fmt.Printf("  [%s] %4d/%4d days done (last=%s)\n",
				sym, donePerSymbol[sym], totalPerSymbol[sym], status)
		}
		if mod := processed % 100; mod == 0 || processed == totalJobs {
			fmt.Printf("  [all] %d/%d days processed\n", processed, totalJobs)
		}
	}

	fmt.Println("\nSummary:")
	for _, sym := range TargetSymbols {
		name := SymbolName(sym)
		if stats, ok := statsPerSymbol[name]; ok {
			fmt.Printf("  [%s] %v\n", name, stats)
		}
	}
}

// computeMissingDays finds all days from last indexed date (or fallback) to yesterday
// that do not yet exist in the index for the given symbol.
func computeMissingDays(sym SymbolID) []time.Time {
	name := SymbolName(sym)

	start := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	if last, ok := latestIndexedDate(sym); ok {
		start = last.AddDate(0, 0, 1)
	}
	fallbackStart, err := time.Parse("2006-01-02", FallbackDt)
	if err == nil && start.Before(fallbackStart) {
		start = fallbackStart
	}
	end := time.Now().UTC().AddDate(0, 0, -1)

	if start.After(end) {
		return nil
	}

	days := int(end.Sub(start)/(24*time.Hour)) + 1
	if days < 0 {
		days = 0
	}
	missingDays := make([]time.Time, 0, days)

	for d := start; !d.After(end); d = d.AddDate(0, 0, 1) {
		y, m, day := d.Year(), int(d.Month()), d.Day()
		dirPath := CanonicalPath(BaseDir, name, fmt.Sprintf("%04d", y), fmt.Sprintf("%02d", m))
		idxPath := CanonicalPath(dirPath, "index.quantdev")

		if !isDayIndexed(idxPath, day) {
			missingDays = append(missingDays, d)
		}
	}
	return missingDays
}

// latestIndexedDate finds the latest (year, month, day) with data for a symbol.
func latestIndexedDate(sym SymbolID) (time.Time, bool) {
	name := SymbolName(sym)
	root := CanonicalPath(BaseDir, name)

	years, err := os.ReadDir(root)
	if err != nil {
		return time.Time{}, false
	}

	var ys []int
	for _, e := range years {
		if !e.IsDir() {
			continue
		}
		var y int
		if _, err := fmt.Sscanf(strings.TrimSpace(e.Name()), "%d", &y); err == nil {
			ys = append(ys, y)
		}
	}
	if len(ys) == 0 {
		return time.Time{}, false
	}
	sort.Ints(ys)

	for yi := len(ys) - 1; yi >= 0; yi-- {
		y := ys[yi]
		yPath := CanonicalPath(root, fmt.Sprintf("%04d", y))
		months, err := os.ReadDir(yPath)
		if err != nil {
			continue
		}

		var ms []int
		for _, mEntry := range months {
			if !mEntry.IsDir() {
				continue
			}
			var m int
			if _, err := fmt.Sscanf(strings.TrimSpace(mEntry.Name()), "%d", &m); err == nil {
				ms = append(ms, m)
			}
		}
		if len(ms) == 0 {
			continue
		}
		sort.Ints(ms)

		for mi := len(ms) - 1; mi >= 0; mi-- {
			m := ms[mi]
			dirPath := CanonicalPath(yPath, fmt.Sprintf("%02d", m))
			idxPath := CanonicalPath(dirPath, "index.quantdev")

			day, ok := maxDayInIndex(idxPath)
			if ok {
				return time.Date(y, time.Month(m), day, 0, 0, 0, 0, time.UTC), true
			}
		}
	}
	return time.Time{}, false
}

func maxDayInIndex(idxPath string) (int, bool) {
	f, err := os.Open(idxPath)
	if err != nil {
		return 0, false
	}
	defer f.Close()

	var hdr [16]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return 0, false
	}
	if string(hdr[0:4]) != IdxMagic {
		return 0, false
	}
	count := binary.LittleEndian.Uint64(hdr[8:16])

	var row [26]byte
	maxDay := 0
	for i := uint64(0); i < count; i++ {
		if _, err := io.ReadFull(f, row[:]); err != nil {
			break
		}
		d := int(binary.LittleEndian.Uint16(row[0:2]))
		if d > maxDay {
			maxDay = d
		}
	}
	if maxDay == 0 {
		return 0, false
	}
	return maxDay, true
}

func processDay(sym SymbolID, d time.Time) string {
	name := SymbolName(sym)

	y, m, day := d.Year(), int(d.Month()), d.Day()
	dateStr := d.Format("2006-01-02")

	dirPath := CanonicalPath(BaseDir, name, fmt.Sprintf("%04d", y), fmt.Sprintf("%02d", m))
	idxPath := CanonicalPath(dirPath, "index.quantdev")
	dataPath := CanonicalPath(dirPath, "data.quantdev")

	url := fmt.Sprintf("https://%s/%s/daily/%s/%s/%s-%s-%s.zip",
		HostData, S3Prefix, DataSet, name, name, DataSet, dateStr)

	tmpPath, err := downloadToTempFile(url)
	if err != nil {
		if errors.Is(err, errNotFound) {
			return "missing_on_exchange " + dateStr
		}
		return fmt.Sprintf("error_dl %s %v", dateStr, err)
	}
	defer os.Remove(tmpPath)

	bufs := ingestBufferPool.Get().(*IngestBuffers)
	bufs.Reset()
	defer ingestBufferPool.Put(bufs)

	blob, count, err := streamZipToTradeBlobFile(tmpPath, bufs)
	if err != nil {
		return fmt.Sprintf("error_parse %s %v", dateStr, err)
	}
	if count == 0 {
		return "empty " + dateStr
	}

	sum := sha256.Sum256(blob)
	cSum := binary.LittleEndian.Uint64(sum[:8])

	mu := GetDirLock(dirPath)
	mu.Lock()
	defer mu.Unlock()

	if isDayIndexed(idxPath, day) {
		return "skip_race " + dateStr
	}

	if err := os.MkdirAll(dirPath, 0o755); err != nil {
		return "error_mkdir " + dateStr
	}

	fData, err := os.OpenFile(dataPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return "error_io_data " + dateStr
	}

	stat, err := fData.Stat()
	if err != nil {
		_ = fData.Close()
		return "error_stat " + dateStr
	}
	offset := stat.Size()

	if _, err := fData.Write(blob); err != nil {
		_ = fData.Close()
		return "error_write " + dateStr
	}
	if err := fData.Sync(); err != nil {
		_ = fData.Close()
		return "error_sync " + dateStr
	}
	if err := fData.Close(); err != nil {
		return "error_close " + dateStr
	}

	if err := appendToIndex(idxPath, day, offset, len(blob), cSum); err != nil {
		return "error_idx " + dateStr
	}

	return "ok " + dateStr
}

// downloadToTempFile streams the response body into a temp file.
func downloadToTempFile(url string) (string, error) {
	var lastErr error

	for attempt := 0; attempt < 3; attempt++ {
		resp, err := httpClient.Get(url)
		if err != nil {
			lastErr = err
			time.Sleep(200 * time.Millisecond)
			continue
		}

		if resp.StatusCode == http.StatusNotFound {
			resp.Body.Close()
			return "", errNotFound
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
			time.Sleep(200 * time.Millisecond)
			continue
		}

		tmp, err := os.CreateTemp("", "binance-*.zip")
		if err != nil {
			resp.Body.Close()
			lastErr = err
			time.Sleep(200 * time.Millisecond)
			continue
		}

		_, err = io.Copy(tmp, resp.Body)
		resp.Body.Close()
		if err != nil {
			tmp.Close()
			os.Remove(tmp.Name())
			lastErr = err
			time.Sleep(200 * time.Millisecond)
			continue
		}

		if err := tmp.Close(); err != nil {
			os.Remove(tmp.Name())
			lastErr = err
			time.Sleep(200 * time.Millisecond)
			continue
		}

		return tmp.Name(), nil
	}

	if lastErr == nil {
		lastErr = fmt.Errorf("download_failed")
	}
	return "", lastErr
}

// TradeRow reflects one raw Binance aggTrades CSV row.
type TradeRow struct {
	AggID        uint64
	Price        float64
	Qty          float64
	FirstID      uint64
	LastID       uint64
	Time         int64
	IsBuyerMaker bool
}

// streamZipToTradeBlobFile parses the first CSV in the ZIP on disk and converts
// rows into a TBV1 blob.
func streamZipToTradeBlobFile(zipPath string, bufs *IngestBuffers) ([]byte, uint64, error) {
	ingestSem <- struct{}{}
	defer func() { <-ingestSem }()

	r, err := zip.OpenReader(zipPath)
	if err != nil {
		return nil, 0, err
	}
	defer r.Close()

	csvSeen := false

	for _, f := range r.File {
		if !strings.HasSuffix(f.Name, ".csv") {
			continue
		}
		if csvSeen {
			return nil, 0, fmt.Errorf("multiple CSV files in archive")
		}
		csvSeen = true

		if f.UncompressedSize64 > 0 {
			estRows := int(f.UncompressedSize64 / 50)
			if estRows < 1024 {
				estRows = 1024
			}
			bufs.EnsureCap(estRows)
		}

		rc, err := f.Open()
		if err != nil {
			return nil, 0, err
		}
		defer rc.Close()

		count := 0
		for row, err := range iterCSVTrades(rc) {
			if err != nil {
				return nil, 0, err
			}
			bufs.AggIDs = append(bufs.AggIDs, row.AggID)
			bufs.Prices = append(bufs.Prices, row.Price)
			bufs.Qtys = append(bufs.Qtys, row.Qty)
			bufs.FirstTradeID = append(bufs.FirstTradeID, row.FirstID)
			bufs.LastTradeID = append(bufs.LastTradeID, row.LastID)
			bufs.Times = append(bufs.Times, row.Time)
			bufs.BuyerMaker = append(bufs.BuyerMaker, row.IsBuyerMaker)
			count++
		}

		blob, err := encodeTradeBlock(bufs, count)
		if err != nil {
			return nil, 0, err
		}
		return blob, uint64(count), nil
	}

	if !csvSeen {
		return nil, 0, fmt.Errorf("no_csv")
	}
	return nil, 0, fmt.Errorf("unreachable")
}

// iterCSVTrades streams TradeRow + error from a CSV reader via iter.Seq2.
func iterCSVTrades(r io.Reader) iter.Seq2[TradeRow, error] {
	return func(yield func(TradeRow, error) bool) {
		scanner := bufio.NewScanner(r)
		buf := make([]byte, 0, 1024*1024)
		scanner.Buffer(buf, 10*1024*1024)

		firstLine := true
		const scalar = 1e-8

		for scanner.Scan() {
			line := scanner.Bytes()
			line = bytes.TrimSpace(line)
			if len(line) == 0 {
				continue
			}

			if firstLine {
				firstLine = false
				if line[0] < '0' || line[0] > '9' {
					continue // header
				}
			}

			if bytes.Count(line, []byte{','}) < 6 {
				continue
			}

			var row TradeRow
			start, col := 0, 0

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
				case 0:
					row.AggID = uint64(fastParseInt(field))
				case 1:
					row.Price = float64(fastParseFixed(field)) * scalar
				case 2:
					rawQ := fastParseFixed(field)
					if rawQ < 0 {
						rawQ = -rawQ
					}
					row.Qty = float64(rawQ) * scalar
				case 3:
					row.FirstID = uint64(fastParseInt(field))
				case 4:
					row.LastID = uint64(fastParseInt(field))
				case 5:
					row.Time = fastParseInt(field)
				case 6:
					if len(field) > 0 {
						c := field[0]
						if c == 't' || c == 'T' {
							row.IsBuyerMaker = true
						}
					}
				}

				col++
			}

			if !yield(row, nil) {
				return
			}
		}
		if err := scanner.Err(); err != nil {
			yield(TradeRow{}, err)
		}
	}
}

// fastParseFixed parses "123.456" into 12345600 (scaled 1e8).
// Assumes valid input format from Binance.
func fastParseFixed(b []byte) int64 {
	var val int64
	var power int = 8

	i := 0
	neg := false
	if len(b) > 0 && b[0] == '-' {
		neg = true
		i++
	}

	for ; i < len(b); i++ {
		c := b[i]
		if c == '.' {
			i++
			break
		}
		val = val*10 + int64(c-'0')
	}

	for ; i < len(b); i++ {
		val = val*10 + int64(b[i]-'0')
		power--
	}

	for power > 0 {
		val *= 10
		power--
	}

	if neg {
		return -val
	}
	return val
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

// --- Index management ---

func isDayIndexed(idxPath string, day int) bool {
	f, err := os.Open(idxPath)
	if err != nil {
		return false
	}
	defer f.Close()

	var hdr [16]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return false
	}
	if string(hdr[0:4]) != IdxMagic {
		return false
	}
	count := binary.LittleEndian.Uint64(hdr[8:16])

	var row [26]byte
	for i := uint64(0); i < count; i++ {
		if _, err := io.ReadFull(f, row[:]); err != nil {
			break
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

	var count uint64
	if stat.Size() == 0 {
		var hdr [16]byte
		copy(hdr[0:], IdxMagic)
		binary.LittleEndian.PutUint32(hdr[4:], IdxVersion)
		if _, err := f.Write(hdr[:]); err != nil {
			return err
		}
	} else {
		if _, err := f.Seek(8, io.SeekStart); err != nil {
			return err
		}
		if err := binary.Read(f, binary.LittleEndian, &count); err != nil {
			return err
		}
	}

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

	if err := f.Sync(); err != nil {
		return err
	}

	if _, err := f.Seek(8, io.SeekStart); err != nil {
		return err
	}
	if err := binary.Write(f, binary.LittleEndian, count+1); err != nil {
		return err
	}
	return f.Sync()
}
