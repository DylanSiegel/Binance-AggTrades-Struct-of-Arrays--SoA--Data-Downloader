package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
)

func runCheck() {
	fmt.Println(">>> DATA INTEGRITY REPORT (TBV1 SoA) <<<")
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "SYMBOL\tFILES\tROWS\tSIZE(MB)\tSTATUS")
	fmt.Fprintln(w, "------\t-----\t----\t--------\t------")

	for _, sym := range TargetSymbols {
		checkSymbol(sym, w)
	}
	_ = w.Flush()
}

func checkSymbol(sym SymbolID, w *tabwriter.Writer) {
	name := SymbolName(sym)
	root := CanonicalPath(BaseDir, name)

	entries, err := os.ReadDir(root)
	if err != nil {
		fmt.Fprintf(w, "%s\t0\t0\t0.00\tERR: %v\n", name, err)
		return
	}

	seen := make(map[string]string)
	ambiguous := false

	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		clean := strings.TrimSpace(e.Name())
		if existing, ok := seen[clean]; ok {
			fmt.Printf("WARNING: Ambiguous directory for %s: '%s' vs '%s'\n",
				name, existing, e.Name())
			ambiguous = true
		}
		seen[clean] = e.Name()
	}

	var totalRows int64
	var size int64
	errors := 0
	filesCount := 0

	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			fmt.Printf("  [%s] walk error at %s: %v\n", name, path, err)
			return nil
		}
		if !d.IsDir() && d.Name() == "data.quantdev" {
			filesCount++

			fi, err := d.Info()
			if err == nil {
				size += fi.Size()
				idxPath := filepath.Join(filepath.Dir(path), "index.quantdev")
				rows, err := verifyFileFast(path, idxPath, fi.Size())
				if err != nil {
					errors++
					if errors <= 3 {
						fmt.Printf("  [%s] %s: %v\n", name, path, err)
					}
				}
				totalRows += rows
			}
		}
		return nil
	})

	status := "OK"
	if ambiguous {
		status = "WARN: Dir Dupe"
	}
	if errors > 0 {
		status = fmt.Sprintf("ERR: %d files", errors)
	}

	fmt.Fprintf(w, "%s\t%d\t%d\t%.2f\t%s\n",
		name, filesCount, totalRows, float64(size)/1024/1024, status)
}

// verifyFileFast validates the index/data.quantdev pair and returns row count.
func verifyFileFast(dataPath, idxPath string, dataSize int64) (int64, error) {
	fIdx, err := os.Open(idxPath)
	if err != nil {
		return 0, err
	}
	defer fIdx.Close()

	// IMPORTANT: index header is 16 bytes, not TBHdrSize.
	var hdr [16]byte
	if _, err := io.ReadFull(fIdx, hdr[:]); err != nil {
		return 0, fmt.Errorf("index header: %w", err)
	}
	if string(hdr[0:4]) != IdxMagic {
		return 0, fmt.Errorf("index magic mismatch")
	}
	count := binary.LittleEndian.Uint64(hdr[8:16])

	fData, err := os.Open(dataPath)
	if err != nil {
		return 0, err
	}
	defer fData.Close()

	var rowsInFile int64
	var idxRow [26]byte
	var blobHdr [TBHdrSize]byte

	prevEnd := int64(0)
	seenDays := make(map[uint16]bool)

	for i := uint64(0); i < count; i++ {
		if _, err := io.ReadFull(fIdx, idxRow[:]); err != nil {
			return rowsInFile, fmt.Errorf("index row %d: %w", i, err)
		}

		day := binary.LittleEndian.Uint16(idxRow[0:2])
		rawOffset := binary.LittleEndian.Uint64(idxRow[2:10])
		rawLen := binary.LittleEndian.Uint64(idxRow[10:18])

		if seenDays[day] {
			return rowsInFile, fmt.Errorf("duplicate day %d in index", day)
		}
		seenDays[day] = true

		offset := int64(rawOffset)
		blobLen := int64(rawLen)

		if offset < prevEnd {
			return rowsInFile, fmt.Errorf("overlap/out-of-order: day %d starts at %d, prev ended at %d", day, offset, prevEnd)
		}
		prevEnd = offset + blobLen

		if prevEnd > dataSize {
			return rowsInFile, fmt.Errorf("day %d beyond EOF", day)
		}
		if rawLen < TBHdrSize {
			return rowsInFile, fmt.Errorf("day %d blob too small for header", day)
		}
		const maxBlobLen = 1 << 40 // 1 TiB sanity guard
		if rawLen > maxBlobLen {
			return rowsInFile, fmt.Errorf("day %d blob length insane: %d", day, rawLen)
		}

		if _, err := fData.ReadAt(blobHdr[:], offset); err != nil {
			return rowsInFile, fmt.Errorf("day %d read header: %w", day, err)
		}

		rows, ok := lightTBHeaderCheck(blobHdr[:], rawLen)
		if !ok {
			return rowsInFile, fmt.Errorf("day %d corrupt TBV1 header", day)
		}
		rowsInFile += int64(rows)
	}
	return rowsInFile, nil
}
