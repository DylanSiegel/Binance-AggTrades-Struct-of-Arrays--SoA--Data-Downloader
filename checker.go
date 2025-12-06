package main

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"text/tabwriter"

	"iter"
)

// runCheck prints a per-symbol integrity summary.
// This is a *fast* structural check:
//   - validates index headers
//   - for each blob, checks:
//   - offset+length within data file
//   - GNC3 magic
//   - footerOffset within the blob and within the file
//   - reads row-count from header and accumulates it
//
// It does NOT recompute SHA-256 over the entire blob (that was already
// done at write-time in the updater).
func runCheck() {
	fmt.Println(">>> DATA INTEGRITY REPORT <<<")
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "SYMBOL\tFILES\tROWS\tSIZE(MB)\tSTATUS")
	fmt.Fprintln(w, "------\t-----\t----\t--------\t------")

	for _, sym := range TargetSymbols {
		checkSymbol(sym, w)
	}
	_ = w.Flush()
}

// iterFiles yields all data.quantdev files under root.
func iterFiles(root string) iter.Seq[string] {
	return func(yield func(string) bool) {
		_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				// Skip unreadable subtrees.
				return nil
			}
			if !d.IsDir() && d.Name() == "data.quantdev" {
				if !yield(path) {
					// Early stop requested.
					return fmt.Errorf("stop")
				}
			}
			return nil
		})
	}
}

func checkSymbol(sym string, w *tabwriter.Writer) {
	root := filepath.Join(BaseDir, sym)

	var files []string
	for f := range iterFiles(root) {
		files = append(files, f)
	}
	sort.Strings(files)

	var totalRows int64
	var size int64
	errors := 0
	printed := 0
	const maxPrint = 3

	for _, fPath := range files {
		fi, err := os.Stat(fPath)
		if err != nil {
			errors++
			if printed < maxPrint {
				fmt.Printf("  [%s] stat error for %s: %v\n", sym, fPath, err)
				printed++
			}
			continue
		}
		dataSize := fi.Size()
		size += dataSize

		idxPath := filepath.Join(filepath.Dir(fPath), "index.quantdev")
		rows, err := verifyFileFast(fPath, idxPath, dataSize)
		if err != nil {
			errors++
			if printed < maxPrint {
				fmt.Printf("  [%s] %s: %v\n", sym, fPath, err)
				printed++
			}
		}
		totalRows += rows
	}

	status := "OK"
	if errors > 0 {
		status = fmt.Sprintf("ERR: %d files", errors)
	}

	fmt.Fprintf(w, "%s\t%d\t%d\t%.2f\t%s\n",
		sym, len(files), totalRows, float64(size)/1024/1024, status)
}

// verifyFileFast checks a single (data, index) pair and returns the number of rows
// if the file passes index + header validation.
//
// It does NOT read whole blobs. For each index row it:
//   - ensures offset+length are inside the data file
//   - reads 32-byte GNC3 header at offset via ReadAt
//   - checks magic and footerOffset consistency
//   - reads row-count from header and adds it to total
func verifyFileFast(dataPath, idxPath string, dataSize int64) (int64, error) {
	// 1. Open & validate index header.
	fIdx, err := os.Open(idxPath)
	if err != nil {
		return 0, err
	}
	defer fIdx.Close()

	var hdr [16]byte
	if _, err := io.ReadFull(fIdx, hdr[:]); err != nil {
		return 0, fmt.Errorf("index header: %w", err)
	}
	if string(hdr[0:4]) != IdxMagic {
		return 0, fmt.Errorf("index magic mismatch")
	}
	version := binary.LittleEndian.Uint32(hdr[4:8])
	if version != IdxVersion {
		return 0, fmt.Errorf("index version mismatch: %d", version)
	}
	count := binary.LittleEndian.Uint64(hdr[8:16])

	// 2. Open data file once.
	fData, err := os.Open(dataPath)
	if err != nil {
		return 0, err
	}
	defer fData.Close()

	const maxInt64 = ^uint64(0) >> 1
	var rowsInFile int64
	var idxRow [26]byte
	var blobHdr [32]byte

	for i := uint64(0); i < count; i++ {
		if _, err := io.ReadFull(fIdx, idxRow[:]); err != nil {
			return rowsInFile, fmt.Errorf("index row %d: %w", i, err)
		}

		day := binary.LittleEndian.Uint16(idxRow[0:2])
		rawOffset := binary.LittleEndian.Uint64(idxRow[2:10])
		rawLen := binary.LittleEndian.Uint64(idxRow[10:18])

		if rawLen < 32 {
			return rowsInFile, fmt.Errorf("day %d row %d: length too small (%d)", day, i, rawLen)
		}
		if rawOffset > maxInt64 {
			return rowsInFile, fmt.Errorf("day %d row %d: offset too large (%d)", day, i, rawOffset)
		}

		offset := int64(rawOffset)
		end := offset + int64(rawLen)
		if end < offset || end > dataSize {
			return rowsInFile, fmt.Errorf("day %d row %d: offset+length out of range (off=%d len=%d file=%d)",
				day, i, offset, rawLen, dataSize)
		}

		// Read only the first 32 bytes of the blob: GNC3 header.
		if _, err := fData.ReadAt(blobHdr[:], offset); err != nil {
			return rowsInFile, fmt.Errorf("day %d row %d: read header: %w", day, i, err)
		}

		// Validate header + footer offset.
		rows, ok := lightGNCHeaderCheckWithBounds(blobHdr[:], rawLen, dataSize, offset)
		if !ok {
			return rowsInFile, fmt.Errorf("day %d row %d: corrupt_gnc_header", day, i)
		}
		rowsInFile += int64(rows)
	}
	return rowsInFile, nil
}

// lightGNCHeaderCheckWithBounds validates the coarse GNC3 header and footer offset
// using only the 32-byte header plus blob length and file bounds:
//
//   - magic == "GNC3"
//   - footerOffset >= 32 (must be after header)
//   - footerOffset + 8 <= blobLen (enough room for dictLen+chunkCount minimum)
//   - offset + footerOffset + 8 <= fileSize
//
// It returns the row count from the header if OK.
func lightGNCHeaderCheckWithBounds(
	hdr []byte,
	blobLen uint64,
	fileSize int64,
	blobOffset int64,
) (rows uint32, ok bool) {
	if len(hdr) < 32 {
		return 0, false
	}
	if string(hdr[0:4]) != GNCMagic {
		return 0, false
	}
	rows = binary.LittleEndian.Uint32(hdr[4:8])

	footerOffset := binary.LittleEndian.Uint64(hdr[24:32])

	// Footer offset must be within the blob and after the 32-byte header.
	if footerOffset < 32 || footerOffset+8 > blobLen {
		return 0, false
	}
	// Also ensure footer region lies within the data file.
	footerFilePos := blobOffset + int64(footerOffset+8)
	if footerFilePos < blobOffset || footerFilePos > fileSize {
		return 0, false
	}
	return rows, true
}
