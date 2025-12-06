package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sync"
	"unsafe"
)

// --- Memory Pools (Zero-Allocation Hot Path) ---

type IngestBuffers struct {
	Ts, Ps []int64
	Qs     []uint64
	Ms     []uint16
	Buys   []bool
	// Scratch buffers for delta compression
	TDeltas  []int32
	PDeltas  []int64
	QIDs     []uint32
	SideBits []byte
}

var ingestBufferPool = sync.Pool{
	New: func() any {
		const c = 1_000_000 // Capacity for one large day
		return &IngestBuffers{
			Ts:      make([]int64, 0, c),
			Ps:      make([]int64, 0, c),
			Qs:      make([]uint64, 0, c),
			Ms:      make([]uint16, 0, c),
			Buys:    make([]bool, 0, c),
			TDeltas: make([]int32, GNCChunkSize),
			PDeltas: make([]int64, GNCChunkSize),
			QIDs:    make([]uint32, GNCChunkSize),
			SideBits: make([]byte,
				(GNCChunkSize+7)/8),
		}
	},
}

func (b *IngestBuffers) Reset() {
	b.Ts = b.Ts[:0]
	b.Ps = b.Ps[:0]
	b.Qs = b.Qs[:0]
	b.Ms = b.Ms[:0]
	b.Buys = b.Buys[:0]
	// Scratch arrays are reused as-is; they are always fully overwritten.
}

// DayColumns is the SoA representation of a single day's trades.
type DayColumns struct {
	Count int

	Times   []int64
	Prices  []float64
	Qtys    []float64
	Sides   []int8   // +1 buy, -1 sell
	Matches []uint16 // number of underlying trades (aggTrade expansion)

	// Helpers for inflation
	ScratchQtyDict      []float64
	ScratchChunkOffsets []uint32
}

var DayColumnPool = sync.Pool{
	New: func() any {
		return &DayColumns{
			Times:               make([]int64, 0, 1_500_000),
			Prices:              make([]float64, 0, 1_500_000),
			Qtys:                make([]float64, 0, 1_500_000),
			Sides:               make([]int8, 0, 1_500_000),
			Matches:             make([]uint16, 0, 1_500_000),
			ScratchQtyDict:      make([]float64, 0, 4096),
			ScratchChunkOffsets: make([]uint32, 0, 128),
		}
	},
}

func (c *DayColumns) Reset() {
	c.Count = 0
	c.Times = c.Times[:0]
	c.Prices = c.Prices[:0]
	c.Qtys = c.Qtys[:0]
	c.Sides = c.Sides[:0]
	c.Matches = c.Matches[:0]
	c.ScratchQtyDict = c.ScratchQtyDict[:0]
	c.ScratchChunkOffsets = c.ScratchChunkOffsets[:0]
}

// --- Encoding Logic (Compression) ---
//
// Layout:
//
// Header (32 bytes total):
//   [0:4]   GNCMagic ("GNC3")
//   [4:8]   totalRows (uint32)
//   [8:16]  baseTime (uint64)   -- first Ts[0] for the whole file
//   [16:24] basePrice (uint64)  -- first Ps[0] (fixed-point)
//   [24:32] footerOffset (uint64) -- byte offset of footer from start of blob
//
// Then: sequence of chunks, each:
//   Chunk header (18 bytes):
//     [0:2]   n (uint16)           -- number of rows in chunk
//     [2:10]  chunkBaseT (uint64)  -- first timestamp in chunk
//     [10:18] chunkBaseP (uint64)  -- first price in chunk (fixed-point)
//   Followed by vectors:
//     int32[n]   time deltas
//     int64[n]   price deltas
//     uint32[n]  qty IDs (index into dictionary)
//     uint16[n]  matches (expansion count)
//     bytes[ceil(n/8)] side bits (1 = buy, 0 = sell)
//
// Footer:
//   [0:4]   dictLen (uint32)
//   [4:4+8*dictLen] dict values (uint64 fixed-point qty)
//   [..]    chunkCount (uint32)
//   [..]    chunkOffsets[chunkCount] (uint32 each)
//
// footerOffset points to the start of dictLen in the footer.

func encodeGNC(bufs *IngestBuffers, count int) ([]byte, uint64, error) {
	if count == 0 {
		return nil, 0, nil
	}
	var buf bytes.Buffer
	buf.Grow(count * 20) // Heuristic size estimation

	baseTime := bufs.Ts[0]
	basePrice := bufs.Ps[0]

	// File Header
	buf.WriteString(GNCMagic)
	var scratch [8]byte
	binary.LittleEndian.PutUint32(scratch[:4], uint32(count))
	buf.Write(scratch[:4])
	binary.LittleEndian.PutUint64(scratch[:], uint64(baseTime))
	buf.Write(scratch[:])
	binary.LittleEndian.PutUint64(scratch[:], uint64(basePrice))
	buf.Write(scratch[:])

	// Placeholder for Footer Offset
	footerPos := buf.Len()
	buf.Write(make([]byte, 8))

	qtyDict := make(map[uint64]uint32, 4096)
	var dictLog []uint64
	var chunkOffsets []uint32

	// Chunk Loop
	for i := 0; i < count; i += GNCChunkSize {
		end := i + GNCChunkSize
		if end > count {
			end = count
		}
		chunkOffsets = append(chunkOffsets, uint32(buf.Len()))
		if err := encodeChunk(&buf, bufs, i, end, qtyDict, &dictLog); err != nil {
			return nil, 0, err
		}
	}

	// Footer (Dictionary + Offsets)
	footerStart := buf.Len()
	binary.LittleEndian.PutUint32(scratch[:4], uint32(len(dictLog)))
	buf.Write(scratch[:4])
	for _, q := range dictLog {
		binary.LittleEndian.PutUint64(scratch[:], q)
		buf.Write(scratch[:])
	}
	binary.LittleEndian.PutUint32(scratch[:4], uint32(len(chunkOffsets)))
	buf.Write(scratch[:4])
	for _, off := range chunkOffsets {
		binary.LittleEndian.PutUint32(scratch[:4], off)
		buf.Write(scratch[:4])
	}

	// Update Footer Offset
	final := buf.Bytes()
	binary.LittleEndian.PutUint64(final[footerPos:], uint64(footerStart))
	return final, uint64(count), nil
}

func encodeChunk(
	w *bytes.Buffer,
	bufs *IngestBuffers,
	start, end int,
	dict map[uint64]uint32,
	log *[]uint64,
) error {
	n := end - start
	ts := bufs.Ts[start:end]
	ps := bufs.Ps[start:end]
	qs := bufs.Qs[start:end]
	ms := bufs.Ms[start:end]
	buys := bufs.Buys[start:end]

	tD := bufs.TDeltas[:n]
	pD := bufs.PDeltas[:n]
	qIDs := bufs.QIDs[:n]
	sBits := bufs.SideBits[:(n+7)/8]

	for k := range sBits {
		sBits[k] = 0
	}

	chunkBaseT := ts[0]
	chunkBaseP := ps[0]
	var lastT, lastP int64 = chunkBaseT, chunkBaseP

	tD[0], pD[0] = 0, 0

	getQtyID := func(q uint64) uint32 {
		if id, ok := dict[q]; ok {
			return id
		}
		id := uint32(len(*log))
		dict[q] = id
		*log = append(*log, q)
		return id
	}

	qIDs[0] = getQtyID(qs[0])
	if buys[0] {
		sBits[0] |= 1
	}

	for i := 1; i < n; i++ {
		dt := ts[i] - lastT
		dp := ps[i] - lastP
		if dt > 2147483647 || dt < -2147483648 {
			return fmt.Errorf("time delta overflow")
		}
		tD[i] = int32(dt)
		lastT = ts[i]
		pD[i] = dp
		lastP = ps[i]
		qIDs[i] = getQtyID(qs[i])
		if buys[i] {
			sBits[i/8] |= (1 << (i % 8))
		}
	}

	// Chunk Header
	var chHead [18]byte
	binary.LittleEndian.PutUint16(chHead[0:], uint16(n))
	binary.LittleEndian.PutUint64(chHead[2:], uint64(chunkBaseT))
	binary.LittleEndian.PutUint64(chHead[10:], uint64(chunkBaseP))
	w.Write(chHead[:])

	// Write Compressed Vectors
	w.Write(unsafeBytes(tD))
	w.Write(unsafeBytes(pD))
	w.Write(unsafeBytes(qIDs))
	w.Write(unsafeBytes(ms))
	w.Write(sBits)

	return nil
}

// --- Inflation (Decompression / Structural Verification) ---
//
// This version is designed to be:
//   - Strict enough to catch structural corruption,
//   - Exactly compatible with encodeGNC / encodeChunk,
//   - Safe w.r.t. bounds (no panics on bad data).
//
// If it returns (n, true), we know:
//   - Header & footer are consistent,
//   - Chunk offsets are sane and sorted,
//   - All chunk headers & vectors fit within the blob,
//   - The sum of chunk row counts equals header.totalRows,
//   - We successfully reconstructed all columns.

func inflateGNCToColumns(rawBlob []byte, cols *DayColumns) (int, bool) {
	// ----- 1. Header checks -----
	if len(rawBlob) < 32 {
		return 0, false
	}
	if string(rawBlob[0:4]) != GNCMagic {
		return 0, false
	}

	totalRows := int(binary.LittleEndian.Uint32(rawBlob[4:8]))
	if totalRows < 0 {
		return 0, false
	}

	footerOffset := binary.LittleEndian.Uint64(rawBlob[24:32])
	if footerOffset < 32 || footerOffset > uint64(len(rawBlob)) {
		return 0, false
	}

	footer := rawBlob[footerOffset:]
	if len(footer) < 8 {
		// Need at least dictLen (4) + chunkCount (4)
		return 0, false
	}

	// ----- 2. Dictionary & chunk offsets -----
	dictLen := binary.LittleEndian.Uint32(footer[0:4])
	pos := uint64(4)

	// Check dictionary region
	dictBytes := uint64(dictLen) * 8
	if pos+dictBytes+4 > uint64(len(footer)) {
		// +4 for chunkCount
		return 0, false
	}

	// Ensure ScratchQtyDict capacity
	if cap(cols.ScratchQtyDict) < int(dictLen) {
		cols.ScratchQtyDict = make([]float64, 0, int(dictLen))
	}
	qtyDict := cols.ScratchQtyDict[:dictLen]

	// Parse dictionary
	for i := uint32(0); i < dictLen; i++ {
		start := pos + uint64(i)*8
		qRaw := binary.LittleEndian.Uint64(footer[start : start+8])
		qtyDict[i] = float64(qRaw) / QtScale
	}
	pos += dictBytes

	// chunkCount
	if pos+4 > uint64(len(footer)) {
		return 0, false
	}
	chunkCount := binary.LittleEndian.Uint32(footer[pos : pos+4])
	pos += 4

	// chunkOffsets array
	offsetBytes := uint64(chunkCount) * 4
	if pos+offsetBytes > uint64(len(footer)) {
		return 0, false
	}

	if cap(cols.ScratchChunkOffsets) < int(chunkCount) {
		cols.ScratchChunkOffsets = make([]uint32, 0, int(chunkCount))
	}
	chunkOffsets := cols.ScratchChunkOffsets[:chunkCount]

	for i := uint32(0); i < chunkCount; i++ {
		start := pos + uint64(i)*4
		off := binary.LittleEndian.Uint32(footer[start : start+4])
		chunkOffsets[i] = off
	}

	if chunkCount == 0 {
		if totalRows != 0 {
			return 0, false
		}
		cols.Reset()
		return 0, true
	}

	// ----- 3. Validate chunk offsets & compute total rows from chunks -----
	var rowsSeen int
	prevOff := uint32(0)
	for i := uint32(0); i < chunkCount; i++ {
		off := chunkOffsets[i]

		// Must be within [32, footerOffset)
		if off < 32 || uint64(off) >= footerOffset {
			return 0, false
		}
		if i > 0 && off <= prevOff {
			// Must be strictly increasing
			return 0, false
		}
		prevOff = off

		// Each chunk must have at least 2 bytes for n
		if uint64(off)+2 > footerOffset {
			return 0, false
		}
		n := int(binary.LittleEndian.Uint16(rawBlob[off : off+2]))
		if n <= 0 {
			return 0, false
		}
		rowsSeen += n
		if rowsSeen > totalRows {
			return 0, false
		}
	}

	if rowsSeen != totalRows {
		return 0, false
	}

	// ----- 4. Allocate DayColumns capacity -----
	if cap(cols.Times) < totalRows {
		cols.Times = make([]int64, totalRows)
		cols.Prices = make([]float64, totalRows)
		cols.Qtys = make([]float64, totalRows)
		cols.Sides = make([]int8, totalRows)
		cols.Matches = make([]uint16, totalRows)
	}
	cols.Times = cols.Times[:totalRows]
	cols.Prices = cols.Prices[:totalRows]
	cols.Qtys = cols.Qtys[:totalRows]
	cols.Sides = cols.Sides[:totalRows]
	cols.Matches = cols.Matches[:totalRows]

	// ----- 5. Decode each chunk with strict bounds -----
	const chunkHeaderSize = 18
	writePtr := 0

	for i := int(uint32(0)); i < int(chunkCount); i++ {
		startOff := int(chunkOffsets[i])
		endOff := int(footerOffset)
		if i+1 < int(chunkCount) {
			next := int(chunkOffsets[i+1])
			if next <= startOff {
				return 0, false
			}
			if next < endOff {
				endOff = next
			}
		}
		if startOff < 0 || endOff > len(rawBlob) || startOff+chunkHeaderSize > endOff {
			return 0, false
		}

		chunk := rawBlob[startOff:endOff]
		n := int(binary.LittleEndian.Uint16(chunk[0:2]))
		if n <= 0 {
			return 0, false
		}

		// Base values
		lastT := int64(binary.LittleEndian.Uint64(chunk[2:10]))
		lastP := int64(binary.LittleEndian.Uint64(chunk[10:18]))

		// Vector offsets (relative to chunk start)
		pTime := chunkHeaderSize
		pPrice := pTime + n*4
		pQty := pPrice + n*8
		pMatches := pQty + n*4
		pSide := pMatches + n*2
		sideBytesLen := (n + 7) / 8

		needLen := pSide + sideBytesLen
		if needLen > len(chunk) {
			return 0, false
		}

		// Zero-copy views into the chunk
		tDeltas := unsafe.Slice((*int32)(unsafe.Pointer(&chunk[pTime])), n)
		pDeltas := unsafe.Slice((*int64)(unsafe.Pointer(&chunk[pPrice])), n)
		qIDs := unsafe.Slice((*uint32)(unsafe.Pointer(&chunk[pQty])), n)
		ms := unsafe.Slice((*uint16)(unsafe.Pointer(&chunk[pMatches])), n)
		sideBytes := chunk[pSide : pSide+sideBytesLen]

		// Decode rows
		for j := 0; j < n; j++ {
			lastT += int64(tDeltas[j])
			lastP += pDeltas[j]

			idx := writePtr + j
			cols.Times[idx] = lastT
			cols.Prices[idx] = float64(lastP) / PxScale

			qID := qIDs[j]
			if int(qID) < len(qtyDict) {
				cols.Qtys[idx] = qtyDict[qID]
			} else {
				cols.Qtys[idx] = 0
			}

			bit := (sideBytes[j/8] >> (j % 8)) & 1
			if bit == 1 {
				cols.Sides[idx] = +1
			} else {
				cols.Sides[idx] = -1
			}

			cols.Matches[idx] = ms[j]
		}

		writePtr += n
	}

	if writePtr != totalRows {
		return 0, false
	}

	cols.Count = totalRows
	return totalRows, true
}

// --- Helpers ---

func unsafeBytes[T any](s []T) []byte {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Slice(
		(*byte)(unsafe.Pointer(unsafe.SliceData(s))),
		len(s)*int(unsafe.Sizeof(*new(T))),
	)
}
