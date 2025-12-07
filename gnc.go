package main

import (
	"encoding/binary"
	"fmt"
	"sync"
	"unsafe"
)

// --- Ingest Buffers (per-day, before we encode the SoA blob) ---

type IngestBuffers struct {
	AggIDs       []uint64
	Prices       []float64
	Qtys         []float64
	FirstTradeID []uint64
	LastTradeID  []uint64
	Times        []int64
	BuyerMaker   []bool
}

var ingestBufferPool = sync.Pool{
	New: func() any {
		const c = 1 << 20 // default capacity (~1M rows) for smaller days
		return &IngestBuffers{
			AggIDs:       make([]uint64, 0, c),
			Prices:       make([]float64, 0, c),
			Qtys:         make([]float64, 0, c),
			FirstTradeID: make([]uint64, 0, c),
			LastTradeID:  make([]uint64, 0, c),
			Times:        make([]int64, 0, c),
			BuyerMaker:   make([]bool, 0, c),
		}
	},
}

func (b *IngestBuffers) Reset() {
	b.AggIDs = b.AggIDs[:0]
	b.Prices = b.Prices[:0]
	b.Qtys = b.Qtys[:0]
	b.FirstTradeID = b.FirstTradeID[:0]
	b.LastTradeID = b.LastTradeID[:0]
	b.Times = b.Times[:0]
	b.BuyerMaker = b.BuyerMaker[:0]
}

// EnsureCap ensures all backing slices have at least capacity n.
func (b *IngestBuffers) EnsureCap(n int) {
	if n <= 0 {
		return
	}
	if cap(b.AggIDs) < n {
		b.AggIDs = make([]uint64, 0, n)
	}
	if cap(b.Prices) < n {
		b.Prices = make([]float64, 0, n)
	}
	if cap(b.Qtys) < n {
		b.Qtys = make([]float64, 0, n)
	}
	if cap(b.FirstTradeID) < n {
		b.FirstTradeID = make([]uint64, 0, n)
	}
	if cap(b.LastTradeID) < n {
		b.LastTradeID = make([]uint64, 0, n)
	}
	if cap(b.Times) < n {
		b.Times = make([]int64, 0, n)
	}
	if cap(b.BuyerMaker) < n {
		b.BuyerMaker = make([]bool, 0, n)
	}
}

// --- On-disk SoA header representation ---

type tbHeader struct {
	Rows     uint64
	OffAgg   uint32
	OffPrice uint32
	OffQty   uint32
	OffFirst uint32
	OffLast  uint32
	OffTime  uint32
	OffBits  uint32
	BitWords uint64
}

// parseTBHeader validates header + bounds and returns layout info.
func parseTBHeader(hdr []byte, blobLen uint64) (tbHeader, error) {
	var h tbHeader
	if len(hdr) < TBHdrSize {
		return h, fmt.Errorf("header too short")
	}
	if string(hdr[0:4]) != TBMagic {
		return h, fmt.Errorf("magic mismatch")
	}
	v := binary.LittleEndian.Uint32(hdr[4:8])
	if v != TBVersion {
		return h, fmt.Errorf("version mismatch: %d", v)
	}

	rows := binary.LittleEndian.Uint64(hdr[8:16])
	if rows == 0 {
		return h, fmt.Errorf("zero rows")
	}
	h.Rows = rows
	h.OffAgg = binary.LittleEndian.Uint32(hdr[16:20])
	h.OffPrice = binary.LittleEndian.Uint32(hdr[20:24])
	h.OffQty = binary.LittleEndian.Uint32(hdr[24:28])
	h.OffFirst = binary.LittleEndian.Uint32(hdr[28:32])
	h.OffLast = binary.LittleEndian.Uint32(hdr[32:36])
	h.OffTime = binary.LittleEndian.Uint32(hdr[36:40])
	h.OffBits = binary.LittleEndian.Uint32(hdr[40:44])

	if blobLen < uint64(TBHdrSize) {
		return h, fmt.Errorf("blob too small")
	}

	offs := []uint32{
		h.OffAgg, h.OffPrice, h.OffQty,
		h.OffFirst, h.OffLast, h.OffTime, h.OffBits,
	}
	for _, off := range offs {
		if off < TBHdrSize {
			return h, fmt.Errorf("offset %d < header size", off)
		}
		if off%CacheLine != 0 {
			return h, fmt.Errorf("offset %d not %d-byte aligned", off, CacheLine)
		}
	}

	validateCol := func(off uint32, elemSize uint64) error {
		end := uint64(off) + rows*elemSize
		if end > blobLen {
			return fmt.Errorf("column out of range (off=%d)", off)
		}
		return nil
	}

	if err := validateCol(h.OffAgg, 8); err != nil {
		return h, err
	}
	if err := validateCol(h.OffPrice, 8); err != nil {
		return h, err
	}
	if err := validateCol(h.OffQty, 8); err != nil {
		return h, err
	}
	if err := validateCol(h.OffFirst, 8); err != nil {
		return h, err
	}
	if err := validateCol(h.OffLast, 8); err != nil {
		return h, err
	}
	if err := validateCol(h.OffTime, 8); err != nil {
		return h, err
	}

	bitWords := (rows + 63) / 64
	if bitWords == 0 {
		return h, fmt.Errorf("invalid bitWords")
	}
	bitsEnd := uint64(h.OffBits) + bitWords*8
	if bitsEnd > blobLen {
		return h, fmt.Errorf("bitset out of range")
	}
	h.BitWords = bitWords
	return h, nil
}

// lightTBHeaderCheck is used by checker.go: read header + trust row count.
func lightTBHeaderCheck(hdr []byte, blobLen uint64) (rows uint32, ok bool) {
	h, err := parseTBHeader(hdr, blobLen)
	if err != nil {
		return 0, false
	}
	const maxUint32 = ^uint32(0)
	if h.Rows > uint64(maxUint32) {
		return 0, false
	}
	return uint32(h.Rows), true
}

// --- TradeBlock: zero-copy view over a blob ---

type TradeBlock struct {
	Count int

	AggTradeIDs   []uint64
	Prices        []float64
	Quantities    []float64
	FirstTradeIDs []uint64
	LastTradeIDs  []uint64
	Times         []int64

	BuyerBits []uint64
}

// mapTradeBlock creates a view over raw blob without extra allocations.
// Slices alias the backing array of raw.
func mapTradeBlock(raw []byte) (*TradeBlock, error) {
	h, err := parseTBHeader(raw, uint64(len(raw)))
	if err != nil {
		return nil, err
	}
	if len(raw) < TBHdrSize {
		return nil, fmt.Errorf("short blob")
	}

	count := int(h.Rows)
	if count < 0 {
		return nil, fmt.Errorf("negative count")
	}

	tb := &TradeBlock{Count: count}
	base := unsafe.Pointer(&raw[0])

	tb.AggTradeIDs = unsafe.Slice((*uint64)(unsafe.Add(base, uintptr(h.OffAgg))), count)
	tb.Prices = unsafe.Slice((*float64)(unsafe.Add(base, uintptr(h.OffPrice))), count)
	tb.Quantities = unsafe.Slice((*float64)(unsafe.Add(base, uintptr(h.OffQty))), count)
	tb.FirstTradeIDs = unsafe.Slice((*uint64)(unsafe.Add(base, uintptr(h.OffFirst))), count)
	tb.LastTradeIDs = unsafe.Slice((*uint64)(unsafe.Add(base, uintptr(h.OffLast))), count)
	tb.Times = unsafe.Slice((*int64)(unsafe.Add(base, uintptr(h.OffTime))), count)
	tb.BuyerBits = unsafe.Slice((*uint64)(unsafe.Add(base, uintptr(h.OffBits))), int(h.BitWords))

	return tb, nil
}

// IsBuyerMaker checks the boolean bitset efficiently with BCE hints.
func (tb *TradeBlock) IsBuyerMaker(i int) bool {
	// Single unsigned compare handles negative and >=Count.
	if uint(i) >= uint(tb.Count) {
		return false
	}

	wordIdx := i / 64
	bitIdx := i % 64

	// BCE hint: prove wordIdx is in bounds so the compiler can elide checks.
	if wordIdx >= len(tb.BuyerBits) {
		return false
	}

	return (tb.BuyerBits[wordIdx] & (1 << bitIdx)) != 0
}

// --- Encoding: from IngestBuffers -> SoA blob ---

func align64(off int) int {
	return (off + CacheLine - 1) &^ (CacheLine - 1)
}

// encodeTradeBlock converts a day's IngestBuffers into one TBV1 blob.
func encodeTradeBlock(bufs *IngestBuffers, count int) ([]byte, error) {
	if count == 0 {
		return nil, nil
	}

	u64Size := count * 8
	f64Size := count * 8
	bitWords := (count + 63) / 64
	bitsetSize := bitWords * 8

	offAgg := align64(TBHdrSize)
	offPrice := align64(offAgg + u64Size)
	offQty := align64(offPrice + f64Size)
	offFirst := align64(offQty + f64Size)
	offLast := align64(offFirst + u64Size)
	offTime := align64(offLast + u64Size)
	offBits := align64(offTime + u64Size)

	total := offBits + bitsetSize
	totalAligned := align64(total)

	blob := make([]byte, totalAligned)

	// Header
	hdr := blob[:TBHdrSize]
	copy(hdr[0:4], TBMagic)
	binary.LittleEndian.PutUint32(hdr[4:8], TBVersion)
	binary.LittleEndian.PutUint64(hdr[8:16], uint64(count))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(offAgg))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(offPrice))
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(offQty))
	binary.LittleEndian.PutUint32(hdr[28:32], uint32(offFirst))
	binary.LittleEndian.PutUint32(hdr[32:36], uint32(offLast))
	binary.LittleEndian.PutUint32(hdr[36:40], uint32(offTime))
	binary.LittleEndian.PutUint32(hdr[40:44], uint32(offBits))

	// Column views
	base := unsafe.Pointer(&blob[0])

	aggSlice := unsafe.Slice((*uint64)(unsafe.Add(base, uintptr(offAgg))), count)
	priceSlice := unsafe.Slice((*float64)(unsafe.Add(base, uintptr(offPrice))), count)
	qtySlice := unsafe.Slice((*float64)(unsafe.Add(base, uintptr(offQty))), count)
	firstSlice := unsafe.Slice((*uint64)(unsafe.Add(base, uintptr(offFirst))), count)
	lastSlice := unsafe.Slice((*uint64)(unsafe.Add(base, uintptr(offLast))), count)
	timeSlice := unsafe.Slice((*int64)(unsafe.Add(base, uintptr(offTime))), count)
	bitWordsSlice := unsafe.Slice((*uint64)(unsafe.Add(base, uintptr(offBits))), bitWords)

	copy(aggSlice, bufs.AggIDs[:count])
	copy(priceSlice, bufs.Prices[:count])
	copy(qtySlice, bufs.Qtys[:count])
	copy(firstSlice, bufs.FirstTradeID[:count])
	copy(lastSlice, bufs.LastTradeID[:count])
	copy(timeSlice, bufs.Times[:count])

	for i := 0; i < count; i++ {
		if bufs.BuyerMaker[i] {
			wordIdx := i / 64
			bitIdx := i % 64
			bitWordsSlice[wordIdx] |= (1 << bitIdx)
		}
	}

	return blob, nil
}
