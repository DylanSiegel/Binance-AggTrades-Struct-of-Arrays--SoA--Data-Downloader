package main

import (
	"runtime"
	"strings"
	"sync"

	"weak" // Go 1.24+ weak pointers
)

// dirLockRegistry manages per-directory mutexes using weak pointers.
// Locks are per-process only and prevent concurrent writers *within* the same
// process from racing on the same directory.
var dirLockRegistry = struct {
	mu sync.Mutex
	m  map[string]weak.Pointer[sync.Mutex]
}{
	m: make(map[string]weak.Pointer[sync.Mutex]),
}

// GetDirLock returns a mutex for the given directory path.
//
// Paths are canonicalized; on Windows they are also lowercased so that
// different spellings of the same directory resolve to the same lock.
func GetDirLock(path string) *sync.Mutex {
	path = CanonicalPath(path)
	if runtime.GOOS == "windows" {
		path = strings.ToLower(path)
	}

	dirLockRegistry.mu.Lock()
	defer dirLockRegistry.mu.Unlock()

	if wp, ok := dirLockRegistry.m[path]; ok {
		if mu := wp.Value(); mu != nil {
			return mu
		}
		// GC reclaimed it; remove stale entry.
		delete(dirLockRegistry.m, path)
	}

	mu := &sync.Mutex{}
	dirLockRegistry.m[path] = weak.Make(mu)
	return mu
}
