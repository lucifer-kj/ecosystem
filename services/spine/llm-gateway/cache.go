package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"
)

type cacheEntry struct {
	body      []byte
	expiresAt time.Time
}

var (
	respCache    sync.Map
	cacheCount   atomic.Int64
	cacheHits    atomic.Int64
	tokensSaved  atomic.Int64
)

func cacheKey(tier, model string, payload map[string]any) string {
	data, _ := json.Marshal(map[string]any{
		"tier":     tier,
		"model":    model,
		"messages": payload["messages"],
		"tools":    payload["tools"],
	})
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func getCachedResponse(key string) ([]byte, bool) {
	v, ok := respCache.Load(key)
	if !ok {
		return nil, false
	}
	entry, ok := v.(cacheEntry)
	if !ok {
		return nil, false
	}
	if time.Now().After(entry.expiresAt) {
		respCache.Delete(key)
		cacheCount.Add(-1)
		return nil, false
	}
	cacheHits.Add(1)
	tokensSaved.Add(int64(len(entry.body) / 4))
	return entry.body, true
}

func setCachedResponse(key string, body []byte) {
	if cacheCount.Load() >= 256 {
		respCache.Range(func(k, _ any) bool {
			respCache.Delete(k)
			cacheCount.Add(-1)
			return cacheCount.Load() >= 220
		})
	}
	respCache.Store(key, cacheEntry{
		body:      body,
		expiresAt: time.Now().Add(15 * time.Minute),
	})
	cacheCount.Add(1)
}
