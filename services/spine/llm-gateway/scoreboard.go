package main

import (
	"sync"
	"time"
)

type providerScore struct {
	SuccessRate float64 `json:"success_rate"`
	EWMAms      float64 `json:"ewma_ms"`
	Samples     int64   `json:"samples"`
}

var (
	scoreMu sync.RWMutex
	scores  = map[string]*providerScore{}
)

func recordProviderResult(name string, ok bool, dur time.Duration) {
	scoreMu.Lock()
	defer scoreMu.Unlock()
	s, exists := scores[name]
	if !exists {
		s = &providerScore{SuccessRate: 1.0, EWMAms: float64(dur.Milliseconds())}
		scores[name] = s
	}
	s.Samples++
	val := 0.0
	if ok {
		val = 1.0
	}
	s.SuccessRate = 0.8*s.SuccessRate + 0.2*val
	s.EWMAms = 0.7*s.EWMAms + 0.3*float64(dur.Milliseconds())
}

func providerHealthScore(name string) float64 {
	scoreMu.RLock()
	defer scoreMu.RUnlock()
	s, exists := scores[name]
	if !exists {
		return 1.0
	}
	return s.SuccessRate / (1.0 + s.EWMAms/5000.0)
}
