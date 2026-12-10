// Package faults holds the runtime fault switches of a reference service
// (PRODUCT_SPEC.md §7.4). Each fault fires with a probability between 0 and 1.
package faults

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync"
)

// Set is a fixed set of named faults, safe for concurrent use.
type Set struct {
	mu    sync.RWMutex
	rates map[string]float64
}

// New returns a Set that accepts only the given fault names, all disabled.
func New(names ...string) *Set {
	rates := make(map[string]float64, len(names))
	for _, n := range names {
		rates[n] = 0
	}
	return &Set{rates: rates}
}

// Set changes the rate of one fault.
func (s *Set) Set(name string, rate float64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.validate(name, rate); err != nil {
		return err
	}
	s.rates[name] = rate
	return nil
}

// Handler serves GET (current rates as JSON) and POST (a JSON object of
// name → rate). A POST is applied only if every entry is valid.
func (s *Set) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			s.mu.RLock()
			defer s.mu.RUnlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(s.rates)
		case http.MethodPost:
			var req map[string]float64
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
				http.Error(w, "body must be a JSON object of fault name to rate", http.StatusBadRequest)
				return
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			for name, rate := range req {
				if err := s.validate(name, rate); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
			}
			for name, rate := range req {
				s.rates[name] = rate
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.Header().Set("Allow", "GET, POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})
}

// validate must be called with s.mu held.
func (s *Set) validate(name string, rate float64) error {
	if _, ok := s.rates[name]; !ok {
		return fmt.Errorf("unknown fault %q", name)
	}
	if rate < 0 || rate > 1 {
		return fmt.Errorf("fault %q: rate %v outside [0, 1]", name, rate)
	}
	return nil
}

// Fire reports whether the named fault triggers on this call.
func (s *Set) Fire(name string) bool {
	s.mu.RLock()
	rate := s.rates[name]
	s.mu.RUnlock()
	return rate > 0 && rand.Float64() < rate
}
