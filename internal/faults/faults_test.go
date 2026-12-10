package faults_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/davicafu/observe-kit/internal/faults"
)

func post(t *testing.T, h http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/faults", strings.NewReader(body)))
	return rec
}

func TestPostEnablesFaultAndGetReportsIt(t *testing.T) {
	s := faults.New("mark_fail")
	h := s.Handler()

	if rec := post(t, h, `{"mark_fail": 1}`); rec.Code != http.StatusNoContent {
		t.Fatalf("POST status = %d, want 204 (body %q)", rec.Code, rec.Body)
	}
	if !s.Fire("mark_fail") {
		t.Error("fault with rate 1 did not fire")
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin/faults", nil))
	var got map[string]float64
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatalf("GET body: %v", err)
	}
	if got["mark_fail"] != 1 {
		t.Errorf("GET = %v, want mark_fail=1", got)
	}
}

func TestPostRejectsInvalidFaults(t *testing.T) {
	for name, body := range map[string]string{
		"unknown fault": `{"drop_everything": 1}`,
		"rate above 1":  `{"mark_fail": 1.5}`,
		"negative rate": `{"mark_fail": -0.1}`,
		"not json":      `mark_fail=1`,
	} {
		t.Run(name, func(t *testing.T) {
			s := faults.New("mark_fail")

			if rec := post(t, s.Handler(), body); rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400", rec.Code)
			}
			if s.Fire("mark_fail") {
				t.Error("a rejected request changed the fault state")
			}
		})
	}
}
