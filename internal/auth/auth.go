// Package auth maps gateway API keys to tenants.
package auth

import (
	"crypto/sha256"
	"net/http"
	"strings"

	"github.com/jatin4114/llm-gateway/internal/config"
)

type Tenant struct {
	ID                string
	RequestsPerMinute int
	TokensPerMinute   int
	MonthlyBudgetUSD  float64
	allowed           map[string]bool
}

// CanUse reports whether the tenant may call the given model alias.
func (t *Tenant) CanUse(model string) bool {
	return len(t.allowed) == 0 || t.allowed[model]
}

// Store looks keys up by SHA-256 digest, so raw keys aren't kept in the map
// and lookup time doesn't depend on how much of a guessed key matches.
type Store struct {
	byHash map[[32]byte]*Tenant
}

func NewStore(tenants []config.TenantConfig) *Store {
	s := &Store{byHash: map[[32]byte]*Tenant{}}
	for _, tc := range tenants {
		t := &Tenant{ID: tc.ID, RequestsPerMinute: tc.RequestsPerMinute, TokensPerMinute: tc.TokensPerMinute, MonthlyBudgetUSD: tc.MonthlyBudgetUSD, allowed: map[string]bool{}}
		for _, m := range tc.AllowedModels {
			t.allowed[m] = true
		}
		for _, k := range tc.APIKeys {
			s.byHash[sha256.Sum256([]byte(k))] = t
		}
	}
	return s
}

// Authenticate accepts "Authorization: Bearer <key>" or "x-api-key: <key>".
func (s *Store) Authenticate(r *http.Request) (*Tenant, bool) {
	key := r.Header.Get("x-api-key")
	if h := r.Header.Get("Authorization"); key == "" && h != "" {
		key, _ = strings.CutPrefix(h, "Bearer ")
	}
	if key == "" {
		return nil, false
	}
	t, ok := s.byHash[sha256.Sum256([]byte(key))]
	return t, ok
}
