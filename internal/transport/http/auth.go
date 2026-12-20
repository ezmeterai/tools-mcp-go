package http

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"
)

// AuthMiddleware enforces fail-closed ADMIN_SECRET authentication using SHA-256 + ConstantTimeCompare.
// If adminSecret is empty, every request fails closed with HTTP 503.
func AuthMiddleware(adminSecret string, next http.Handler) http.Handler {
	expected := strings.TrimSpace(adminSecret)
	expectedHash := sha256.Sum256([]byte(expected))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if expected == "" {
			writeJSONError(w, http.StatusServiceUnavailable, "ADMIN_SECRET is not configured")
			return
		}

		provided := extractAuthToken(r)
		if provided == "" {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}

		providedHash := sha256.Sum256([]byte(provided))
		if subtle.ConstantTimeCompare(providedHash[:], expectedHash[:]) != 1 {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}

		next.ServeHTTP(w, r)
	})
}

func extractAuthToken(r *http.Request) string {
	if secret := strings.TrimSpace(r.Header.Get("x-admin-secret")); secret != "" {
		return secret
	}
	authHeader := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(authHeader) >= 7 && strings.EqualFold(authHeader[:7], "bearer ") {
		return strings.TrimSpace(authHeader[7:])
	}
	return ""
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error": msg,
	})
}
