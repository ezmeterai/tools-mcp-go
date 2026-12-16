package easywa

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/ezmeterai/mcp-go/internal/domain"
)

type stubSettings struct {
	wa  *domain.EasyWASetting
	err error
}

func (s stubSettings) GetFlipSetting(context.Context) (domain.FlipSetting, error) {
	return domain.FlipSetting{}, nil
}

func (s stubSettings) GetEasyWASetting(context.Context) (*domain.EasyWASetting, error) {
	return s.wa, s.err
}

func TestEasyWAClient_SendAndDisableFlag(t *testing.T) {
	var gotEmail, gotSecret string
	var gotPayload map[string]string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotEmail = r.Header.Get("email")
		gotSecret = r.Header.Get("secret-key")
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &gotPayload)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	disabled := NewClient(true, stubSettings{wa: &domain.EasyWASetting{Email: "a", SecretKey: "b", GroupID: "g"}}, slog.Default())
	disabled.endpoint = srv.URL
	ok, err := disabled.SendGroupMessage(context.Background(), "hello")
	if err != nil || ok {
		t.Fatalf("expected suppressed (false, nil), got (%v, %v)", ok, err)
	}

	enabled := NewClient(false, stubSettings{wa: &domain.EasyWASetting{Email: "ops@ez.id", SecretKey: "sec", GroupID: "grp-1"}}, slog.Default())
	enabled.endpoint = srv.URL
	ok, err = enabled.SendGroupMessage(context.Background(), "recon done")
	if err != nil || !ok {
		t.Fatalf("expected sent (true, nil), got (%v, %v)", ok, err)
	}
	if gotEmail != "ops@ez.id" || gotSecret != "sec" || gotPayload["group_id"] != "grp-1" || gotPayload["message"] != "recon done" {
		t.Fatalf("unexpected request: email=%q secret=%q payload=%+v", gotEmail, gotSecret, gotPayload)
	}
}
