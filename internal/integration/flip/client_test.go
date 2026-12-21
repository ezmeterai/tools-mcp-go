package flip

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ezmeterai/mcp-go/internal/config"
	"github.com/ezmeterai/mcp-go/internal/domain"
)

type stubSettings struct {
	flip domain.FlipSetting
}

func (s stubSettings) GetFlipSetting(context.Context) (domain.FlipSetting, error) {
	return s.flip, nil
}

func (s stubSettings) GetEasyWASetting(context.Context) (*domain.EasyWASetting, error) {
	return nil, nil
}

func TestForwarderClient_BigIntPrecisionAndAuthHeaders(t *testing.T) {
	var authHeader, forwardSecret string
	var reqBody forwardRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwardSecret = r.Header.Get("x-forward-auth")
		_ = json.NewDecoder(r.Body).Decode(&reqBody)
		authHeader = reqBody.Headers["Authorization"]
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"total_data": 1,
			"data_per_page": 200,
			"total_page": 1,
			"page": 1,
			"data": [
				{
					"id": 9223372036854775807,
					"link_id": 1234567890123456789,
					"amount": 15000,
					"status": "SUCCESSFUL",
					"created_at": "2026-12-16 10:00:00",
					"disbursement_id": 555666777888999111
				}
			]
		}`))
	}))
	defer srv.Close()

	client := NewForwarderClient(srv.URL, "https://bigflip.id/api/v3", stubSettings{
		flip: domain.FlipSetting{APIKey: "my-key", ForwardSecret: "my-secret"},
	})
	client.retryBaseDelay = 1 * time.Millisecond

	res, err := client.FetchPaymentsPage(context.Background(), FetchPageParams{
		StartDate:  "2026-12-15",
		EndDate:    "2026-12-16",
		Page:       1,
		Pagination: 200,
	})
	if err != nil {
		t.Fatalf("FetchPaymentsPage error: %v", err)
	}
	if forwardSecret != "my-secret" {
		t.Fatalf("expected x-forward-auth my-secret, got %q", forwardSecret)
	}
	if !strings.HasPrefix(authHeader, "Basic ") {
		t.Fatalf("expected Basic auth header, got %q", authHeader)
	}
	if len(res.Data) != 1 {
		t.Fatalf("expected 1 row, got %d", len(res.Data))
	}
	if res.Data[0].ID.String() != "9223372036854775807" {
		t.Fatalf("ID precision lost: %s", res.Data[0].ID.String())
	}
	if res.Data[0].LinkID.String() != "1234567890123456789" {
		t.Fatalf("LinkID precision lost: %s", res.Data[0].LinkID.String())
	}
	if res.Data[0].DisbursementID == nil || res.Data[0].DisbursementID.String() != "555666777888999111" {
		t.Fatalf("DisbursementID precision lost: %v", res.Data[0].DisbursementID)
	}
}

func TestForwarderClient_RetriesOn429And502HTML(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		switch n {
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`rate limited`))
		case 2:
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`<html><style>body{color:red}</style><body><h1>502 Bad Gateway</h1></body></html>`))
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"total_data":0,"data_per_page":200,"total_page":0,"page":1,"data":[]}`))
		}
	}))
	defer srv.Close()

	client := NewForwarderClient(srv.URL+"/forward", "https://bigflip.id/api/v3", stubSettings{
		flip: domain.FlipSetting{APIKey: "k", ForwardSecret: "s"},
	})
	client.retryBaseDelay = 1 * time.Millisecond

	res, err := client.FetchSingleLinkPayments(context.Background(), "123456")
	if err != nil {
		t.Fatalf("expected retry recovery, got error: %v", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}
	if len(res.Data) != 0 {
		t.Fatalf("expected 0 data rows, got %d", len(res.Data))
	}
}

func TestForwarderClient_NonJSONHTMLSanitization(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`<html><head><style>.x{}</style><script>alert(1)</script></head><body>Gateway Error Page</body></html>`))
	}))
	defer srv.Close()

	client := NewForwarderClient(srv.URL, "https://bigflip.id/api/v3", stubSettings{
		flip: domain.FlipSetting{APIKey: "k", ForwardSecret: "s"},
	})
	client.retryBaseDelay = 1 * time.Millisecond

	_, err := client.FetchSingleLinkPayments(context.Background(), "99999")
	if err == nil {
		t.Fatal("expected error for 400 HTML response")
	}
	msg := err.Error()
	if strings.Contains(msg, "<style>") || strings.Contains(msg, "<script>") || strings.Contains(msg, "<body>") {
		t.Fatalf("HTML tags not stripped from error: %s", msg)
	}
	if !strings.Contains(msg, "Gateway Error Page") {
		t.Fatalf("expected stripped body text in error, got: %s", msg)
	}
}

func TestDirectClient_GetBasicAuthQueryParamsAndBigInt(t *testing.T) {
	var gotMethod, gotPath, gotAuth, gotAccept, gotUA string
	var gotQuery string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotQuery = r.URL.RawQuery
		gotAuth = r.Header.Get("Authorization")
		gotAccept = r.Header.Get("Accept")
		gotUA = r.Header.Get("User-Agent")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"total_data": 1,
			"data_per_page": 200,
			"total_page": 1,
			"page": 1,
			"data": [
				{
					"id": 9223372036854775807,
					"link_id": 1234567890123456789,
					"amount": 15000,
					"status": "SUCCESSFUL",
					"created_at": "2026-12-16 10:00:00",
					"disbursement_id": 555666777888999111
				}
			]
		}`))
	}))
	defer srv.Close()

	// ForwardSecret intentionally empty in direct mode.
	client := NewDirectClient(srv.URL, stubSettings{
		flip: domain.FlipSetting{APIKey: "direct-api-key"},
	})
	client.retryBaseDelay = 1 * time.Millisecond

	res, err := client.FetchPaymentsPage(context.Background(), FetchPageParams{
		StartDate:  "2026-12-15",
		EndDate:    "2026-12-16",
		Page:       2,
		Pagination: 100,
		SortType:   "sort_desc",
	})
	if err != nil {
		t.Fatalf("FetchPaymentsPage error: %v", err)
	}
	if gotMethod != http.MethodGet {
		t.Fatalf("expected GET, got %s", gotMethod)
	}
	if gotPath != "/pwf/payment" {
		t.Fatalf("expected /pwf/payment, got %s", gotPath)
	}
	for _, want := range []string{"start_date=2026-12-15", "end_date=2026-12-16", "page=2", "pagination=100", "sort_by=created_at", "sort_type=sort_desc"} {
		if !strings.Contains(gotQuery, want) {
			t.Fatalf("expected query %q in %q", want, gotQuery)
		}
	}
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("direct-api-key:"))
	if gotAuth != wantAuth {
		t.Fatalf("expected Authorization %q, got %q", wantAuth, gotAuth)
	}
	if gotAccept != "application/json" {
		t.Fatalf("expected Accept application/json, got %q", gotAccept)
	}
	if gotUA != "ezmeterai-mcp-go/1.0" {
		t.Fatalf("expected User-Agent ezmeterai-mcp-go/1.0, got %q", gotUA)
	}
	if len(res.Data) != 1 || res.Data[0].ID.String() != "9223372036854775807" {
		t.Fatalf("unexpected response data: %+v", res.Data)
	}
}

func TestDirectClient_SingleLinkPaymentsAndRetries(t *testing.T) {
	var attempts atomic.Int32
	var gotPath, gotSort string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotSort = r.URL.Query().Get("sort_type")
		switch attempts.Add(1) {
		case 1:
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`rate limited`))
		case 2:
			w.WriteHeader(499)
			_, _ = w.Write([]byte(`client closed`))
		case 3:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<html><body>not json yet</body></html>`))
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"link_id":123456,"total_data":0,"data_per_page":200,"total_page":0,"page":1,"data":[]}`))
		}
	}))
	defer srv.Close()

	client := NewDirectClient(srv.URL, stubSettings{
		flip: domain.FlipSetting{APIKey: "k"},
	})
	client.retryBaseDelay = 1 * time.Millisecond

	res, err := client.FetchSingleLinkPayments(context.Background(), "123456")
	if err != nil {
		t.Fatalf("expected retry recovery, got error: %v", err)
	}
	if attempts.Load() != 4 {
		t.Fatalf("expected 4 attempts (1 initial + 3 retries), got %d", attempts.Load())
	}
	if gotPath != "/pwf/123456/payment" {
		t.Fatalf("expected /pwf/123456/payment, got %s", gotPath)
	}
	if gotSort != "sort_desc" {
		t.Fatalf("expected sort_type=sort_desc, got %s", gotSort)
	}
	if len(res.Data) != 0 {
		t.Fatalf("expected 0 rows, got %d", len(res.Data))
	}
}

func TestDirectClient_MissingAPIKeyAndHTMLSanitization(t *testing.T) {
	noKeyClient := NewDirectClient("https://bigflip.id/api/v3", stubSettings{
		flip: domain.FlipSetting{APIKey: ""},
	})
	if _, err := noKeyClient.FetchSingleLinkPayments(context.Background(), "123"); err == nil || !strings.Contains(err.Error(), "missing Flip api_key") {
		t.Fatalf("expected missing Flip api_key error, got: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`<html><style>.a{}</style><script>x()</script><body>Bad Direct Request</body></html>`))
	}))
	defer srv.Close()

	client := NewDirectClient(srv.URL, stubSettings{flip: domain.FlipSetting{APIKey: "k"}})
	client.retryBaseDelay = 1 * time.Millisecond

	_, err := client.FetchSingleLinkPayments(context.Background(), "123")
	if err == nil {
		t.Fatal("expected error for 400 HTML response")
	}
	msg := err.Error()
	if strings.Contains(msg, "<style>") || strings.Contains(msg, "<script>") || strings.Contains(msg, "<body>") {
		t.Fatalf("HTML tags not stripped: %s", msg)
	}
	if !strings.Contains(msg, "Bad Direct Request") {
		t.Fatalf("expected sanitized text in error: %s", msg)
	}
}

func TestNewClient_Selector(t *testing.T) {
	settings := stubSettings{flip: domain.FlipSetting{APIKey: "k", ForwardSecret: "s"}}

	c1 := NewClient(config.Config{FlipAPIBase: "https://bigflip.id/api/v3", ForwardURL: "", FlipDirect: false}, settings)
	if _, ok := c1.(*DirectClient); !ok {
		t.Fatalf("expected *DirectClient when ForwardURL is empty, got %T", c1)
	}

	c2 := NewClient(config.Config{FlipAPIBase: "https://bigflip.id/api/v3", ForwardURL: "http://forward:5500/forward", FlipDirect: true}, settings)
	if _, ok := c2.(*DirectClient); !ok {
		t.Fatalf("expected *DirectClient when FlipDirect=true, got %T", c2)
	}

	c3 := NewClient(config.Config{FlipAPIBase: "https://bigflip.id/api/v3", ForwardURL: "http://forward:5500/forward", FlipDirect: false}, settings)
	if _, ok := c3.(*ForwarderClient); !ok {
		t.Fatalf("expected *ForwarderClient when ForwardURL is set and FlipDirect=false, got %T", c3)
	}
}
