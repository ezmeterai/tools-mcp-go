package flip

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ezmeterai/mcp-go/internal/config"
	"github.com/ezmeterai/mcp-go/internal/domain"
	"github.com/ezmeterai/mcp-go/internal/repository/sys"
)

var (
	styleTagRegex  = regexp.MustCompile(`(?is)<style[\s\S]*?</style>`)
	scriptTagRegex = regexp.MustCompile(`(?is)<script[\s\S]*?</script>`)
	htmlTagRegex   = regexp.MustCompile(`<[^>]+>`)
	multiSpaceRe   = regexp.MustCompile(`\s+`)
)

// FetchPageParams configures FetchPaymentsPage.
type FetchPageParams struct {
	StartDate  string
	EndDate    string
	Page       int
	Pagination int
	SortType   string
}

// Client calls Flip API v3 directly or via the static-IP forward proxy.
type Client interface {
	FetchPaymentsPage(ctx context.Context, params FetchPageParams) (domain.FlipPaymentListResponse, error)
	FetchSingleLinkPayments(ctx context.Context, linkID string) (domain.FlipPaymentListResponse, error)
}

// NewClient selects DirectClient when FORWARD_URL is empty or FLIP_DIRECT is true,
// and falls back to ForwarderClient otherwise.
func NewClient(cfg config.Config, settings sys.SettingsProvider) Client {
	if strings.TrimSpace(cfg.ForwardURL) == "" || cfg.FlipDirect {
		return NewDirectClient(cfg.FlipAPIBase, settings)
	}
	return NewForwarderClient(cfg.ForwardURL, cfg.FlipAPIBase, settings)
}

// DirectClient implements Client by calling FLIP_API_BASE directly over HTTP GET.
type DirectClient struct {
	flipAPIBase    string
	settings       sys.SettingsProvider
	httpClient     *http.Client
	maxRetries     int
	retryBaseDelay time.Duration
}

// NewDirectClient creates a direct Flip API v3 client with a 45s timeout and 3 retries.
func NewDirectClient(flipAPIBase string, settings sys.SettingsProvider) *DirectClient {
	return &DirectClient{
		flipAPIBase: strings.TrimRight(strings.TrimSpace(flipAPIBase), "/"),
		settings:    settings,
		httpClient: &http.Client{
			Timeout: 45 * time.Second,
		},
		maxRetries:     3,
		retryBaseDelay: 1 * time.Second,
	}
}

// FetchPaymentsPage calls GET /v3/pwf/payment directly on Flip API.
func (c *DirectClient) FetchPaymentsPage(ctx context.Context, params FetchPageParams) (domain.FlipPaymentListResponse, error) {
	targetURL := buildPaymentsPageURL(c.flipAPIBase, params)
	return c.callDirect(ctx, targetURL)
}

// FetchSingleLinkPayments calls GET /v3/pwf/{linkId}/payment?sort_type=sort_desc directly on Flip API.
func (c *DirectClient) FetchSingleLinkPayments(ctx context.Context, linkID string) (domain.FlipPaymentListResponse, error) {
	targetURL := buildSingleLinkPaymentsURL(c.flipAPIBase, linkID)
	return c.callDirect(ctx, targetURL)
}

func (c *DirectClient) callDirect(ctx context.Context, targetURL string) (domain.FlipPaymentListResponse, error) {
	creds, err := c.settings.GetFlipSetting(ctx)
	if err != nil {
		return domain.FlipPaymentListResponse{}, err
	}
	if creds.APIKey == "" {
		return domain.FlipPaymentListResponse{}, errors.New("missing Flip api_key")
	}

	basicAuth := base64.StdEncoding.EncodeToString([]byte(creds.APIKey + ":"))

	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if attempt > 0 {
			backoff := c.retryBaseDelay * time.Duration(attempt)
			select {
			case <-ctx.Done():
				return domain.FlipPaymentListResponse{}, ctx.Err()
			case <-time.After(backoff):
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			return domain.FlipPaymentListResponse{}, err
		}
		req.Header.Set("Authorization", "Basic "+basicAuth)
		req.Header.Set("Accept", "application/json")
		req.Header.Set("User-Agent", "ezmeterai-mcp-go/1.0")

		resp, err := c.httpClient.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return domain.FlipPaymentListResponse{}, ctx.Err()
			}
			lastErr = err
			continue
		}

		respBytes, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}

		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == 499 {
			lastErr = fmt.Errorf("Flip API HTTP %d", resp.StatusCode)
			continue
		}

		parsed, decodeErr := decodePaymentListResponse(respBytes)
		if decodeErr != nil {
			if resp.StatusCode >= 200 && resp.StatusCode < 300 && attempt < c.maxRetries {
				lastErr = decodeErr
				continue
			}
			clean := sanitizeHTMLText(string(respBytes))
			if len(clean) > 600 {
				clean = clean[:600]
			}
			return domain.FlipPaymentListResponse{}, fmt.Errorf("Flip non-JSON response (HTTP %d): %s", resp.StatusCode, clean)
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			snippet := string(bytes.TrimSpace(respBytes))
			if len(snippet) > 400 {
				snippet = snippet[:400]
			}
			return domain.FlipPaymentListResponse{}, fmt.Errorf("Flip API HTTP %d: %s", resp.StatusCode, snippet)
		}

		return parsed, nil
	}

	if lastErr != nil {
		return domain.FlipPaymentListResponse{}, lastErr
	}
	return domain.FlipPaymentListResponse{}, errors.New("Flip request failed after retries")
}

func buildPaymentsPageURL(flipAPIBase string, params FetchPageParams) string {
	sortType := params.SortType
	if sortType == "" {
		sortType = "sort_asc"
	}
	qs := url.Values{}
	qs.Set("start_date", params.StartDate)
	qs.Set("end_date", params.EndDate)
	qs.Set("pagination", strconv.Itoa(params.Pagination))
	qs.Set("page", strconv.Itoa(params.Page))
	qs.Set("sort_by", "created_at")
	qs.Set("sort_type", sortType)

	return fmt.Sprintf("%s/pwf/payment?%s", flipAPIBase, qs.Encode())
}

func buildSingleLinkPaymentsURL(flipAPIBase, linkID string) string {
	return fmt.Sprintf("%s/pwf/%s/payment?sort_type=sort_desc", flipAPIBase, url.PathEscape(strings.TrimSpace(linkID)))
}

// ForwarderClient implements Client over HTTP POST to FORWARD_URL.
type ForwarderClient struct {
	forwardEndpoint string
	flipAPIBase     string
	settings        sys.SettingsProvider
	httpClient      *http.Client
	maxRetries      int
	retryBaseDelay  time.Duration
}

// NewForwarderClient creates a Flip forwarder client with a 45s timeout and 3 retries.
func NewForwarderClient(forwardURL, flipAPIBase string, settings sys.SettingsProvider) *ForwarderClient {
	base := strings.TrimRight(strings.TrimSpace(forwardURL), "/")
	endpoint := base
	if !strings.HasSuffix(base, "/forward") {
		endpoint = base + "/forward"
	}
	return &ForwarderClient{
		forwardEndpoint: endpoint,
		flipAPIBase:     strings.TrimRight(strings.TrimSpace(flipAPIBase), "/"),
		settings:        settings,
		httpClient: &http.Client{
			Timeout: 45 * time.Second,
		},
		maxRetries:     3,
		retryBaseDelay: 1 * time.Second,
	}
}

type forwardRequest struct {
	TargetURL string            `json:"targetUrl"`
	Method    string            `json:"method"`
	Headers   map[string]string `json:"headers"`
	Body      any               `json:"body,omitempty"`
}

// FetchPaymentsPage calls GET /v3/pwf/payment via forwarder.
func (c *ForwarderClient) FetchPaymentsPage(ctx context.Context, params FetchPageParams) (domain.FlipPaymentListResponse, error) {
	targetURL := buildPaymentsPageURL(c.flipAPIBase, params)
	return c.callViaForwarder(ctx, targetURL, http.MethodGet, nil)
}

// FetchSingleLinkPayments calls GET /v3/pwf/{linkId}/payment?sort_type=sort_desc via forwarder.
func (c *ForwarderClient) FetchSingleLinkPayments(ctx context.Context, linkID string) (domain.FlipPaymentListResponse, error) {
	targetURL := buildSingleLinkPaymentsURL(c.flipAPIBase, linkID)
	return c.callViaForwarder(ctx, targetURL, http.MethodGet, nil)
}

func (c *ForwarderClient) callViaForwarder(
	ctx context.Context,
	targetURL string,
	method string,
	body any,
) (domain.FlipPaymentListResponse, error) {
	creds, err := c.settings.GetFlipSetting(ctx)
	if err != nil {
		return domain.FlipPaymentListResponse{}, err
	}
	if creds.APIKey == "" || creds.ForwardSecret == "" {
		return domain.FlipPaymentListResponse{}, errors.New("missing Flip api_key or forward_secret")
	}

	basicAuth := base64.StdEncoding.EncodeToString([]byte(creds.APIKey + ":"))
	payload := forwardRequest{
		TargetURL: targetURL,
		Method:    method,
		Headers: map[string]string{
			"Accept":        "application/json",
			"Content-Type":  "application/json",
			"Authorization": "Basic " + basicAuth,
		},
	}
	if body != nil {
		if s, ok := body.(string); ok {
			payload.Body = s
		} else {
			b, mErr := json.Marshal(body)
			if mErr != nil {
				return domain.FlipPaymentListResponse{}, mErr
			}
			payload.Body = string(b)
		}
	}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return domain.FlipPaymentListResponse{}, err
	}

	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if attempt > 0 {
			backoff := c.retryBaseDelay * time.Duration(attempt)
			select {
			case <-ctx.Done():
				return domain.FlipPaymentListResponse{}, ctx.Err()
			case <-time.After(backoff):
			}
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.forwardEndpoint, bytes.NewReader(payloadBytes))
		if err != nil {
			return domain.FlipPaymentListResponse{}, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-forward-auth", creds.ForwardSecret)

		resp, err := c.httpClient.Do(req)
		if err != nil {
			if ctx.Err() != nil {
				return domain.FlipPaymentListResponse{}, ctx.Err()
			}
			lastErr = err
			continue
		}

		respBytes, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}

		if resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == 499 {
			lastErr = fmt.Errorf("Flip forwarder HTTP %d", resp.StatusCode)
			continue
		}

		parsed, decodeErr := decodePaymentListResponse(respBytes)
		if decodeErr != nil {
			if resp.StatusCode >= 200 && resp.StatusCode < 300 && attempt < c.maxRetries {
				lastErr = decodeErr
				continue
			}
			clean := sanitizeHTMLText(string(respBytes))
			if len(clean) > 600 {
				clean = clean[:600]
			}
			return domain.FlipPaymentListResponse{}, fmt.Errorf("Flip non-JSON response (HTTP %d): %s", resp.StatusCode, clean)
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			snippet := string(bytes.TrimSpace(respBytes))
			if len(snippet) > 400 {
				snippet = snippet[:400]
			}
			return domain.FlipPaymentListResponse{}, fmt.Errorf("Flip API HTTP %d: %s", resp.StatusCode, snippet)
		}

		return parsed, nil
	}

	if lastErr != nil {
		return domain.FlipPaymentListResponse{}, lastErr
	}
	return domain.FlipPaymentListResponse{}, errors.New("Flip request failed after retries")
}

// decodePaymentListResponse decodes Flip list JSON while preserving raw item JSON and BigInt precision.
func decodePaymentListResponse(data []byte) (domain.FlipPaymentListResponse, error) {
	type rawResponse struct {
		LinkID      *domain.FlexString `json:"link_id,omitempty"`
		TotalData   int                `json:"total_data"`
		DataPerPage int                `json:"data_per_page"`
		TotalPage   int                `json:"total_page"`
		Page        int                `json:"page"`
		Data        []json.RawMessage  `json:"data"`
	}

	var raw rawResponse
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&raw); err != nil {
		return domain.FlipPaymentListResponse{}, err
	}

	out := domain.FlipPaymentListResponse{
		LinkID:      raw.LinkID,
		TotalData:   raw.TotalData,
		DataPerPage: raw.DataPerPage,
		TotalPage:   raw.TotalPage,
		Page:        raw.Page,
		Data:        make([]domain.FlipPaymentItem, 0, len(raw.Data)),
	}

	for _, itemRaw := range raw.Data {
		var item domain.FlipPaymentItem
		itemDec := json.NewDecoder(bytes.NewReader(itemRaw))
		itemDec.UseNumber()
		if err := itemDec.Decode(&item); err != nil {
			return domain.FlipPaymentListResponse{}, err
		}
		item.RawPayload = bytes.TrimSpace(itemRaw)
		out.Data = append(out.Data, item)
	}
	return out, nil
}

func sanitizeHTMLText(raw string) string {
	s := styleTagRegex.ReplaceAllString(raw, " ")
	s = scriptTagRegex.ReplaceAllString(s, " ")
	s = htmlTagRegex.ReplaceAllString(s, " ")
	s = multiSpaceRe.ReplaceAllString(s, " ")
	return strings.TrimSpace(s)
}
