package domain

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
)

var (
	numericLinkIDRegex = regexp.MustCompile(`^\d{5,}$`)
	linkIDJSONRegex    = regexp.MustCompile(`"(?:link_id|bill_link_id)"\s*:\s*"?(\d{5,})"?`)
)

// IsNumericFlipLinkID returns true when val is a numeric string of at least 5 digits.
func IsNumericFlipLinkID(val string) bool {
	return numericLinkIDRegex.MatchString(strings.TrimSpace(val))
}

func normalizeNumericLinkIDToken(token json.RawMessage) *string {
	trimmed := bytes.TrimSpace(token)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil
		}
		s = strings.TrimSpace(s)
		if numericLinkIDRegex.MatchString(s) {
			return &s
		}
		return nil
	}
	// Accept raw integer JSON token without float64 precision loss.
	s := string(trimmed)
	if idx := strings.IndexByte(s, '.'); idx >= 0 {
		s = s[:idx]
	}
	if numericLinkIDRegex.MatchString(s) {
		return &s
	}
	return nil
}

// ExtractNumericFlipLinkID extracts numeric Flip link_id from payment_details
// (object, single-encoded JSON string, or double-encoded JSON string, including 15+ digit integers)
// with regex and numeric reference fallback.
func ExtractNumericFlipLinkID(paymentDetails json.RawMessage, reference *string) *string {
	trimmed := bytes.TrimSpace(paymentDetails)
	if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
		current := trimmed
		var rawDecodedString string
		// Unwrap up to 2 levels of JSON string encoding.
		for i := 0; i < 2 && len(current) > 0 && current[0] == '"'; i++ {
			var s string
			if err := json.Unmarshal(current, &s); err != nil {
				break
			}
			rawDecodedString = s
			current = bytes.TrimSpace([]byte(s))
		}

		if len(current) > 0 && current[0] == '{' {
			var obj map[string]json.RawMessage
			if err := json.Unmarshal(current, &obj); err == nil {
				for _, key := range []string{"link_id", "bill_link_id"} {
					if tok, ok := obj[key]; ok {
						if res := normalizeNumericLinkIDToken(tok); res != nil {
							return res
						}
					}
				}
				if dataRaw, ok := obj["data"]; ok {
					dataTrimmed := bytes.TrimSpace(dataRaw)
					if len(dataTrimmed) > 0 && dataTrimmed[0] == '{' {
						var nested map[string]json.RawMessage
						if err := json.Unmarshal(dataTrimmed, &nested); err == nil {
							for _, key := range []string{"link_id", "bill_link_id"} {
								if tok, ok := nested[key]; ok {
									if res := normalizeNumericLinkIDToken(tok); res != nil {
										return res
									}
								}
							}
						}
					}
				}
			}
		}

		// Regex fallback matching TS implementation when payment_details is a string or malformed JSON.
		searchSpace := string(trimmed)
		if rawDecodedString != "" {
			searchSpace = rawDecodedString
		}
		if m := linkIDJSONRegex.FindStringSubmatch(searchSpace); len(m) >= 2 {
			res := m[1]
			return &res
		}
	}

	if reference != nil {
		ref := strings.TrimSpace(*reference)
		if numericLinkIDRegex.MatchString(ref) {
			return &ref
		}
	}
	return nil
}
