package mcp

import (
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/ezmeterai/mcp-go/internal/platform/clock"
)

var allowedCategories = map[string]struct{}{
	"ALL":                           {},
	"CRITICAL":                      {},
	"SYS_ONLY_OR_NOT_SUCCESS_IN_PG": {},
	"PG_ONLY_OR_UNPAID_IN_SYS":      {},
	"AMOUNT_MISMATCH":               {},
}

func parseOptionalYMDDate(args map[string]any, key string) (*string, error) {
	if args == nil {
		return nil, nil
	}
	raw, exists := args[key]
	if !exists || raw == nil {
		return nil, nil
	}
	str, ok := raw.(string)
	if !ok {
		return nil, fmt.Errorf("parameter %q must be a YYYY-MM-DD string", key)
	}
	trimmed := strings.TrimSpace(str)
	if trimmed == "" {
		return nil, nil
	}
	if !clock.IsValidYMDDate(trimmed) {
		return nil, fmt.Errorf("parameter %q is not a valid YYYY-MM-DD date: %q", key, trimmed)
	}
	return &trimmed, nil
}

func parseIntValue(key string, raw any, minVal, maxVal int) (int, error) {
	var val int
	switch v := raw.(type) {
	case json.Number:
		s := v.String()
		if strings.ContainsAny(s, ".eE") {
			return 0, fmt.Errorf("parameter %q must be an integer, got %s", key, s)
		}
		parsed, err := strconv.Atoi(s)
		if err != nil {
			return 0, fmt.Errorf("parameter %q must be a valid integer: %w", key, err)
		}
		val = parsed
	case int:
		val = v
	case int64:
		val = int(v)
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Trunc(v) != v {
			return 0, fmt.Errorf("parameter %q must be an integer, got %v", key, v)
		}
		val = int(v)
	default:
		return 0, fmt.Errorf("parameter %q must be an integer", key)
	}

	if val < minVal {
		return 0, fmt.Errorf("parameter %q must be >= %d (got %d)", key, minVal, val)
	}
	if maxVal > 0 && val > maxVal {
		return 0, fmt.Errorf("parameter %q must be <= %d (got %d)", key, maxVal, val)
	}
	return val, nil
}

func parseOptionalInt(args map[string]any, key string, fallback, minVal, maxVal int) (int, error) {
	if args == nil {
		return fallback, nil
	}
	raw, exists := args[key]
	if !exists || raw == nil {
		return fallback, nil
	}
	return parseIntValue(key, raw, minVal, maxVal)
}

func parseOptionalIntPtr(args map[string]any, key string, minVal, maxVal int) (*int, error) {
	if args == nil {
		return nil, nil
	}
	raw, exists := args[key]
	if !exists || raw == nil {
		return nil, nil
	}
	v, err := parseIntValue(key, raw, minVal, maxVal)
	if err != nil {
		return nil, err
	}
	return &v, nil
}

func parseOptionalBool(args map[string]any, key string, fallback bool) (bool, error) {
	b, err := parseOptionalBoolPtr(args, key)
	if err != nil {
		return false, err
	}
	if b == nil {
		return fallback, nil
	}
	return *b, nil
}

func parseOptionalBoolPtr(args map[string]any, key string) (*bool, error) {
	if args == nil {
		return nil, nil
	}
	raw, exists := args[key]
	if !exists || raw == nil {
		return nil, nil
	}
	b, ok := raw.(bool)
	if !ok {
		return nil, fmt.Errorf("parameter %q must be a boolean", key)
	}
	return &b, nil
}

func parseOptionalString(args map[string]any, key string) (string, error) {
	if args == nil {
		return "", nil
	}
	raw, exists := args[key]
	if !exists || raw == nil {
		return "", nil
	}
	s, ok := raw.(string)
	if !ok {
		return "", fmt.Errorf("parameter %q must be a string", key)
	}
	return strings.TrimSpace(s), nil
}

func parseOptionalStringSlice(args map[string]any, key string) ([]string, bool, error) {
	if args == nil {
		return nil, false, nil
	}
	raw, exists := args[key]
	if !exists || raw == nil {
		return nil, false, nil
	}
	items, ok := raw.([]any)
	if !ok {
		strItems, okStr := raw.([]string)
		if !okStr {
			return nil, true, fmt.Errorf("parameter %q must be an array of strings", key)
		}
		out := make([]string, 0, len(strItems))
		for _, s := range strItems {
			out = append(out, strings.TrimSpace(s))
		}
		return out, true, nil
	}
	out := make([]string, 0, len(items))
	for i, item := range items {
		s, ok := item.(string)
		if !ok {
			return nil, true, fmt.Errorf("parameter %q[%d] must be a string", key, i)
		}
		out = append(out, strings.TrimSpace(s))
	}
	return out, true, nil
}

func parseCategory(args map[string]any) (string, error) {
	cat, err := parseOptionalString(args, "category")
	if err != nil {
		return "", err
	}
	if cat == "" {
		return "ALL", nil
	}
	if _, ok := allowedCategories[cat]; !ok {
		return "", fmt.Errorf("parameter \"category\" must be one of ALL, CRITICAL, SYS_ONLY_OR_NOT_SUCCESS_IN_PG, PG_ONLY_OR_UNPAID_IN_SYS, AMOUNT_MISMATCH (got %q)", cat)
	}
	return cat, nil
}
