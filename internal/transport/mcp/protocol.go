package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

const (
	// ProtocolVersion is the supported MCP specification version.
	ProtocolVersion = "2025-03-26"
	// ServerName is the reported MCP server implementation name.
	ServerName = "flip-recon-mcp"
	// ServerVersion is the reported MCP server version.
	ServerVersion = "2.0.0"
	// ServerInstructions guides MCP clients on safe tool usage.
	ServerInstructions = "Gunakan run_reconciliation dengan invoice_id atau invoice_ids saat memeriksa/merekonsiliasi invoice spesifik (jangan jalankan rekonsiliasi full hari kecuali diminta). Tidak ada tool manual resolve: penyelesaian discrepancy dilakukan otomatis saat run_reconciliation per invoice menemukan status sudah match, non-Flip, atau no-active-payment."
)

const (
	codeParseError     = -32700
	codeInvalidRequest = -32600
	codeMethodNotFound = -32601
	codeInvalidParams  = -32602
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// Dispatcher handles JSON-RPC 2.0 single and batch requests for the MCP protocol.
type Dispatcher struct {
	registry *ToolRegistry
}

// NewDispatcher constructs an MCP Dispatcher backed by registry.
func NewDispatcher(registry *ToolRegistry) *Dispatcher {
	return &Dispatcher{registry: registry}
}

// HandlePayload processes a raw JSON-RPC 2.0 single object or batch array payload.
// When all items are valid notifications, resp is nil and isNotificationOnly is true.
func (d *Dispatcher) HandlePayload(ctx context.Context, body []byte) ([]byte, bool) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return mustMarshal(errorResponse(json.RawMessage("null"), codeParseError, "Parse error: empty body")), false
	}

	if trimmed[0] == '[' {
		var rawItems []json.RawMessage
		if err := json.Unmarshal(trimmed, &rawItems); err != nil {
			return mustMarshal(errorResponse(json.RawMessage("null"), codeParseError, "Parse error: invalid JSON batch")), false
		}
		if len(rawItems) == 0 {
			return mustMarshal(errorResponse(json.RawMessage("null"), codeInvalidRequest, "Invalid Request: empty batch")), false
		}

		responses := make([]rpcResponse, 0, len(rawItems))
		for _, item := range rawItems {
			if resp, hasResp := d.handleSingleRaw(ctx, item); hasResp {
				responses = append(responses, resp)
			}
		}
		if len(responses) == 0 {
			return nil, true
		}
		return mustMarshal(responses), false
	}

	if trimmed[0] != '{' {
		return mustMarshal(errorResponse(json.RawMessage("null"), codeParseError, "Parse error: expected JSON object or array")), false
	}

	resp, hasResp := d.handleSingleRaw(ctx, trimmed)
	if !hasResp {
		return nil, true
	}
	return mustMarshal(resp), false
}

func (d *Dispatcher) handleSingleRaw(ctx context.Context, raw json.RawMessage) (rpcResponse, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errorResponse(json.RawMessage("null"), codeInvalidRequest, "Invalid Request: request must be a JSON object"), true
	}

	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &rawMap); err != nil {
		return errorResponse(json.RawMessage("null"), codeParseError, "Parse error: invalid JSON object"), true
	}

	idToken, hasID := rawMap["id"]
	if hasID {
		idToken = bytes.TrimSpace(idToken)
		if len(idToken) == 0 {
			hasID = false
		} else if !isValidJSONRPCID(idToken) {
			return errorResponse(json.RawMessage("null"), codeInvalidRequest, "Invalid Request: invalid id type"), true
		}
	}

	var req rpcRequest
	if err := json.Unmarshal(trimmed, &req); err != nil {
		respID := json.RawMessage("null")
		if hasID {
			respID = idToken
		}
		return errorResponse(respID, codeInvalidRequest, "Invalid Request: malformed fields"), true
	}

	if req.JSONRPC != "2.0" || req.Method == "" {
		respID := json.RawMessage("null")
		if hasID {
			respID = idToken
		}
		return errorResponse(respID, codeInvalidRequest, "Invalid Request: jsonrpc must be '2.0' and method is required"), true
	}

	// Notifications omit "id" and must not emit a response.
	if !hasID {
		if req.Method != "notifications/initialized" && req.Method != "notifications/cancelled" {
			_, _ = d.dispatchMethod(ctx, req.Method, req.Params)
		}
		return rpcResponse{}, false
	}

	result, rpcErr := d.dispatchMethod(ctx, req.Method, req.Params)
	if rpcErr != nil {
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      idToken,
			Error:   rpcErr,
		}, true
	}
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      idToken,
		Result:  result,
	}, true
}

func (d *Dispatcher) dispatchMethod(ctx context.Context, method string, params json.RawMessage) (any, *rpcError) {
	switch method {
	case "initialize":
		return map[string]any{
			"protocolVersion": ProtocolVersion,
			"capabilities": map[string]any{
				"tools": map[string]any{
					"listChanged": false,
				},
			},
			"serverInfo": map[string]any{
				"name":    ServerName,
				"version": ServerVersion,
			},
			"instructions": ServerInstructions,
		}, nil

	case "ping":
		return map[string]any{}, nil

	case "notifications/initialized", "notifications/cancelled":
		return map[string]any{}, nil

	case "tools/list":
		return map[string]any{
			"tools": d.registry.Definitions(),
		}, nil

	case "tools/call":
		trimmedParams := bytes.TrimSpace(params)
		if len(trimmedParams) == 0 || bytes.Equal(trimmedParams, []byte("null")) {
			return nil, &rpcError{Code: codeInvalidParams, Message: "Invalid params: missing tool call parameters"}
		}
		var callParams struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		dec := json.NewDecoder(bytes.NewReader(trimmedParams))
		dec.UseNumber()
		if err := dec.Decode(&callParams); err != nil {
			return nil, &rpcError{Code: codeInvalidParams, Message: fmt.Sprintf("Invalid params: %v", err)}
		}
		if callParams.Name == "" {
			return nil, &rpcError{Code: codeInvalidParams, Message: "Invalid params: tool 'name' is required"}
		}

		res, err := d.registry.Call(ctx, callParams.Name, callParams.Arguments)
		if err != nil {
			if errors.Is(err, ErrUnknownTool) {
				return nil, &rpcError{Code: codeInvalidParams, Message: err.Error()}
			}
			return nil, &rpcError{Code: codeInvalidParams, Message: err.Error()}
		}
		return res, nil

	default:
		return nil, &rpcError{
			Code:    codeMethodNotFound,
			Message: fmt.Sprintf("Method not found: %s", method),
		}
	}
}

func isValidJSONRPCID(tok json.RawMessage) bool {
	if len(tok) == 0 {
		return false
	}
	if bytes.Equal(tok, []byte("null")) {
		return true
	}
	if tok[0] == '"' {
		var s string
		return json.Unmarshal(tok, &s) == nil
	}
	if tok[0] == '-' || (tok[0] >= '0' && tok[0] <= '9') {
		var n json.Number
		return json.Unmarshal(tok, &n) == nil
	}
	return false
}

func errorResponse(id json.RawMessage, code int, msg string) rpcResponse {
	return rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error: &rpcError{
			Code:    code,
			Message: msg,
		},
	}
}

func mustMarshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"internal serialization error"}}`)
	}
	return b
}
