package mcp

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
)

// ServeStdio reads newline-delimited JSON-RPC 2.0 requests from r and writes responses to w.
func ServeStdio(ctx context.Context, r io.Reader, w io.Writer, dispatcher *Dispatcher) error {
	scanner := bufio.NewScanner(r)
	const maxLineBytes = 2 * 1024 * 1024
	scanner.Buffer(make([]byte, 0, 64*1024), maxLineBytes)

	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}

		resp, isNotificationOnly := dispatcher.HandlePayload(ctx, line)
		if isNotificationOnly || len(resp) == 0 {
			continue
		}
		if _, err := fmt.Fprintf(w, "%s\n", resp); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return nil
}
