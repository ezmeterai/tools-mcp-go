# Build stage
FROM golang:1.27-alpine AS builder

WORKDIR /app

# Install dependencies yang dibutuhkan untuk cgo jika ada (opsional, mcp-go murni Go)
RUN apk add --no-cache git ca-certificates tzdata

# Copy go mod and sum files
COPY go.mod go.sum ./

# Download dependencies
RUN go mod download

# Copy source code
COPY . .

# Build the binary
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /app/mcp-server ./cmd/server/main.go

# Final stage
FROM alpine:3.21

WORKDIR /app

# Install ca-certificates and tzdata for HTTPS and timezone support
RUN apk --no-cache add ca-certificates tzdata

# Copy binary from builder
COPY --from=builder /app/mcp-server /app/mcp-server
COPY --from=builder /app/migrations /app/migrations

# Expose port
EXPOSE 8080

# Run the binary
CMD ["/app/mcp-server"]
