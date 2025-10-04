# GitHub Action container for brokentail

# --- build stage ---
FROM golang:1.22-alpine AS build
WORKDIR /src

# Pre-fetch modules
COPY go.mod go.sum ./
RUN go mod download

# Copy source and build
COPY . .
RUN CGO_ENABLED=0 go build -o /out/brokentail .

# --- runtime stage ---
FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=build /out/brokentail /usr/local/bin/brokentail
COPY entrypoint.sh /entrypoint.sh
RUN chmod +x /usr/local/bin/brokentail /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]
