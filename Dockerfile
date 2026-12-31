FROM golang:1.26-alpine AS builder

WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY internal ./internal

RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/local-iptv ./cmd/server && \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/local-iptv-probe ./cmd/probe

FROM alpine:3.21

RUN apk add --no-cache ffmpeg mesa-va-gallium ca-certificates tzdata

ENV TZ=Asia/Shanghai
ENV IPTV_CONFIG=/config/config.json

WORKDIR /app
COPY --from=builder /out/local-iptv /usr/local/bin/local-iptv
COPY --from=builder /out/local-iptv-probe /usr/local/bin/local-iptv-probe
COPY configs/config.example.json /config/config.json

EXPOSE 8080

ENTRYPOINT ["local-iptv"]
