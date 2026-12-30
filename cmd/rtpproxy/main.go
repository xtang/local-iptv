package main

import (
	"context"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	listenAddr := flag.String("listen", ":4022", "HTTP listen address (e.g. 192.168.1.10:4022)")
	ifaceName := flag.String("iface", "", "Network interface for joining multicast groups (e.g. eth1)")
	readBufMB := flag.Int("read-buf-mb", 4, "UDP receive buffer size in MB")
	readTimeout := flag.Duration("read-timeout", 8*time.Second, "Timeout waiting for multicast packets")
	flag.Parse()

	var ifi *net.Interface
	if strings.TrimSpace(*ifaceName) != "" {
		var err error
		ifi, err = net.InterfaceByName(strings.TrimSpace(*ifaceName))
		if err != nil {
			slog.Error("failed to find multicast interface", "iface", *ifaceName, "err", err)
			os.Exit(1)
		}
	}

	readBufBytes := *readBufMB * 1024 * 1024
	if readBufBytes < 256*1024 {
		readBufBytes = 256 * 1024
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/rtp/", func(w http.ResponseWriter, r *http.Request) {
		serveMulticast(w, r, ifi, readBufBytes, *readTimeout, true)
	})
	mux.HandleFunc("/udp/", func(w http.ResponseWriter, r *http.Request) {
		serveMulticast(w, r, ifi, readBufBytes, *readTimeout, false)
	})

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		slog.Info("shutting down rtpproxy")
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	slog.Info("rtpproxy listening", "addr", *listenAddr, "iface", *ifaceName, "read_buf_mb", *readBufMB)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("rtpproxy server error", "err", err)
		os.Exit(1)
	}
}

func serveMulticast(w http.ResponseWriter, r *http.Request, ifi *net.Interface, readBufBytes int, readTimeout time.Duration, stripRTP bool) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	prefix := "/udp/"
	if stripRTP {
		prefix = "/rtp/"
	}
	target := strings.TrimPrefix(r.URL.Path, prefix)
	target = strings.Trim(target, "/")
	groupAddr, err := parseMulticastTarget(target)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.Header().Set("Content-Type", "video/mp2t")
	w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}

	// Re-resolve interface dynamically if provided so temporary link flap recovers cleanly.
	activeIfi := ifi
	if ifi != nil {
		if refreshed, rerr := net.InterfaceByName(ifi.Name); rerr == nil {
			activeIfi = refreshed
		}
	}

	conn, err := net.ListenMulticastUDP("udp4", activeIfi, groupAddr)
	if err != nil {
		slog.Warn("multicast join failed", "group", groupAddr.String(), "err", err)
		http.Error(w, "multicast join failed: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer conn.Close()

	_ = conn.SetReadBuffer(readBufBytes)

	// Unblock Read immediately if the HTTP client disconnects.
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-r.Context().Done():
			_ = conn.SetReadDeadline(time.Now())
		case <-done:
		}
	}()

	slog.Info("multicast stream started", "group", groupAddr.String(), "rtp", stripRTP, "remote", r.RemoteAddr)
	defer slog.Info("multicast stream ended", "group", groupAddr.String(), "remote", r.RemoteAddr)

	pkt := make([]byte, 65536)
	outBuf := make([]byte, 0, 32*1024)
	flusher, canFlush := w.(http.Flusher)
	headerWritten := false
	var lastSeq uint16
	hasSeq := false
	var drops uint64

	for {
		if r.Context().Err() != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(readTimeout))
		n, _, err := conn.ReadFromUDP(pkt)
		if err != nil {
			if r.Context().Err() != nil {
				return
			}
			if !headerWritten {
				http.Error(w, "no multicast packets received", http.StatusGatewayTimeout)
			}
			slog.Warn("multicast read error", "group", groupAddr.String(), "err", err, "rtp_drops", drops)
			return
		}

		payload := pkt[:n]
		if stripRTP {
			var seq uint16
			var isRTP bool
			payload, seq, isRTP = stripRTPHeader(payload)
			if isRTP {
				if hasSeq {
					if diff := uint16(seq - lastSeq); diff > 1 && diff < 1000 {
						drops += uint64(diff - 1)
					}
				}
				lastSeq = seq
				hasSeq = true
			}
		}
		if len(payload) == 0 {
			continue
		}

		if !headerWritten {
			w.WriteHeader(http.StatusOK)
			headerWritten = true
		}

		outBuf = append(outBuf, payload...)
		if len(outBuf) >= 24*1024 {
			if _, werr := w.Write(outBuf); werr != nil {
				return
			}
			if canFlush {
				flusher.Flush()
			}
			outBuf = outBuf[:0]
		}
	}
}

func parseMulticastTarget(raw string) (*net.UDPAddr, error) {
	host, portStr, err := net.SplitHostPort(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid multicast address %q (expected ip:port)", raw)
	}
	ip := net.ParseIP(host)
	if ip == nil || ip.To4() == nil || !ip.IsMulticast() {
		return nil, fmt.Errorf("address %q is not a valid IPv4 multicast address", host)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("invalid port %q", portStr)
	}
	return &net.UDPAddr{IP: ip.To4(), Port: port}, nil
}

// stripRTPHeader removes an RFC 3550 RTP header (including CSRC, extension, and padding)
// and returns the inner MPEG-TS payload. If the packet already begins with raw MPEG-TS sync
// byte 0x47 (or isn't RTP v2), it is returned unmodified.
func stripRTPHeader(pkt []byte) (payload []byte, seq uint16, isRTP bool) {
	if len(pkt) < 12 {
		return pkt, 0, false
	}
	// Raw MPEG-TS packet without RTP encapsulation starts with 0x47 (version bits = 1).
	if pkt[0] == 0x47 {
		return pkt, 0, false
	}
	version := pkt[0] >> 6
	if version != 2 {
		return pkt, 0, false
	}

	padding := (pkt[0] & 0x20) != 0
	extension := (pkt[0] & 0x10) != 0
	csrcCount := int(pkt[0] & 0x0f)
	seq = binary.BigEndian.Uint16(pkt[2:4])

	offset := 12 + csrcCount*4
	if offset > len(pkt) {
		return nil, seq, true
	}

	if extension {
		if offset+4 > len(pkt) {
			return nil, seq, true
		}
		extWords := int(binary.BigEndian.Uint16(pkt[offset+2 : offset+4]))
		offset += 4 + extWords*4
		if offset > len(pkt) {
			return nil, seq, true
		}
	}

	end := len(pkt)
	if padding {
		padLen := int(pkt[len(pkt)-1])
		if padLen == 0 || padLen > end-offset {
			return nil, seq, true
		}
		end -= padLen
	}

	return pkt[offset:end], seq, true
}
