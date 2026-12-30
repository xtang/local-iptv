package stream

import (
	"log/slog"
	"net/http"
	"strings"

	"local-iptv/internal/channels"
	"local-iptv/internal/dlna"
)

type ChannelLookup interface {
	Get(id string) (channels.Channel, bool)
}

type Handler struct {
	store   ChannelLookup
	manager *Manager
}

func NewHandler(store ChannelLookup, manager *Manager) *Handler {
	return &Handler{
		store:   store,
		manager: manager,
	}
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/stream/")
	id = strings.TrimSuffix(id, ".ts")
	id = strings.Trim(id, "/")

	slog.Info("stream request",
		"method", r.Method,
		"path", r.URL.RequestURI(),
		"remote", r.RemoteAddr,
		"ua", r.UserAgent(),
		"range", r.Header.Get("Range"),
		"transferMode", r.Header.Get("transferMode.dlna.org"),
		"getcontentFeatures", r.Header.Get("getcontentFeatures.dlna.org"),
	)

	ch, ok := h.store.Get(id)
	if !ok {
		http.Error(w, "channel not found", http.StatusNotFound)
		return
	}

	writeDLNAStreamHeaders(w)

	// CRITICAL: respond cleanly to DLNA HEAD probes without spawning FFmpeg.
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	sess, err := h.manager.GetOrStart(r.Context(), ch)
	if err != nil {
		slog.Error("failed to start stream for request", "channel", id, "err", err)
		http.Error(w, "upstream unavailable: "+err.Error(), http.StatusBadGateway)
		return
	}

	subCh, unsub, err := sess.Subscribe()
	if err != nil {
		http.Error(w, "stream closed", http.StatusServiceUnavailable)
		return
	}
	defer unsub()

	w.WriteHeader(http.StatusOK)
	flusher, canFlush := w.(http.Flusher)

	for {
		select {
		case <-r.Context().Done():
			slog.Info("stream client disconnected", "channel", id, "remote", r.RemoteAddr)
			return
		case chunk, ok := <-subCh:
			if !ok {
				return
			}
			if _, err := w.Write(chunk); err != nil {
				slog.Info("stream client write ended", "channel", id, "remote", r.RemoteAddr, "err", err)
				return
			}
			if canFlush {
				flusher.Flush()
			}
		}
	}
}

func writeDLNAStreamHeaders(w http.ResponseWriter) {
	hdr := w.Header()
	hdr.Set("Content-Type", "video/mp2t")
	hdr.Set("Cache-Control", "no-cache, no-store, must-revalidate")
	hdr.Set("Pragma", "no-cache")
	hdr.Set("Accept-Ranges", "none")
	// Preserve exact DLNA header casing required by strict hardware renderers.
	hdr["transferMode.dlna.org"] = []string{"Streaming"}
	hdr["contentFeatures.dlna.org"] = []string{strings.TrimPrefix(dlna.DefaultMPEGTSProtocolInfo, "http-get:*:video/mp2t:")}
}
