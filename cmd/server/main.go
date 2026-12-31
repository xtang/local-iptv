package main

import (
	"context"
	"encoding/json"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"local-iptv/internal/channels"
	"local-iptv/internal/config"
	"local-iptv/internal/controller"
	"local-iptv/internal/epg"
	"local-iptv/internal/history"
	"local-iptv/internal/stream"
	"local-iptv/internal/web"
)

func main() {
	cfgPath := flag.String("config", os.Getenv("IPTV_CONFIG"), "path to JSON config file")
	flag.Parse()

	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		slog.Error("load config failed", "err", err)
		os.Exit(1)
	}

	ctx, stopSig := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSig()

	store := channels.NewStore(cfg.Sources, cfg.Stream.IPv4Only, cfg.Stream.UserAgent)
	if err := store.Refresh(ctx); err != nil {
		slog.Warn("initial channel refresh had errors", "err", err)
	}
	go store.ProbeAllSources(ctx)
	store.StartAutoRefresh(ctx)

	epgStore := epg.NewStore(cfg.EPG, cfg.Stream.UserAgent)
	if epgStore.Enabled() {
		go func() {
			if err := epgStore.Refresh(ctx); err != nil {
				slog.Warn("initial epg refresh failed", "err", err)
			}
		}()
	}
	epgStore.StartAutoRefresh(ctx)

	histStore, err := history.NewStore(cfg.HistoryPath)
	if err != nil {
		slog.Warn("history store disabled due to init error", "path", cfg.HistoryPath, "err", err)
		histStore, _ = history.NewStore("")
	} else {
		slog.Info("watch history enabled", "path", cfg.HistoryPath)
	}

	streamMgr := stream.NewManager(cfg.Stream, store)
	streamMgr.SetWatchRecorder(histStore)
	player := controller.NewPlayer(cfg, store, streamMgr)

	// Hot-reload channels, EPG, and runtime settings without interrupting active TV playback.
	var (
		reloadMu      sync.Mutex
		cfgStatMu     sync.Mutex
		cfgLastMod    time.Time
		cfgLastSize   int64
	)
	recordConfigStat := func() {
		if strings.TrimSpace(*cfgPath) == "" {
			return
		}
		if info, err := os.Stat(*cfgPath); err == nil {
			cfgStatMu.Lock()
			cfgLastMod = info.ModTime()
			cfgLastSize = info.Size()
			cfgStatMu.Unlock()
		}
	}
	recordConfigStat()

	reloadConfig := func(rCtx context.Context, trigger string) (int, error) {
		reloadMu.Lock()
		defer reloadMu.Unlock()

		recordConfigStat()
		newCfg, err := config.Load(*cfgPath)
		if err != nil {
			slog.Warn("config hot-reload rejected (keeping previous config)", "trigger", trigger, "err", err)
			return len(store.List()), err
		}

		store.UpdateConfig(newCfg.Sources, newCfg.Stream.IPv4Only, newCfg.Stream.UserAgent)
		epgStore.UpdateConfig(newCfg.EPG, newCfg.Stream.UserAgent)
		streamMgr.UpdateConfig(newCfg.Stream)
		player.UpdateConfig(newCfg)

		if err := store.Refresh(rCtx); err != nil {
			slog.Warn("channel refresh during hot-reload had errors", "trigger", trigger, "err", err)
		}
		go store.ProbeAllSources(ctx)
		if epgStore.Enabled() {
			go func() {
				if err := epgStore.Refresh(ctx); err != nil {
					slog.Warn("epg refresh during hot-reload failed", "trigger", trigger, "err", err)
				}
			}()
		}

		chCount := len(store.List())
		slog.Info("config hot-reloaded without interrupting playback", "trigger", trigger, "channels", chCount)
		return chCount, nil
	}

	// Listen for SIGHUP (e.g. `docker kill -s HUP local-iptv`) to trigger hot-reload.
	hupCh := make(chan os.Signal, 1)
	signal.Notify(hupCh, syscall.SIGHUP)
	go func() {
		defer signal.Stop(hupCh)
		for {
			select {
			case <-ctx.Done():
				return
			case <-hupCh:
				rCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
				_, _ = reloadConfig(rCtx, "sighup")
				cancel()
			}
		}
	}()

	// Automatically hot-reload when the config file changes on disk (works cleanly across Docker bind mounts).
	if strings.TrimSpace(*cfgPath) != "" {
		go watchConfigFile(ctx, *cfgPath, func(mod time.Time, size int64) bool {
			cfgStatMu.Lock()
			changed := !mod.Equal(cfgLastMod) || size != cfgLastSize
			if changed {
				cfgLastMod = mod
				cfgLastSize = size
			}
			cfgStatMu.Unlock()
			return changed
		}, func() {
			rCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
			_, _ = reloadConfig(rCtx, "file-watch")
			cancel()
		})
	}

	// Run initial SSDP discovery asynchronously so startup never blocks even if TV is off.
	go func() {
		discCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if _, _, err := player.RescanDevices(discCtx); err != nil {
			slog.Warn("initial DLNA scan found no active renderer (will retry on play)", "err", err)
		}
	}()

	mux := http.NewServeMux()
	mux.Handle("/stream/", stream.NewHandler(store, streamMgr))

	mux.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("/api/channels", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		_, refreshedAt, lastErr := store.Status()
		writeJSON(w, http.StatusOK, map[string]any{
			"channels":        store.List(),
			"catalog_version": store.CatalogSignature(),
			"refreshed_at":    refreshedAt,
			"last_error":      lastErr,
		})
	})

	mux.HandleFunc("/api/channels/refresh", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		if err := store.Refresh(r.Context()); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		go store.ProbeAllSources(ctx)
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "channels": len(store.List())})
	})

	mux.HandleFunc("/api/reload", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		chCount, err := reloadConfig(r.Context(), "api")
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "channels": chCount})
	})

	mux.HandleFunc("/api/epg", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		writeJSON(w, http.StatusOK, epgStore.Query(time.Now(), store.List()))
	})

	mux.HandleFunc("/api/history", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		days := 30
		if raw := strings.TrimSpace(r.URL.Query().Get("days")); raw != "" {
			if n, err := strconv.Atoi(raw); err == nil && n >= 0 {
				days = n
			}
		}
		writeJSON(w, http.StatusOK, histStore.Summarize(days, 100, streamMgr.ActiveWatch()))
	})

	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		if r.URL.Query().Get("probe") == "1" {
			player.ProbeDevice(r.Context())
		}
		writeJSON(w, http.StatusOK, player.Status())
	})

	mux.HandleFunc("/api/play", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		var req struct {
			ID string `json:"id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.ID) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing channel id"})
			return
		}
		if err := player.PlayChannel(r.Context(), strings.TrimSpace(req.ID)); err != nil {
			slog.Warn("play request failed", "channel", req.ID, "err", err)
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, player.Status())
	})

	mux.HandleFunc("/api/stop", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		if err := player.Stop(r.Context()); err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, player.Status())
	})

	mux.HandleFunc("/api/devices/rescan", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		devs, selected, err := player.RescanDevices(r.Context())
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]any{
				"error":   err.Error(),
				"devices": devs,
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"device":  selected,
			"devices": devs,
		})
	})

	mux.HandleFunc("/api/devices/select", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}
		var req struct {
			Location string `json:"location"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || strings.TrimSpace(req.Location) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing location"})
			return
		}
		dev, err := player.SelectDevice(strings.TrimSpace(req.Location))
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"device": dev})
	})

	mux.Handle("/", web.Handler())

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		<-ctx.Done()
		slog.Info("shutting down server")
		streamMgr.StopAll()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	slog.Info("local-iptv server listening", "addr", cfg.ListenAddr, "iface", cfg.DLNA.Interface)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("server failed", "err", err)
		os.Exit(1)
	}
}

func watchConfigFile(ctx context.Context, path string, isChanged func(time.Time, int64) bool, onChange func()) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			info, err := os.Stat(path)
			if err != nil {
				continue
			}
			if !isChanged(info.ModTime(), info.Size()) {
				continue
			}
			onChange()
		}
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
