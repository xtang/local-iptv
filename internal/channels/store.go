package channels

import (
	"context"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"local-iptv/internal/config"
)

type Channel struct {
	ID             string                `json:"id"`
	Name           string                `json:"name"`
	Group          string                `json:"group,omitempty"`
	Logo           string                `json:"logo,omitempty"`
	Sources        []config.StreamSource `json:"-"`
	SourceCount    int                   `json:"source_count"`
	Match          []string              `json:"-"`
	InputFormat    string                `json:"-"`
	TranscodeAudio *bool                 `json:"-"`
	TranscodeVideo *bool                 `json:"-"`
}

type Store struct {
	cfg    config.SourcesConfig
	ipv4   bool
	ua     string
	client *http.Client

	mu          sync.RWMutex
	channels    []Channel
	byID        map[string]Channel
	failedUntil map[string]time.Time
	catalogSig  string
	lastRefresh time.Time
	lastErr     string
}

func NewStore(sourcesCfg config.SourcesConfig, ipv4Only bool, userAgent string) *Store {
	return &Store{
		cfg:         sourcesCfg,
		ipv4:        ipv4Only,
		ua:          userAgent,
		client:      &http.Client{Timeout: 20 * time.Second},
		byID:        make(map[string]Channel),
		failedUntil: make(map[string]time.Time),
	}
}

func (s *Store) UpdateConfig(sourcesCfg config.SourcesConfig, ipv4Only bool, userAgent string) {
	s.mu.Lock()
	s.cfg = sourcesCfg
	s.ipv4 = ipv4Only
	s.ua = userAgent
	s.failedUntil = make(map[string]time.Time)
	s.mu.Unlock()
}

func (s *Store) Refresh(ctx context.Context) error {
	s.mu.RLock()
	cfg := s.cfg
	ipv4 := s.ipv4
	ua := s.ua
	s.mu.RUnlock()

	var allEntries []Entry
	var errs []string

	for _, src := range cfg.M3U {
		src = strings.TrimSpace(src)
		if src == "" {
			continue
		}
		entries, err := s.loadM3USource(ctx, src, ipv4, ua)
		if err != nil {
			slog.Warn("failed to load m3u source", "source", src, "err", err)
			errs = append(errs, fmt.Sprintf("%s: %v", src, err))
			continue
		}
		slog.Info("loaded m3u source", "source", src, "entries", len(entries))
		allEntries = append(allEntries, entries...)
	}

	built := buildChannelsFromConfig(cfg, ipv4, allEntries)
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(built) == 0 && len(s.channels) > 0 && len(errs) > 0 {
		s.lastErr = strings.Join(errs, "; ")
		return fmt.Errorf("all m3u sources failed (keeping previous %d channels): %s", len(s.channels), s.lastErr)
	}

	s.channels = built
	s.byID = make(map[string]Channel, len(built))
	for _, ch := range built {
		s.byID[ch.ID] = ch
	}
	s.catalogSig = computeCatalogSignature(built)
	s.lastRefresh = time.Now()
	s.lastErr = strings.Join(errs, "; ")
	slog.Info("channel catalog ready", "channels", len(built))
	return nil
}

func (s *Store) StartAutoRefresh(ctx context.Context) {
	s.mu.RLock()
	interval := time.Duration(s.cfg.RefreshIntervalMin) * time.Minute
	s.mu.RUnlock()
	if interval <= 0 {
		return
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := s.Refresh(ctx); err != nil {
					slog.Warn("periodic m3u refresh failed", "err", err)
				} else {
					s.ProbeAllSources(ctx)
				}
			}
		}
	}()
}

func (s *Store) List() []Channel {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Channel, len(s.channels))
	copy(out, s.channels)
	return out
}

func (s *Store) Get(id string) (Channel, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ch, ok := s.byID[id]
	if !ok {
		return Channel{}, false
	}
	// Return sources ordered with healthy URLs first, recently failed URLs last.
	now := time.Now()
	healthy := make([]config.StreamSource, 0, len(ch.Sources))
	cooling := make([]config.StreamSource, 0)
	for _, src := range ch.Sources {
		if until, bad := s.failedUntil[src.URL]; bad && until.After(now) {
			cooling = append(cooling, src)
		} else {
			healthy = append(healthy, src)
		}
	}
	ch.Sources = append(healthy, cooling...)
	return ch, true
}

func (s *Store) MarkSourceFailed(rawURL string, cooldown time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failedUntil[rawURL] = time.Now().Add(cooldown)
}

func (s *Store) MarkSourceHealthy(rawURL string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.failedUntil, rawURL)
}

func (s *Store) Status() (count int, lastRefresh time.Time, lastErr string) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.channels), s.lastRefresh, s.lastErr
}

// CatalogSignature returns a deterministic fingerprint of the current visible channel list
// (ID, name, section order) so web clients can auto-refresh when channels are added, removed, or renamed.
func (s *Store) CatalogSignature() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.catalogSig
}

func computeCatalogSignature(chs []Channel) string {
	h := fnv.New64a()
	for _, ch := range chs {
		_, _ = h.Write([]byte(ch.ID))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(ch.Name))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(ch.Group))
		_, _ = h.Write([]byte{'\n'})
	}
	return fmt.Sprintf("%016x", h.Sum64())
}

func (s *Store) loadM3USource(ctx context.Context, src string, ipv4 bool, ua string) ([]Entry, error) {
	var rc io.ReadCloser
	if strings.HasPrefix(src, "http://") || strings.HasPrefix(src, "https://") {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, src, nil)
		if err != nil {
			return nil, err
		}
		if ua != "" {
			req.Header.Set("User-Agent", ua)
		}
		resp, err := s.client.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			resp.Body.Close()
			return nil, fmt.Errorf("http %d", resp.StatusCode)
		}
		rc = resp.Body
	} else {
		f, err := os.Open(src)
		if err != nil {
			return nil, err
		}
		rc = f
	}
	defer rc.Close()
	return ParseM3U(rc, ipv4)
}

func buildChannelsFromConfig(cfg config.SourcesConfig, ipv4 bool, entries []Entry) []Channel {
	// Index parsed entries by normalized name / tvg-name / tvg-id.
	byKey := make(map[string][]Entry)
	order := make([]string, 0)
	for _, e := range entries {
		keys := uniqueKeys(e.Name, e.TvgNam, e.TvgID)
		if len(keys) == 0 {
			continue
		}
		primary := keys[0]
		if _, exists := byKey[primary]; !exists {
			order = append(order, primary)
		}
		for _, k := range keys {
			byKey[k] = append(byKey[k], e)
		}
	}

	if len(cfg.FavoriteChannels) > 0 {
		out := make([]Channel, 0, len(cfg.FavoriteChannels))
		for idx, fav := range cfg.FavoriteChannels {
			id := strings.TrimSpace(fav.ID)
			if id == "" {
				id = fmt.Sprintf("ch%d", idx+1)
			}
			ch := Channel{
				ID:             id,
				Name:           fav.Name,
				Group:          strings.TrimSpace(fav.Section),
				Match:          append([]string(nil), fav.Match...),
				InputFormat:    strings.TrimSpace(fav.InputFormat),
				TranscodeAudio: fav.TranscodeAudio,
				TranscodeVideo: fav.TranscodeVideo,
			}
			seenURL := make(map[string]struct{})
			addSrc := func(src config.StreamSource, checkExclude bool) {
				if src.URL == "" {
					return
				}
				if ipv4 && isIPv6URL(src.URL) {
					return
				}
				if checkExclude && matchesAnyPattern(src.URL, cfg.ExcludeURLPatterns) {
					return
				}
				if _, dup := seenURL[src.URL]; dup {
					return
				}
				seenURL[src.URL] = struct{}{}
				ch.Sources = append(ch.Sources, src)
			}

			for _, manual := range fav.ManualURLs {
				addSrc(manual, false)
			}

			manualOnly := len(ch.Sources) > 0 && cfg.PreferManualOnly
			if fav.ManualOnly != nil && len(ch.Sources) > 0 {
				manualOnly = *fav.ManualOnly
			}

			matchNames := fav.Match
			if len(matchNames) == 0 {
				matchNames = []string{fav.Name}
			}
			for _, m := range matchNames {
				k := NormalizeName(m)
				if k == "" {
					continue
				}
				for _, e := range byKey[k] {
					if ch.Logo == "" && e.Logo != "" {
						ch.Logo = e.Logo
					}
					if ch.Group == "" && e.Group != "" {
						ch.Group = e.Group
					}
					if !manualOnly {
						addSrc(e.Source, true)
					}
				}
			}
			ch.SourceCount = len(ch.Sources)
			if ch.SourceCount > 0 {
				out = append(out, ch)
			}
		}
		return out
	}

	if !cfg.ShowAllIfNoFavorites {
		return nil
	}

	out := make([]Channel, 0, min(len(order), cfg.MaxChannels))
	for i, key := range order {
		if len(out) >= cfg.MaxChannels {
			break
		}
		list := byKey[key]
		if len(list) == 0 {
			continue
		}
		ch := Channel{
			ID:    fmt.Sprintf("ch%d", i+1),
			Name:  list[0].Name,
			Group: list[0].Group,
			Logo:  list[0].Logo,
		}
		seen := make(map[string]struct{})
		for _, e := range list {
			if matchesAnyPattern(e.Source.URL, cfg.ExcludeURLPatterns) {
				continue
			}
			if _, dup := seen[e.Source.URL]; dup {
				continue
			}
			seen[e.Source.URL] = struct{}{}
			ch.Sources = append(ch.Sources, e.Source)
		}
		ch.SourceCount = len(ch.Sources)
		if ch.SourceCount > 0 {
			out = append(out, ch)
		}
	}
	return out
}

func uniqueKeys(vals ...string) []string {
	seen := make(map[string]struct{}, len(vals))
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		k := NormalizeName(v)
		if k == "" {
			continue
		}
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, k)
	}
	return out
}
