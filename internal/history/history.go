package history

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const minRecordDuration = 3 * time.Second

type Record struct {
	ChannelID   string    `json:"channel_id"`
	ChannelName string    `json:"channel_name"`
	SourceURL   string    `json:"source_url,omitempty"`
	StartedAt   time.Time `json:"started_at"`
	EndedAt     time.Time `json:"ended_at"`
	DurationSec int64     `json:"duration_sec"`
}

type ChannelStat struct {
	ChannelID     string    `json:"channel_id"`
	ChannelName   string    `json:"channel_name"`
	Sessions      int       `json:"sessions"`
	TotalSec      int64     `json:"total_sec"`
	TotalMinutes  float64   `json:"total_minutes"`
	LastWatchedAt time.Time `json:"last_watched_at"`
}

type DayStat struct {
	Date         string        `json:"date"`
	TotalSec     int64         `json:"total_sec"`
	TotalMinutes float64       `json:"total_minutes"`
	Channels     []ChannelStat `json:"channels"`
}

type ActiveWatch struct {
	ChannelID   string    `json:"channel_id"`
	ChannelName string    `json:"channel_name"`
	SourceURL   string    `json:"source_url,omitempty"`
	StartedAt   time.Time `json:"started_at"`
	ElapsedSec  int64     `json:"elapsed_sec"`
}

type Summary struct {
	Days         int           `json:"days"`
	TotalSec     int64         `json:"total_sec"`
	TotalMinutes float64       `json:"total_minutes"`
	SessionCount int           `json:"session_count"`
	Active       *ActiveWatch  `json:"active,omitempty"`
	ByChannel    []ChannelStat `json:"by_channel"`
	ByDay        []DayStat     `json:"by_day"`
	Recent       []Record      `json:"recent"`
}

// Store appends completed watch sessions to a JSONL file and serves aggregated stats.
type Store struct {
	path string

	mu      sync.RWMutex
	records []Record
}

func NewStore(path string) (*Store, error) {
	s := &Store{path: path}
	if path != "" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, fmt.Errorf("create history dir: %w", err)
		}
		if err := s.loadExisting(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) loadExisting() error {
	f, err := os.Open(s.path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("open history file: %w", err)
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec Record
		if err := json.Unmarshal(line, &rec); err != nil {
			continue
		}
		if rec.DurationSec > 0 {
			s.records = append(s.records, rec)
		}
	}
	return scanner.Err()
}

// RecordWatch persists a completed watch session if it lasted at least minRecordDuration.
func (s *Store) RecordWatch(channelID, channelName, sourceURL string, startedAt, endedAt time.Time) error {
	if startedAt.IsZero() || endedAt.Before(startedAt) {
		return nil
	}
	dur := endedAt.Sub(startedAt)
	if dur < minRecordDuration {
		return nil
	}

	rec := Record{
		ChannelID:   channelID,
		ChannelName: channelName,
		SourceURL:   sourceURL,
		StartedAt:   startedAt,
		EndedAt:     endedAt,
		DurationSec: int64(dur.Round(time.Second).Seconds()),
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.records = append(s.records, rec)

	if s.path == "" {
		return nil
	}
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("append history file: %w", err)
	}
	defer f.Close()

	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	_, err = f.Write(b)
	return err
}

// Summarize aggregates records within the last N days (days <= 0 means all time).
func (s *Store) Summarize(days int, recentLimit int, active *ActiveWatch) Summary {
	if recentLimit <= 0 {
		recentLimit = 50
	}

	var cutoff time.Time
	if days > 0 {
		cutoff = time.Now().AddDate(0, 0, -days)
	}

	s.mu.RLock()
	filtered := make([]Record, 0, len(s.records))
	for _, r := range s.records {
		if !cutoff.IsZero() && r.EndedAt.Before(cutoff) {
			continue
		}
		filtered = append(filtered, r)
	}
	s.mu.RUnlock()

	out := Summary{
		Days:      days,
		Active:    active,
		ByChannel: make([]ChannelStat, 0),
		ByDay:     make([]DayStat, 0),
		Recent:    make([]Record, 0),
	}

	chMap := make(map[string]*ChannelStat)
	dayMap := make(map[string]map[string]*ChannelStat)
	dayTotal := make(map[string]int64)

	for _, r := range filtered {
		out.TotalSec += r.DurationSec
		out.SessionCount++

		cs, ok := chMap[r.ChannelID]
		if !ok {
			cs = &ChannelStat{ChannelID: r.ChannelID, ChannelName: r.ChannelName}
			chMap[r.ChannelID] = cs
		}
		if r.ChannelName != "" {
			cs.ChannelName = r.ChannelName
		}
		cs.Sessions++
		cs.TotalSec += r.DurationSec
		if r.EndedAt.After(cs.LastWatchedAt) {
			cs.LastWatchedAt = r.EndedAt
		}

		dayKey := r.StartedAt.Local().Format("2006-01-02")
		dayTotal[dayKey] += r.DurationSec
		if _, ok := dayMap[dayKey]; !ok {
			dayMap[dayKey] = make(map[string]*ChannelStat)
		}
		dcs, ok := dayMap[dayKey][r.ChannelID]
		if !ok {
			dcs = &ChannelStat{ChannelID: r.ChannelID, ChannelName: r.ChannelName}
			dayMap[dayKey][r.ChannelID] = dcs
		}
		dcs.Sessions++
		dcs.TotalSec += r.DurationSec
		if r.EndedAt.After(dcs.LastWatchedAt) {
			dcs.LastWatchedAt = r.EndedAt
		}
	}

	out.TotalMinutes = round1(float64(out.TotalSec) / 60.0)

	for _, cs := range chMap {
		cs.TotalMinutes = round1(float64(cs.TotalSec) / 60.0)
		out.ByChannel = append(out.ByChannel, *cs)
	}
	sort.Slice(out.ByChannel, func(i, j int) bool {
		if out.ByChannel[i].TotalSec != out.ByChannel[j].TotalSec {
			return out.ByChannel[i].TotalSec > out.ByChannel[j].TotalSec
		}
		return out.ByChannel[i].LastWatchedAt.After(out.ByChannel[j].LastWatchedAt)
	})

	dayKeys := make([]string, 0, len(dayMap))
	for k := range dayMap {
		dayKeys = append(dayKeys, k)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(dayKeys)))
	for _, dk := range dayKeys {
		ds := DayStat{
			Date:         dk,
			TotalSec:     dayTotal[dk],
			TotalMinutes: round1(float64(dayTotal[dk]) / 60.0),
			Channels:     make([]ChannelStat, 0, len(dayMap[dk])),
		}
		for _, dcs := range dayMap[dk] {
			dcs.TotalMinutes = round1(float64(dcs.TotalSec) / 60.0)
			ds.Channels = append(ds.Channels, *dcs)
		}
		sort.Slice(ds.Channels, func(i, j int) bool {
			return ds.Channels[i].TotalSec > ds.Channels[j].TotalSec
		})
		out.ByDay = append(out.ByDay, ds)
	}

	// Recent records newest first.
	for i := len(filtered) - 1; i >= 0 && len(out.Recent) < recentLimit; i-- {
		out.Recent = append(out.Recent, filtered[i])
	}
	return out
}

func round1(v float64) float64 {
	return float64(int64(v*10+0.5)) / 10.0
}
