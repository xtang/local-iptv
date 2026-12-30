package history

import (
	"path/filepath"
	"testing"
	"time"
)

func TestRecordPersistAndSummarize(t *testing.T) {
	dir := t.TempDir()
	filePath := filepath.Join(dir, "watch_history.jsonl")

	st, err := NewStore(filePath)
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}

	now := time.Now()
	// Ultra-short probe (<3s) must be ignored.
	if err := st.RecordWatch("cctv5", "CCTV-5 体育", "http://a", now.Add(-2*time.Second), now); err != nil {
		t.Fatal(err)
	}
	// Real watch sessions.
	if err := st.RecordWatch("cctv5", "CCTV-5 体育", "http://a", now.Add(-20*time.Minute), now.Add(-5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := st.RecordWatch("local1", "本地新闻综合", "https://example.invalid/local1.m3u8", now.Add(-5*time.Minute), now); err != nil {
		t.Fatal(err)
	}

	// Reload from disk to verify persistence across restarts.
	reloaded, err := NewStore(filePath)
	if err != nil {
		t.Fatalf("reload NewStore failed: %v", err)
	}

	sum := reloaded.Summarize(7, 10, nil)
	if sum.SessionCount != 2 {
		t.Fatalf("SessionCount = %d, want 2", sum.SessionCount)
	}
	if sum.TotalSec != 1200 {
		t.Fatalf("TotalSec = %d, want 1200", sum.TotalSec)
	}
	if len(sum.ByChannel) != 2 || sum.ByChannel[0].ChannelID != "cctv5" || sum.ByChannel[0].TotalSec != 900 {
		t.Fatalf("unexpected ByChannel: %+v", sum.ByChannel)
	}
	if len(sum.Recent) != 2 || sum.Recent[0].ChannelID != "local1" {
		t.Fatalf("expected newest session first in Recent, got: %+v", sum.Recent)
	}
	if len(sum.ByDay) == 0 || sum.ByDay[0].TotalSec != 1200 {
		t.Fatalf("unexpected ByDay: %+v", sum.ByDay)
	}
}
