package controller

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"local-iptv/internal/channels"
	"local-iptv/internal/config"
	"local-iptv/internal/dlna"
	"local-iptv/internal/stream"
)

type fakeDLNA struct {
	mu            sync.Mutex
	failFirst     bool
	failFirstPlay bool
	calls         []string
	lastURI       string
	setAttempts   int
	playAttempts  int
}

func (f *fakeDLNA) Stop(ctx context.Context, dev dlna.Device) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "Stop:"+dev.ControlURL)
	return nil
}

func (f *fakeDLNA) SetAVTransportURI(ctx context.Context, dev dlna.Device, streamURL, title, protocolInfo string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setAttempts++
	f.calls = append(f.calls, "SetURI:"+dev.ControlURL)
	if f.failFirst && f.setAttempts == 1 {
		return errors.New("connection refused (stale port)")
	}
	f.lastURI = streamURL
	return nil
}

func (f *fakeDLNA) Play(ctx context.Context, dev dlna.Device) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.playAttempts++
	f.calls = append(f.calls, "Play:"+dev.ControlURL)
	if f.failFirstPlay && f.playAttempts == 1 {
		return errors.New("soap Play failed: http 500: UPnP 701 (Transition not available)")
	}
	return nil
}

func TestPlayerPlayRetryAndStop(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed locally")
	}

	cfg := config.Default()
	cfg.AdvertiseHost = "192.168.1.100"
	cfg.ListenAddr = ":8080"
	cfg.DLNA.PlayDelayMs = 10
	cfg.Stream.IdleGraceSec = 5
	cfg.Sources.FavoriteChannels = []config.FavoriteChannel{
		{
			ID:         "bars",
			Name:       "测试彩条",
			ManualURLs: []config.StreamSource{{URL: "test://bars"}},
		},
	}

	store := channels.NewStore(cfg.Sources, true, "TestUA")
	if err := store.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh failed: %v", err)
	}

	mgr := stream.NewManager(cfg.Stream, store)
	defer mgr.StopAll()

	player := NewPlayer(cfg, store, mgr)

	discCount := 0
	fakeCli := &fakeDLNA{failFirst: true, failFirstPlay: true}
	player.SetDLNAHooks(
		fakeCli,
		func(ctx context.Context, ifaceName string, timeout time.Duration) ([]dlna.Device, error) {
			discCount++
			port := "49152"
			if discCount > 1 {
				port = "49153" // Simulate DLNA renderer changing control port after reboot.
			}
			return []dlna.Device{{
				FriendlyName: "LivingRoom-DMR",
				HostIP:       "192.168.1.50",
				Location:     "http://192.168.1.50:" + port + "/desc.xml",
				ControlURL:   "http://192.168.1.50:" + port + "/ctl",
				ServiceType:  "urn:schemas-upnp-org:service:AVTransport:1",
			}}, nil
		},
		nil,
	)

	if err := player.PlayChannel(context.Background(), "bars"); err != nil {
		t.Fatalf("PlayChannel failed: %v", err)
	}

	if discCount != 2 {
		t.Fatalf("expected SSDP rediscovery on first SOAP failure (discCount=2), got %d", discCount)
	}
	if fakeCli.playAttempts != 2 {
		t.Fatalf("expected Play retry on transient 701 error (playAttempts=2), got %d", fakeCli.playAttempts)
	}
	if !strings.HasPrefix(fakeCli.lastURI, "http://192.168.1.100:8080/stream/bars.ts?sid=") {
		t.Fatalf("unexpected cast URI: %s", fakeCli.lastURI)
	}

	st := player.Status()
	if st.State != StatePlaying || st.ChannelID != "bars" || !st.StreamRunning {
		t.Fatalf("unexpected playing status: %+v", st)
	}
	if st.CatalogVersion == "" {
		t.Fatalf("expected non-empty CatalogVersion in status")
	}
	initialCatalogVer := st.CatalogVersion

	// Verify status self-heals from StateError if a renderer connects and streams anyway.
	ch, _ := store.Get("bars")
	sess, err := mgr.GetOrStart(context.Background(), ch)
	if err != nil {
		t.Fatalf("GetOrStart failed: %v", err)
	}
	_, unsub, err := sess.Subscribe()
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	player.setState(StateError, "bars", "测试彩条", "投屏播放失败: timeout")
	healed := player.Status()
	unsub()
	if healed.State != StatePlaying || healed.LastError != "" || healed.ChannelID != "bars" {
		t.Fatalf("expected status self-heal to StatePlaying when client is streaming, got %+v", healed)
	}

	if err := player.Stop(context.Background()); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	st = player.Status()
	if st.State != StateIdle || st.StreamRunning {
		t.Fatalf("expected idle status after Stop, got %+v", st)
	}

	// Verify CatalogVersion changes after a hot-reload alters the channel list.
	updatedSources := cfg.Sources
	updatedSources.FavoriteChannels = append(append([]config.FavoriteChannel(nil), cfg.Sources.FavoriteChannels...), config.FavoriteChannel{
		ID:         "bars2",
		Name:       "测试彩条2",
		ManualURLs: []config.StreamSource{{URL: "test://bars"}},
	})
	store.UpdateConfig(updatedSources, true, "TestUA")
	if err := store.Refresh(context.Background()); err != nil {
		t.Fatalf("second Refresh failed: %v", err)
	}
	if nextVer := player.Status().CatalogVersion; nextVer == "" || nextVer == initialCatalogVer {
		t.Fatalf("expected CatalogVersion to change after catalog update, stayed %q", nextVer)
	}
}

func TestProbeDeviceClearsOfflineCacheAndRediscoversOnline(t *testing.T) {
	cfg := config.Default()
	cfg.DLNA.SSDPTimeoutSec = 1
	store := channels.NewStore(cfg.Sources, true, "TestUA")
	mgr := stream.NewManager(cfg.Stream, store)
	defer mgr.StopAll()

	player := NewPlayer(cfg, store, mgr)

	online := true
	dev := dlna.Device{
		FriendlyName: "LivingRoom-DMR",
		HostIP:       "192.168.1.50",
		Location:     "http://192.168.1.50:49152/desc.xml",
		ControlURL:   "http://192.168.1.50:49152/ctl",
		ServiceType:  "urn:schemas-upnp-org:service:AVTransport:1",
	}

	player.SetDLNAHooks(
		&fakeDLNA{},
		func(ctx context.Context, ifaceName string, timeout time.Duration) ([]dlna.Device, error) {
			if online {
				return []dlna.Device{dev}, nil
			}
			return nil, nil
		},
		nil,
	)
	player.SetDeviceCheckHook(func(ctx context.Context, d dlna.Device) error {
		if online {
			return nil
		}
		return errors.New("connection timed out")
	})

	// Initial probe discovers the powered-on TV.
	player.ProbeDevice(context.Background())
	if st := player.Status(); st.Device == nil || st.Device.FriendlyName != "LivingRoom-DMR" {
		t.Fatalf("expected ProbeDevice to find online TV, got %+v", st.Device)
	}

	// Simulate TV turning off; after cooldown, ProbeDevice clears stale cached device.
	online = false
	player.probeMu.Lock()
	player.lastProbeAt = time.Time{}
	player.probeMu.Unlock()

	player.ProbeDevice(context.Background())
	if st := player.Status(); st.Device != nil {
		t.Fatalf("expected ProbeDevice to clear offline TV from cache, still got %+v", st.Device)
	}

	// Simulate TV turning back on; ProbeDevice detects it on next page open.
	online = true
	player.probeMu.Lock()
	player.lastProbeAt = time.Time{}
	player.probeMu.Unlock()

	player.ProbeDevice(context.Background())
	if st := player.Status(); st.Device == nil || st.Device.FriendlyName != "LivingRoom-DMR" {
		t.Fatalf("expected ProbeDevice to rediscover TV once back online, got %+v", st.Device)
	}
}
