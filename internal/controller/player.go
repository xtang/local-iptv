package controller

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"local-iptv/internal/channels"
	"local-iptv/internal/config"
	"local-iptv/internal/dlna"
	"local-iptv/internal/stream"
)

type State string

const (
	StateIdle      State = "idle"
	StateSwitching State = "switching"
	StatePlaying   State = "playing"
	StateError     State = "error"
)

type Status struct {
	State          State         `json:"state"`
	ChannelID      string        `json:"channel_id,omitempty"`
	ChannelName    string        `json:"channel_name,omitempty"`
	ActiveSource   string        `json:"active_source,omitempty"`
	StreamClients  int           `json:"stream_clients"`
	StreamRunning  bool          `json:"stream_running"`
	Device         *dlna.Device  `json:"device,omitempty"`
	Devices        []dlna.Device `json:"devices,omitempty"`
	ChannelCount   int           `json:"channel_count"`
	CatalogVersion string        `json:"catalog_version,omitempty"`
	LastError      string        `json:"last_error,omitempty"`
	UpdatedAt      time.Time     `json:"updated_at"`
}

// DLNAClient abstracts DLNA SOAP operations for testability.
type DLNAClient interface {
	Stop(ctx context.Context, dev dlna.Device) error
	SetAVTransportURI(ctx context.Context, dev dlna.Device, streamURL, title, protocolInfo string) error
	Play(ctx context.Context, dev dlna.Device) error
}

// DiscoverFunc discovers DLNA MediaRenderers on the LAN.
type DiscoverFunc func(ctx context.Context, ifaceName string, timeout time.Duration) ([]dlna.Device, error)

// FetchDeviceFunc fetches a single DLNA MediaRenderer from a known LOCATION URL.
type FetchDeviceFunc func(ctx context.Context, location string) (dlna.Device, error)

type Player struct {
	cfg      *config.Config
	store    *channels.Store
	streams  *stream.Manager
	dlnaCli  DLNAClient
	discover DiscoverFunc
	fetchDev FetchDeviceFunc

	listenPort string
	seq        atomic.Uint64

	// cancelMu guards the in-flight switch cancellation so newer taps preempt older ones immediately.
	cancelMu     sync.Mutex
	cancelActive context.CancelFunc

	// opMu serializes DLNA/stream transitions so the dongle never receives overlapping SOAP commands.
	opMu sync.Mutex

	// stateMu guards snapshots read by /api/status.
	stateMu      sync.RWMutex
	state        State
	channelID    string
	channelName  string
	lastError    string
	updatedAt    time.Time
	activeDevice *dlna.Device
	allDevices   []dlna.Device
}

func NewPlayer(cfg *config.Config, store *channels.Store, streams *stream.Manager) *Player {
	_, port, err := net.SplitHostPort(cfg.ListenAddr)
	if err != nil || port == "" {
		port = "8080"
	}
	return &Player{
		cfg:        cfg,
		store:      store,
		streams:    streams,
		dlnaCli:    dlna.NewClient(),
		discover:   dlna.DiscoverRenderers,
		fetchDev:   dlna.FetchDevice,
		listenPort: port,
		state:      StateIdle,
		updatedAt:  time.Now(),
	}
}

// SetDLNAHooks allows unit tests to inject fake DLNA client and discovery functions.
func (p *Player) SetDLNAHooks(cli DLNAClient, discover DiscoverFunc, fetch FetchDeviceFunc) {
	if cli != nil {
		p.dlnaCli = cli
	}
	if discover != nil {
		p.discover = discover
	}
	if fetch != nil {
		p.fetchDev = fetch
	}
}

// UpdateConfig hot-reloads controller configuration without interrupting active playback.
func (p *Player) UpdateConfig(cfg *config.Config) {
	if cfg == nil {
		return
	}
	p.stateMu.Lock()
	p.cfg = cfg
	p.stateMu.Unlock()
}

func (p *Player) getConfig() *config.Config {
	p.stateMu.RLock()
	cfg := p.cfg
	p.stateMu.RUnlock()
	return cfg
}

func (p *Player) RescanDevices(ctx context.Context) ([]dlna.Device, *dlna.Device, error) {
	cfg := p.getConfig()
	timeout := time.Duration(cfg.DLNA.SSDPTimeoutSec) * time.Second
	devs, err := p.discover(ctx, cfg.DLNA.Interface, timeout)
	if err != nil {
		slog.Warn("ssdp discovery returned error", "err", err)
	}

	if len(devs) == 0 && cfg.DLNA.LocationURL != "" {
		if dev, ferr := p.fetchDev(ctx, cfg.DLNA.LocationURL); ferr == nil {
			devs = append(devs, dev)
		} else {
			slog.Warn("fallback location fetch failed", "location", cfg.DLNA.LocationURL, "err", ferr)
		}
	}

	selected := pickDevice(devs, cfg.DLNA.DeviceNameContains)

	p.stateMu.Lock()
	p.allDevices = devs
	p.activeDevice = selected
	p.updatedAt = time.Now()
	if selected == nil && len(devs) == 0 {
		p.lastError = "未发现投屏设备，请确认投屏器已通电并连入同一局域网"
	} else {
		p.lastError = ""
	}
	p.stateMu.Unlock()

	if selected == nil {
		return devs, nil, errors.New("no DLNA MediaRenderer found on LAN")
	}
	slog.Info("selected DLNA renderer", "name", selected.FriendlyName, "host", selected.HostIP, "control_url", selected.ControlURL)
	return devs, selected, nil
}

func (p *Player) SelectDevice(location string) (*dlna.Device, error) {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()
	for i := range p.allDevices {
		if p.allDevices[i].Location == location {
			d := p.allDevices[i]
			p.activeDevice = &d
			p.lastError = ""
			p.updatedAt = time.Now()
			return &d, nil
		}
	}
	return nil, fmt.Errorf("device %q not found", location)
}

func (p *Player) PlayChannel(reqCtx context.Context, channelID string) error {
	ch, ok := p.store.Get(channelID)
	if !ok {
		return fmt.Errorf("channel %q not found", channelID)
	}

	// Cancel any in-flight switch immediately so rapid button taps don't pile up.
	opCtx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	p.replaceActiveCancel(cancel)
	defer cancel()

	// Also respect caller cancellation only if it wasn't replaced; keep switch running even if phone screen sleeps mid-click.
	_ = reqCtx

	p.opMu.Lock()
	defer p.opMu.Unlock()

	if opCtx.Err() != nil {
		return opCtx.Err()
	}

	p.setState(StateSwitching, ch.ID, ch.Name, "")

	dev, err := p.ensureDevice(opCtx)
	if err != nil {
		p.setState(StateError, ch.ID, ch.Name, err.Error())
		return err
	}

	// 1. Build LAN-reachable stream URL with monotonic session ID to bust DLNA URI cache.
	streamURL, err := p.buildStreamURL(dev, ch.ID)
	if err != nil {
		p.setState(StateError, ch.ID, ch.Name, err.Error())
		return err
	}

	// 2. If another channel is currently streaming, ask the DLNA renderer to Stop gracefully
	// BEFORE killing the previous HTTP stream. Otherwise strict hardware renderers see an abrupt
	// network EOF on their active player and stall for 2-17s tearing down the old decoder.
	_, _, _, wasRunning := p.streams.ActiveInfo()
	alreadyStopped := false
	if wasRunning {
		stopCtx, stopCancel := context.WithTimeout(opCtx, 3*time.Second)
		if stopErr := p.dlnaCli.Stop(stopCtx, dev); stopErr != nil {
			slog.Debug("pre-switch dlna stop returned non-fatal error", "err", stopErr)
		}
		stopCancel()
		alreadyStopped = true
		// Brief breather lets hardware DLNA players begin releasing their previous HTTP buffer cleanly.
		select {
		case <-time.After(150 * time.Millisecond):
		case <-opCtx.Done():
			return opCtx.Err()
		}
	}

	// 3. Start FFmpeg upstream pre-warm asynchronously in parallel with DLNA SetAVTransportURI!
	// This overlaps the dongle's SetAVTransportURI/HEAD setup with FFmpeg's initial HLS fetch.
	sess, err := p.streams.StartChannelAsync(ch)
	if err != nil {
		p.setState(StateError, ch.ID, ch.Name, "直播源暂时不可用: "+err.Error())
		return err
	}

	readyCh := make(chan error, 1)
	go func() {
		readyCh <- sess.WaitReady(opCtx)
	}()

	// 4. Push SetAVTransportURI to DLNA renderer while FFmpeg warms up (with SSDP retry on error).
	castDev, setErr := p.prepareRendererWithRetry(opCtx, dev, streamURL, ch.Name, alreadyStopped)

	// Wait for FFmpeg readiness so we never tell the dongle to Play an unready/dead source.
	streamErr := <-readyCh
	if streamErr != nil {
		sess.Stop()
		if opCtx.Err() != nil {
			return opCtx.Err()
		}
		_ = p.dlnaCli.Stop(opCtx, castDev)
		p.setState(StateError, ch.ID, ch.Name, "直播源暂时不可用: "+streamErr.Error())
		return streamErr
	}

	if setErr != nil {
		sess.Stop()
		if opCtx.Err() != nil {
			return opCtx.Err()
		}
		slog.Warn("DLNA SetAVTransportURI failed", "channel", ch.Name, "device", castDev.FriendlyName, "err", setErr)
		p.setState(StateError, ch.ID, ch.Name, "投屏指令失败: "+setErr.Error())
		return setErr
	}

	if opCtx.Err() != nil {
		sess.Stop()
		return opCtx.Err()
	}

	// 5. Send Play (with configurable delay and one automatic retry for busy renderers).
	if err := p.sendPlayWithRetry(opCtx, castDev); err != nil {
		sess.Stop()
		if opCtx.Err() != nil {
			return opCtx.Err()
		}
		slog.Warn("DLNA Play failed", "channel", ch.Name, "device", castDev.FriendlyName, "err", err)
		p.setState(StateError, ch.ID, ch.Name, "投屏播放失败: "+err.Error())
		return err
	}

	p.setState(StatePlaying, ch.ID, ch.Name, "")
	slog.Info("now playing on DLNA renderer", "channel", ch.Name, "device", castDev.FriendlyName, "stream_url", streamURL)
	return nil
}

func (p *Player) Stop(ctx context.Context) error {
	p.replaceActiveCancel(nil)

	p.opMu.Lock()
	defer p.opMu.Unlock()

	activeChID, _, _, wasRunning := p.streams.ActiveInfo()
	p.streams.StopAll()

	p.stateMu.RLock()
	dev := p.activeDevice
	prevID := p.channelID
	prevName := p.channelName
	p.stateMu.RUnlock()
	if prevID == "" {
		prevID = activeChID
	}

	if dev != nil {
		stopCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := p.dlnaCli.Stop(stopCtx, *dev); err != nil {
			slog.Debug("dlna stop returned non-fatal error", "err", err)
		}
	}

	p.setState(StateIdle, "", "", "")
	slog.Info("playback stopped", "channel_id", prevID, "channel", prevName, "was_running", wasRunning)
	return nil
}

func (p *Player) Status() Status {
	p.stateMu.RLock()
	st := Status{
		State:       p.state,
		ChannelID:   p.channelID,
		ChannelName: p.channelName,
		LastError:   p.lastError,
		UpdatedAt:   p.updatedAt,
	}
	if p.activeDevice != nil {
		d := *p.activeDevice
		st.Device = &d
	}
	if len(p.allDevices) > 0 {
		st.Devices = make([]dlna.Device, len(p.allDevices))
		copy(st.Devices, p.allDevices)
	}
	p.stateMu.RUnlock()

	activeChID, srcURL, clients, running := p.streams.ActiveInfo()
	st.ActiveSource = srcURL
	st.StreamClients = clients
	st.StreamRunning = running
	st.ChannelCount, _, _ = p.store.Status()
	st.CatalogVersion = p.store.CatalogSignature()

	// Self-heal: if the renderer is actively pulling a stream (e.g. a Play SOAP call timed out
	// right before the dongle connected), reflect playing instead of showing a stale error banner.
	if (st.State == StateError || st.State == StateIdle) && running && clients > 0 && activeChID != "" {
		st.State = StatePlaying
		st.ChannelID = activeChID
		if ch, ok := p.store.Get(activeChID); ok {
			st.ChannelName = ch.Name
		}
		st.LastError = ""
	}

	// If we thought we were playing, but the stream has cleanly stopped after idle timeout (e.g. TV turned off), reflect idle.
	if st.State == StatePlaying && !running {
		st.State = StateIdle
		st.ChannelID = ""
		st.ChannelName = ""
	}
	return st
}

func (p *Player) ensureDevice(ctx context.Context) (dlna.Device, error) {
	p.stateMu.RLock()
	dev := p.activeDevice
	p.stateMu.RUnlock()
	if dev != nil {
		return *dev, nil
	}
	_, found, err := p.RescanDevices(ctx)
	if err != nil || found == nil {
		return dlna.Device{}, errors.New("未发现投屏设备，请确认绿联投屏器已开机且在同一局域网")
	}
	return *found, nil
}

func (p *Player) prepareRendererWithRetry(ctx context.Context, dev dlna.Device, streamURL, title string, alreadyStopped bool) (dlna.Device, error) {
	if !alreadyStopped {
		// Best-effort Stop first; many renderers return UPnP 701 if already stopped.
		_ = p.dlnaCli.Stop(ctx, dev)
	}

	err := p.dlnaCli.SetAVTransportURI(ctx, dev, streamURL, title, dlna.DefaultMPEGTSProtocolInfo)
	if err == nil || ctx.Err() != nil {
		return dev, err
	}

	slog.Warn("DLNA SetAVTransportURI failed, re-running SSDP discovery and retrying once", "err", err)
	_, refreshed, discErr := p.RescanDevices(ctx)
	if discErr != nil || refreshed == nil {
		return dev, err
	}
	_ = p.dlnaCli.Stop(ctx, *refreshed)
	return *refreshed, p.dlnaCli.SetAVTransportURI(ctx, *refreshed, streamURL, title, dlna.DefaultMPEGTSProtocolInfo)
}

func (p *Player) sendPlayWithRetry(ctx context.Context, dev dlna.Device) error {
	if delay := time.Duration(p.getConfig().DLNA.PlayDelayMs) * time.Millisecond; delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	err := p.dlnaCli.Play(ctx, dev)
	if err == nil || ctx.Err() != nil {
		return err
	}

	slog.Warn("DLNA Play failed, retrying once after short delay", "device", dev.FriendlyName, "err", err)
	select {
	case <-time.After(350 * time.Millisecond):
	case <-ctx.Done():
		return ctx.Err()
	}
	return p.dlnaCli.Play(ctx, dev)
}

func (p *Player) buildStreamURL(dev dlna.Device, channelID string) (string, error) {
	host := strings.TrimSpace(p.getConfig().AdvertiseHost)
	if host == "" {
		ip, err := dlna.LocalIPForTarget(dev.HostIP)
		if err != nil {
			return "", fmt.Errorf("determine local LAN IP for %s: %w", dev.HostIP, err)
		}
		host = ip
	}
	sid := p.seq.Add(1)
	return fmt.Sprintf("http://%s:%s/stream/%s.ts?sid=%d", host, p.listenPort, channelID, sid), nil
}

func (p *Player) replaceActiveCancel(next context.CancelFunc) {
	p.cancelMu.Lock()
	if p.cancelActive != nil {
		p.cancelActive()
	}
	p.cancelActive = next
	p.cancelMu.Unlock()
}

func (p *Player) setState(state State, chID, chName, errMsg string) {
	p.stateMu.Lock()
	p.state = state
	p.channelID = chID
	p.channelName = chName
	p.lastError = errMsg
	p.updatedAt = time.Now()
	p.stateMu.Unlock()
}

func pickDevice(devs []dlna.Device, nameFilter string) *dlna.Device {
	if len(devs) == 0 {
		return nil
	}
	filter := strings.ToLower(strings.TrimSpace(nameFilter))
	if filter != "" {
		for i := range devs {
			haystack := strings.ToLower(devs[i].FriendlyName + " " + devs[i].ModelName + " " + devs[i].Manufacturer)
			if strings.Contains(haystack, filter) {
				d := devs[i]
				return &d
			}
		}
	}
	d := devs[0]
	return &d
}
