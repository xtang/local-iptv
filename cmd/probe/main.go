package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"local-iptv/internal/channels"
	"local-iptv/internal/config"
	"local-iptv/internal/dlna"
	"local-iptv/internal/stream"
)

type staticLookup struct {
	ch channels.Channel
}

func (s staticLookup) Get(id string) (channels.Channel, bool) {
	if id == s.ch.ID {
		return s.ch, true
	}
	return channels.Channel{}, false
}

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})))

	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "scan":
		runScan(os.Args[2:])
	case "cast":
		runCast(os.Args[2:])
	default:
		usage()
		os.Exit(1)
	}
}

func usage() {
	fmt.Println("Usage:")
	fmt.Println("  probe scan [-iface eth0] [-timeout 3s]")
	fmt.Println("  probe cast [-url test://bars] [-device LivingRoomTV] [-location http://...] [-iface eth0] [-port 18088] [-transcode-audio]")
}

func runScan(args []string) {
	fs := flag.NewFlagSet("scan", flag.ExitOnError)
	iface := fs.String("iface", "", "network interface name (optional)")
	timeout := fs.Duration("timeout", 3*time.Second, "SSDP discovery timeout")
	_ = fs.Parse(args)

	ctx, cancel := context.WithTimeout(context.Background(), *timeout+5*time.Second)
	defer cancel()

	devs, err := dlna.DiscoverRenderers(ctx, *iface, *timeout)
	if err != nil {
		slog.Error("SSDP discovery failed", "err", err)
		os.Exit(1)
	}
	if len(devs) == 0 {
		fmt.Println("No DLNA MediaRenderer devices found on LAN.")
		return
	}
	for i, d := range devs {
		fmt.Printf("[%d] %s\n", i+1, d.FriendlyName)
		fmt.Printf("    Manufacturer: %s | Model: %s\n", d.Manufacturer, d.ModelName)
		fmt.Printf("    HostIP:       %s\n", d.HostIP)
		fmt.Printf("    Location:     %s\n", d.Location)
		fmt.Printf("    ControlURL:   %s\n", d.ControlURL)
		fmt.Printf("    ServiceType:  %s\n", d.ServiceType)
	}
}

func runCast(args []string) {
	fs := flag.NewFlagSet("cast", flag.ExitOnError)
	srcURL := fs.String("url", "test://bars", "source stream URL (default synthetic test://bars)")
	deviceFilter := fs.String("device", "", "substring match on DLNA friendlyName")
	location := fs.String("location", "", "explicit DLNA device description XML URL (skips SSDP)")
	iface := fs.String("iface", "", "network interface name for SSDP")
	hostIP := fs.String("host", "", "override local IP advertised to DLNA renderer")
	port := fs.Int("port", 18088, "temporary HTTP stream server port")
	transcodeAudio := fs.Bool("transcode-audio", false, "transcode audio to AAC while copying video")
	_ = fs.Parse(args)

	ctx, stopSig := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSig()

	var dev dlna.Device
	if *location != "" {
		d, err := dlna.FetchDevice(ctx, *location)
		if err != nil {
			slog.Error("fetch device failed", "err", err)
			os.Exit(1)
		}
		dev = d
	} else {
		devs, err := dlna.DiscoverRenderers(ctx, *iface, 3*time.Second)
		if err != nil || len(devs) == 0 {
			slog.Error("no DLNA MediaRenderer found", "err", err)
			os.Exit(1)
		}
		found := devs[0]
		if *deviceFilter != "" {
			f := strings.ToLower(*deviceFilter)
			for _, d := range devs {
				if strings.Contains(strings.ToLower(d.FriendlyName+" "+d.ModelName), f) {
					found = d
					break
				}
			}
		}
		dev = found
	}

	slog.Info("using DLNA renderer", "name", dev.FriendlyName, "host", dev.HostIP, "control", dev.ControlURL)

	advHost := *hostIP
	if advHost == "" {
		ip, err := dlna.LocalIPForTarget(dev.HostIP)
		if err != nil {
			slog.Error("resolve local IP failed", "err", err)
			os.Exit(1)
		}
		advHost = ip
	}

	streamCfg := config.Default().Stream
	streamCfg.TranscodeAudio = *transcodeAudio
	streamCfg.IdleGraceSec = 30

	ch := channels.Channel{
		ID:   "probe",
		Name: "Probe Stream",
		Sources: []config.StreamSource{
			{URL: *srcURL},
		},
	}

	mgr := stream.NewManager(streamCfg, nil)
	defer mgr.StopAll()

	mux := http.NewServeMux()
	mux.Handle("/stream/", stream.NewHandler(staticLookup{ch: ch}, mgr))
	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", *port),
		Handler: mux,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("probe http server failed", "err", err)
		}
	}()
	defer srv.Close()

	slog.Info("pre-warming ffmpeg stream", "source", *srcURL)
	if _, err := mgr.StartChannel(ctx, ch); err != nil {
		slog.Error("stream failed to start", "err", err)
		os.Exit(1)
	}

	streamURL := fmt.Sprintf("http://%s:%d/stream/probe.ts?sid=%d", advHost, *port, time.Now().Unix())
	cli := dlna.NewClient()

	slog.Info("sending Stop + SetAVTransportURI + Play", "stream_url", streamURL)
	_ = cli.Stop(ctx, dev)
	if err := cli.SetAVTransportURI(ctx, dev, streamURL, "Local IPTV Test", dlna.DefaultMPEGTSProtocolInfo); err != nil {
		slog.Error("SetAVTransportURI failed", "err", err)
		os.Exit(1)
	}
	time.Sleep(200 * time.Millisecond)
	if err := cli.Play(ctx, dev); err != nil {
		slog.Error("Play failed", "err", err)
		os.Exit(1)
	}

	slog.Info("casting active; press Ctrl+C to stop")
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("stopping cast")
			stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = cli.Stop(stopCtx, dev)
			cancel()
			return
		case <-ticker.C:
			info, err := cli.GetTransportInfo(ctx, dev)
			_, _, clients, running := mgr.ActiveInfo()
			if err != nil {
				slog.Warn("GetTransportInfo failed", "err", err, "clients", clients, "running", running)
			} else {
				slog.Info("renderer status",
					"transport_state", info.CurrentTransportState,
					"transport_status", info.CurrentTransportStatus,
					"stream_clients", clients,
					"stream_running", running,
				)
			}
		}
	}
}
