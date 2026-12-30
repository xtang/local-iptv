package dlna

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestParseSSDPResponse(t *testing.T) {
	raw := "HTTP/1.1 200 OK\r\n" +
		"CACHE-CONTROL: max-age=1800\r\n" +
		"LOCATION: http://192.168.1.50:49152/description.xml\r\n" +
		"ST: urn:schemas-upnp-org:service:AVTransport:1\r\n" +
		"USN: uuid:demo-dmr-123::urn:schemas-upnp-org:service:AVTransport:1\r\n\r\n"

	res, ok := parseSSDPResponse([]byte(raw))
	if !ok {
		t.Fatal("expected SSDP response to parse")
	}
	if res.Location != "http://192.168.1.50:49152/description.xml" {
		t.Fatalf("unexpected location: %s", res.Location)
	}
}

func TestParseDeviceXML(t *testing.T) {
	xmlData := `<?xml version="1.0"?>
<root xmlns="urn:schemas-upnp-org:device-1-0">
  <device>
    <friendlyName>LivingRoom-DMR</friendlyName>
    <manufacturer>ExampleTV</manufacturer>
    <modelName>Cast-01</modelName>
    <UDN>uuid:1234</UDN>
    <serviceList>
      <service>
        <serviceType>urn:schemas-upnp-org:service:AVTransport:1</serviceType>
        <controlURL>/upnp/control/AVTransport1</controlURL>
      </service>
    </serviceList>
  </device>
</root>`

	dev, err := ParseDeviceXML("http://192.168.1.50:49152/desc/device.xml", []byte(xmlData))
	if err != nil {
		t.Fatalf("ParseDeviceXML failed: %v", err)
	}
	if dev.FriendlyName != "LivingRoom-DMR" {
		t.Errorf("got FriendlyName %q", dev.FriendlyName)
	}
	if dev.ControlURL != "http://192.168.1.50:49152/upnp/control/AVTransport1" {
		t.Errorf("got ControlURL %q", dev.ControlURL)
	}
	if dev.HostIP != "192.168.1.50" {
		t.Errorf("got HostIP %q", dev.HostIP)
	}
}

func TestSOAPSetAVTransportURIAndEscaping(t *testing.T) {
	var gotAction, gotBody string
	cli := NewClient()
	cli.httpClient = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotAction = r.Header.Get("SOAPACTION")
			b, _ := io.ReadAll(r.Body)
			gotBody = string(b)
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(bytes.NewReader(nil)),
				Header:     make(http.Header),
			}, nil
		}),
	}

	dev := Device{
		ControlURL:  "http://192.168.1.50:49152/upnp/control/AVTransport1",
		ServiceType: "urn:schemas-upnp-org:service:AVTransport:1",
	}

	err := cli.SetAVTransportURI(
		context.Background(),
		dev,
		"http://192.168.1.100:8080/stream/cctv1.ts?sid=1&x=2",
		"CCTV-1 & News",
		DefaultMPEGTSProtocolInfo,
	)
	if err != nil {
		t.Fatalf("SetAVTransportURI failed: %v", err)
	}
	if gotAction != `"urn:schemas-upnp-org:service:AVTransport:1#SetAVTransportURI"` {
		t.Errorf("unexpected SOAPACTION: %s", gotAction)
	}
	if !strings.Contains(gotBody, "&lt;DIDL-Lite") {
		t.Errorf("expected XML-escaped DIDL-Lite in SOAP body, got: %s", gotBody)
	}
	if !strings.Contains(gotBody, "video/mp2t") {
		t.Errorf("expected video/mp2t protocolInfo in SOAP body")
	}
}
