package dlna

import (
	"bytes"
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	DefaultMPEGTSProtocolInfo = "http-get:*:video/mp2t:DLNA.ORG_OP=00;DLNA.ORG_CI=0;DLNA.ORG_FLAGS=01700000000000000000000000000000"
)

type Client struct {
	httpClient *http.Client
}

func NewClient() *Client {
	return &Client{
		httpClient: &http.Client{Timeout: 15 * time.Second},
	}
}

// BuildDIDLLite builds a minimal DIDL-Lite XML payload required by strict DLNA renderers.
func BuildDIDLLite(title, streamURL, protocolInfo string) string {
	if title == "" {
		title = "Live TV"
	}
	if protocolInfo == "" {
		protocolInfo = DefaultMPEGTSProtocolInfo
	}
	return fmt.Sprintf(
		`<DIDL-Lite xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/" xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:upnp="urn:schemas-upnp-org:metadata-1-0/upnp/">`+
			`<item id="0" parentID="-1" restricted="1">`+
			`<dc:title>%s</dc:title>`+
			`<upnp:class>object.item.videoItem.videoBroadcast</upnp:class>`+
			`<res protocolInfo="%s">%s</res>`+
			`</item>`+
			`</DIDL-Lite>`,
		xmlEscape(title),
		xmlEscape(protocolInfo),
		xmlEscape(streamURL),
	)
}

func (c *Client) Stop(ctx context.Context, dev Device) error {
	body := `<u:Stop xmlns:u="` + xmlEscape(dev.ServiceType) + `"><InstanceID>0</InstanceID></u:Stop>`
	_, err := c.callSOAP(ctx, dev, "Stop", body)
	return err
}

func (c *Client) SetAVTransportURI(ctx context.Context, dev Device, streamURL, title, protocolInfo string) error {
	didl := BuildDIDLLite(title, streamURL, protocolInfo)
	body := fmt.Sprintf(
		`<u:SetAVTransportURI xmlns:u="%s">`+
			`<InstanceID>0</InstanceID>`+
			`<CurrentURI>%s</CurrentURI>`+
			`<CurrentURIMetaData>%s</CurrentURIMetaData>`+
			`</u:SetAVTransportURI>`,
		xmlEscape(dev.ServiceType),
		xmlEscape(streamURL),
		xmlEscape(didl),
	)
	_, err := c.callSOAP(ctx, dev, "SetAVTransportURI", body)
	return err
}

func (c *Client) Play(ctx context.Context, dev Device) error {
	body := `<u:Play xmlns:u="` + xmlEscape(dev.ServiceType) + `"><InstanceID>0</InstanceID><Speed>1</Speed></u:Play>`
	_, err := c.callSOAP(ctx, dev, "Play", body)
	return err
}

type TransportInfo struct {
	CurrentTransportState  string `xml:"CurrentTransportState"`
	CurrentTransportStatus string `xml:"CurrentTransportStatus"`
	CurrentSpeed           string `xml:"CurrentSpeed"`
}

func (c *Client) GetTransportInfo(ctx context.Context, dev Device) (TransportInfo, error) {
	body := `<u:GetTransportInfo xmlns:u="` + xmlEscape(dev.ServiceType) + `"><InstanceID>0</InstanceID></u:GetTransportInfo>`
	respBytes, err := c.callSOAP(ctx, dev, "GetTransportInfo", body)
	if err != nil {
		return TransportInfo{}, err
	}
	var env struct {
		Body struct {
			Response TransportInfo `xml:"GetTransportInfoResponse"`
		} `xml:"Body"`
	}
	if err := xml.Unmarshal(respBytes, &env); err != nil {
		return TransportInfo{}, err
	}
	return env.Body.Response, nil
}

func (c *Client) callSOAP(ctx context.Context, dev Device, action, innerBody string) ([]byte, error) {
	envelope := `<?xml version="1.0" encoding="utf-8"?>` +
		`<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/" s:encodingStyle="http://schemas.xmlsoap.org/soap/encoding/">` +
		`<s:Body>` + innerBody + `</s:Body>` +
		`</s:Envelope>`

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, dev.ControlURL, strings.NewReader(envelope))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", `text/xml; charset="utf-8"`)
	req.Header.Set("SOAPACTION", fmt.Sprintf(`"%s#%s"`, dev.ServiceType, action))

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("soap %s %s: %w", action, dev.ControlURL, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return respBody, fmt.Errorf("soap %s failed: http %d: %s", action, resp.StatusCode, extractUPnPError(respBody))
	}
	return respBody, nil
}

func extractUPnPError(body []byte) string {
	var fault struct {
		Body struct {
			Fault struct {
				FaultString string `xml:"faultstring"`
				Detail      struct {
					UPnPError struct {
						ErrorCode        string `xml:"errorCode"`
						ErrorDescription string `xml:"errorDescription"`
					} `xml:"UPnPError"`
				} `xml:"detail"`
			} `xml:"Fault"`
		} `xml:"Body"`
	}
	if err := xml.Unmarshal(body, &fault); err == nil {
		upnp := fault.Body.Fault.Detail.UPnPError
		if upnp.ErrorCode != "" || upnp.ErrorDescription != "" {
			return fmt.Sprintf("UPnP %s (%s)", upnp.ErrorCode, upnp.ErrorDescription)
		}
		if fault.Body.Fault.FaultString != "" {
			return fault.Body.Fault.FaultString
		}
	}
	s := strings.TrimSpace(string(body))
	if len(s) > 200 {
		s = s[:200]
	}
	return s
}

func xmlEscape(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}
