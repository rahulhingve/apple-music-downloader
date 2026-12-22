package wrapper

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"amdl/internal/config"

	amcore "github.com/SyngUp/amcore-hiro-go"
	"github.com/SyngUp/amcore-hiro-go/ampapi"
	amwrapper "github.com/SyngUp/amcore-hiro-go/wrapper"
)

const (
	drmHTTPTimeout               = 30 * time.Second
	drmHTTPDialTimeout           = 30 * time.Second
	drmHTTPTLSHandshakeTimeout   = 15 * time.Second
	drmHTTPResponseHeaderTimeout = 30 * time.Second
	maxRemoteDRMReply            = 2 << 20
)

var defaultDRMHTTPClient = &http.Client{
	Timeout: drmHTTPTimeout,
	Transport: &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   drmHTTPDialTimeout,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   drmHTTPTLSHandshakeTimeout,
		ResponseHeaderTimeout: drmHTTPResponseHeaderTimeout,
	},
}

func (c *Client) hasRemoteWrapper() bool {
	if c == nil {
		return false
	}
	cfg, rc := c.remoteSnapshot()
	return rc != nil && strings.TrimSpace(cfg.Address) != ""
}

// HasFairPlayMVKey reports whether built-in local FairPlay MV key acquisition
// is available (requires a logged-in local native account).
func (c *Client) HasFairPlayMVKey() bool {
	if c == nil {
		return false
	}
	if c.nativeAcquireFairPlayMVKeyFn != nil {
		return true
	}
	return c.HasReadyLocalAccount("")
}

// HasReadyAccount reports whether the in-process engine has at least one
// signed-in account ready for authenticated Apple Music API calls, or a remote
// wrapper (/webplayback + /license) is configured.
func (c *Client) HasReadyAccount() bool {
	if c == nil {
		return false
	}
	if c.HasReadyLocalAccount("") {
		return true
	}
	return c.hasRemoteWrapper()
}

// ProbeAccount pins both playback and verification to the selected account.
// An unavailable default must not silently turn into a different storefront.
func (c *Client) ProbeAccount(ctx context.Context) (context.Context, string) {
	accounts := c.orderedLocalAccounts()
	if len(accounts) == 0 {
		if !c.hasRemoteWrapper() {
			return ctx, ""
		}
		c.ensureRemoteRegions(ctx)
		c.remoteMu.RLock()
		regions := append([]string(nil), c.remoteRegions...)
		c.remoteMu.RUnlock()
		if sel, _ := selectorFromContext(ctx); sel != "" {
			for _, r := range regions {
				if strings.EqualFold(r, sel) {
					return ctx, strings.ToLower(strings.TrimSpace(r))
				}
			}
			return ctx, strings.ToLower(strings.TrimSpace(sel))
		}
		if len(regions) > 0 {
			return ctx, strings.ToLower(strings.TrimSpace(regions[0]))
		}
		return ctx, "us"
	}
	id := accounts[0].ID
	if sel, _ := selectorFromContext(ctx); sel != "" {
		_, _, ids, _ := c.localCandidatesForContext(ctx)
		if len(ids) == 0 {
			return ctx, ""
		}
		id = ids[0]
	}
	for _, a := range accounts {
		if a.ID == id && a.Ready && !c.isSchedulingExcluded(id) && !c.health.State(id).Degraded(c.now()) {
			return amcore.WithAccount(ctx, id), strings.ToLower(strings.TrimSpace(a.Region))
		}
	}
	return ctx, ""
}

// WebPlaybackMusicVideo resolves the multi-DRM HLS master playlist metadata for
// catalog music video adamID via amcore.Manager's pooled routing (when a local
// account is ready) or via the configured remote wrapper's GET /webplayback
// endpoint.
func (c *Client) WebPlaybackMusicVideo(ctx context.Context, adamID string) (ampapi.WebPlaybackVideo, error) {
	if c == nil {
		return ampapi.WebPlaybackVideo{}, ErrUnavailable
	}
	if c.nativeWebPlaybackMVFn != nil {
		vid, err := c.nativeWebPlaybackMVFn(ctx, adamID)
		if err != nil {
			return ampapi.WebPlaybackVideo{}, mapError(err)
		}
		return vid, nil
	}
	if c.mgr != nil && c.HasReadyLocalAccount("") {
		vid, err := c.mgr.WebPlaybackMusicVideo(ctx, adamID)
		if err != nil {
			return ampapi.WebPlaybackVideo{}, mapError(err)
		}
		return vid, nil
	}
	if cfg, rc := c.remoteSnapshot(); rc != nil && strings.TrimSpace(cfg.Address) != "" {
		return c.remoteWebPlaybackMusicVideo(ctx, cfg, adamID)
	}
	if c.mgr != nil {
		vid, err := c.mgr.WebPlaybackMusicVideo(ctx, adamID)
		if err != nil {
			return ampapi.WebPlaybackVideo{}, mapError(err)
		}
		return vid, nil
	}
	return ampapi.WebPlaybackVideo{}, ErrUnavailable
}

// InvalidateWebPlaybackMusicVideo evicts cached music-video webPlayback
// metadata for adamID on the underlying amcore.Manager.
func (c *Client) InvalidateWebPlaybackMusicVideo(ctx context.Context, adamID string) {
	if c != nil && c.mgr != nil {
		c.mgr.InvalidateWebPlaybackMusicVideo(ctx, adamID)
	}
}

// AcquireDRMLicense exchanges a PlayReady or Widevine license challenge against
// Apple's acquireWebPlaybackLicense endpoint via amcore.Manager's account pool
// or the configured remote wrapper's POST /license endpoint.
func (c *Client) AcquireDRMLicense(ctx context.Context, adamID, keySystem, keyURI string, challenge []byte) ([]byte, error) {
	if c == nil {
		return nil, ErrUnavailable
	}
	if c.nativeAcquireDRMLicenseFn != nil {
		raw, err := c.nativeAcquireDRMLicenseFn(ctx, adamID, keySystem, keyURI, challenge)
		if err != nil {
			return nil, mapError(err)
		}
		return raw, nil
	}
	if c.mgr != nil && c.HasReadyLocalAccount("") {
		raw, err := c.mgr.AcquireDRMLicense(ctx, adamID, keySystem, keyURI, challenge)
		if err != nil {
			return nil, mapError(err)
		}
		return raw, nil
	}
	if cfg, rc := c.remoteSnapshot(); rc != nil && strings.TrimSpace(cfg.Address) != "" {
		return c.remoteAcquireDRMLicense(ctx, cfg, adamID, keySystem, keyURI, challenge)
	}
	if c.mgr != nil {
		raw, err := c.mgr.AcquireDRMLicense(ctx, adamID, keySystem, keyURI, challenge)
		if err != nil {
			return nil, mapError(err)
		}
		return raw, nil
	}
	return nil, ErrUnavailable
}

// AcquireFairPlayMusicVideoKey acquires and unwraps a built-in FairPlay content
// key (including out-of-band ContentIV when present) for an enhanced-HLS music
// video track via amcore.Manager's pooled routing and bounded key cache.
func (c *Client) AcquireFairPlayMusicVideoKey(ctx context.Context, adamID, keyURI string, opts amcore.FairPlayMusicVideoKeyOptions) (*amcore.KeyMaterial, error) {
	if c == nil || (c.mgr == nil && c.nativeAcquireFairPlayMVKeyFn == nil) {
		return nil, ErrUnavailable
	}
	var (
		km  *amcore.KeyMaterial
		err error
	)
	if c.nativeAcquireFairPlayMVKeyFn != nil {
		km, err = c.nativeAcquireFairPlayMVKeyFn(ctx, adamID, keyURI, opts)
	} else {
		km, err = c.mgr.AcquireFairPlayMusicVideoKey(ctx, adamID, keyURI, opts)
	}
	if err != nil {
		return nil, mapError(err)
	}
	return km, nil
}

// InvalidateMusicVideoKey evicts keyURI from amcore.Manager's in-memory
// music-video FairPlay key cache.
func (c *Client) InvalidateMusicVideoKey(keyURI string) {
	if c != nil && c.mgr != nil {
		c.mgr.InvalidateMusicVideoKey(keyURI)
	}
}

// HTTPClient returns a bounded HTTP client suitable for fetching Apple HLS
// manifests during read-only DRM verification and MV downloads.
func (c *Client) HTTPClient() *http.Client {
	if c != nil && c.httpClient != nil {
		return c.httpClient
	}
	return defaultDRMHTTPClient
}

type remoteLiteEnvelope struct {
	Code int             `json:"code"`
	Msg  string          `json:"msg"`
	Data json.RawMessage `json:"data"`
}

func remoteBaseAndToken(cfg config.WrapperConfig) (string, string) {
	cleanAddr, embeddedTok := amwrapper.SplitAddressToken(cfg.Address)
	tok := strings.TrimSpace(cfg.Token)
	if tok == "" {
		tok = embeddedTok
	}
	return strings.TrimRight(cleanAddr, "/"), tok
}

func (c *Client) remoteWebPlaybackMusicVideo(ctx context.Context, cfg config.WrapperConfig, adamID string) (ampapi.WebPlaybackVideo, error) {
	baseURL, tok := remoteBaseAndToken(cfg)
	u, err := url.Parse(baseURL + "/webplayback")
	if err != nil {
		return ampapi.WebPlaybackVideo{}, fmt.Errorf("build remote wrapper /webplayback URL: %w", err)
	}
	q := u.Query()
	q.Set("adamId", strings.TrimSpace(adamID))
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return ampapi.WebPlaybackVideo{}, err
	}
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := c.HTTPClient().Do(req)
	if err != nil {
		return ampapi.WebPlaybackVideo{}, fmt.Errorf("remote wrapper /webplayback: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxRemoteDRMReply))
	if err != nil {
		return ampapi.WebPlaybackVideo{}, fmt.Errorf("read remote wrapper /webplayback: %w", err)
	}
	var env remoteLiteEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return ampapi.WebPlaybackVideo{}, fmt.Errorf("%w: remote wrapper /webplayback HTTP %d: %s", ErrWrapperResponse, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if env.Code != 0 {
		if env.Code == http.StatusNotFound || strings.Contains(strings.ToLower(env.Msg), "unavailable") {
			return ampapi.WebPlaybackVideo{}, fmt.Errorf("remote wrapper /webplayback (%d: %s): %w", env.Code, env.Msg, amcore.ErrRegionalUnavailable)
		}
		return ampapi.WebPlaybackVideo{}, &ReplyError{Code: env.Code, Body: env.Msg}
	}
	var data struct {
		M3U8 string `json:"m3u8"`
	}
	if err := json.Unmarshal(env.Data, &data); err != nil || strings.TrimSpace(data.M3U8) == "" {
		return ampapi.WebPlaybackVideo{}, fmt.Errorf("%w: remote wrapper /webplayback missing m3u8", ErrWrapperResponse)
	}
	return ampapi.WebPlaybackVideo{HLSPlaylistURL: strings.TrimSpace(data.M3U8)}, nil
}

func (c *Client) remoteAcquireDRMLicense(ctx context.Context, cfg config.WrapperConfig, adamID, keySystem, keyURI string, challenge []byte) ([]byte, error) {
	baseURL, tok := remoteBaseAndToken(cfg)
	payload := map[string]string{
		"adamId":    strings.TrimSpace(adamID),
		"challenge": base64.StdEncoding.EncodeToString(challenge),
		"uri":       keyURI,
	}
	if keySystem == ampapi.KeySystemPlayReady {
		payload["drm-type"] = "pr"
	}
	reqBody, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/license", bytes.NewReader(reqBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}

	resp, err := c.HTTPClient().Do(req)
	if err != nil {
		return nil, fmt.Errorf("remote wrapper /license: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxRemoteDRMReply))
	if err != nil {
		return nil, fmt.Errorf("read remote wrapper /license: %w", err)
	}
	var env remoteLiteEnvelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("%w: remote wrapper /license HTTP %d: %s", ErrWrapperResponse, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if env.Code != 0 {
		if env.Code == http.StatusNotFound || strings.Contains(strings.ToLower(env.Msg), "unavailable") {
			return nil, fmt.Errorf("remote wrapper /license (%d: %s): %w", env.Code, env.Msg, amcore.ErrRegionalUnavailable)
		}
		return nil, ampapi.LicenseError{
			KeySystem:       keySystem,
			Status:          resp.StatusCode,
			ErrorCode:       fmt.Sprintf("%d", env.Code),
			CustomerMessage: env.Msg,
		}
	}
	var data struct {
		License string `json:"license"`
	}
	if err := json.Unmarshal(env.Data, &data); err != nil || strings.TrimSpace(data.License) == "" {
		return nil, fmt.Errorf("%w: remote wrapper /license missing license", ErrWrapperResponse)
	}
	licBytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(data.License))
	if err != nil {
		return nil, fmt.Errorf("decode remote wrapper license: %w", err)
	}
	return licBytes, nil
}
