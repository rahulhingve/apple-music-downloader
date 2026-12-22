package wrapper

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"amdl/internal/config"

	amcore "github.com/SyngUp/amcore-hiro-go"
	"github.com/SyngUp/amcore-hiro-go/account"
	"github.com/SyngUp/amcore-hiro-go/ampapi"
	"github.com/SyngUp/amcore-hiro-go/fairplay"
	amwrapper "github.com/SyngUp/amcore-hiro-go/wrapper"
)

func TestProbeAccountHonorsSelectorAndHealth(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)
	c := &Client{
		nowFn: func() time.Time { return now },
		localAccountsFn: func() []amcore.AccountInfo {
			return []amcore.AccountInfo{
				{ID: "acct-jp", Name: "jp@example.com", Region: "jp", Ready: true},
				{ID: "acct-cn-default", Name: "cn@example.com", Region: "cn", Ready: true, Default: true},
				{ID: "acct-cn-alt", Name: "cn-alt@example.com", Region: "CN", Ready: true},
				{ID: "acct-excluded", Name: "off@example.com", Region: "gb", Ready: true},
				{ID: "acct-not-ready", Name: "nr@example.com", Region: "us", Ready: false},
				{ID: "acct-no-region", Name: "nr2@example.com", Ready: true},
			}
		},
	}
	c.SetSchedulingExcluded([]string{"acct-excluded"})

	check := func(ctx context.Context, id, sf string) {
		t.Helper()
		got, region := c.ProbeAccount(ctx)
		if region != sf || sf != "" && amcore.AccountFromContext(got) != id {
			t.Fatalf("probe account %q/%q, want %q/%q", amcore.AccountFromContext(got), region, id, sf)
		}
	}
	check(t.Context(), "acct-cn-default", "cn")
	check(amcore.WithRegion(t.Context(), "jp"), "acct-jp", "jp")
	check(amcore.WithAccount(t.Context(), "acct-cn-alt"), "acct-cn-alt", "cn")
	check(amcore.WithRegion(t.Context(), "gb"), "", "")
	check(amcore.WithRegion(t.Context(), "us"), "", "")
	check(amcore.WithRegion(t.Context(), "de"), "", "")

	c.observeError(t.Context(), "acct-cn-default", amcore.ErrDeviceLimitReached)
	check(t.Context(), "", "")
	check(amcore.WithRegion(t.Context(), "cn"), "acct-cn-alt", "cn")
}

func TestDRMAdapterErrorMappingPreservesCanonicalSentinels(t *testing.T) {
	t.Parallel()

	t.Run("session expired preserves account and amcore sentinels", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "account_sentinel", err: fmt.Errorf("amcore: %w", account.ErrSessionExpired)},
			{name: "amcore_sentinel", err: amcore.ErrSessionExpired},
			{name: "ampapi_401", err: ampapi.RequestError{StatusCode: http.StatusUnauthorized, Body: "expired"}},
		} {
			c := &Client{
				nativeWebPlaybackMVFn: func(context.Context, string) (ampapi.WebPlaybackVideo, error) {
					return ampapi.WebPlaybackVideo{}, tc.err
				},
			}
			_, err := c.WebPlaybackMusicVideo(amcore.WithRegion(t.Context(), "jp"), "12345")
			if !errors.Is(err, ErrSessionExpired) {
				t.Fatalf("%s: err = %v, want wrapper.ErrSessionExpired", tc.name, err)
			}
			if errors.Is(tc.err, account.ErrSessionExpired) && (!errors.Is(err, account.ErrSessionExpired) || !errors.Is(err, amcore.ErrSessionExpired)) {
				t.Fatalf("%s: err = %v, lost account/amcore.ErrSessionExpired chain", tc.name, err)
			}
		}
	})

	t.Run("device limit and regional unavailable chains preserved", func(t *testing.T) {
		t.Parallel()
		c := &Client{
			nativeAcquireDRMLicenseFn: func(context.Context, string, string, string, []byte) ([]byte, error) {
				return nil, fmt.Errorf("amcore: %w", amcore.ErrDeviceLimitReached)
			},
			nativeAcquireFairPlayMVKeyFn: func(context.Context, string, string, amcore.FairPlayMusicVideoKeyOptions) (*amcore.KeyMaterial, error) {
				return nil, fmt.Errorf("amcore: %w", amcore.ErrRegionalUnavailable)
			},
		}
		_, err := c.AcquireDRMLicense(amcore.WithRegion(t.Context(), "jp"), "123", ampapi.KeySystemWidevine, "skd://k", []byte("ch"))
		if !errors.Is(err, ErrDeviceLimitReached) || !errors.Is(err, amcore.ErrDeviceLimitReached) {
			t.Fatalf("AcquireDRMLicense err = %v, want wrapper + amcore ErrDeviceLimitReached", err)
		}
		_, err = c.AcquireFairPlayMusicVideoKey(amcore.WithRegion(t.Context(), "jp"), "123", "skd://mv", amcore.FairPlayMusicVideoKeyOptions{})
		if !errors.Is(err, amcore.ErrRegionalUnavailable) {
			t.Fatalf("AcquireFairPlayMusicVideoKey err = %v, want amcore.ErrRegionalUnavailable", err)
		}
	})

	t.Run("context and arguments forward intact on success", func(t *testing.T) {
		t.Parallel()
		var gotRegion, gotAccount string
		c := &Client{
			nativeWebPlaybackMVFn: func(ctx context.Context, adamID string) (ampapi.WebPlaybackVideo, error) {
				gotRegion = amcore.RegionFromContext(ctx)
				return ampapi.WebPlaybackVideo{HLSPlaylistURL: "https://cdn.example/" + adamID + ".m3u8"}, nil
			},
			nativeAcquireFairPlayMVKeyFn: func(ctx context.Context, adamID, keyURI string, opts amcore.FairPlayMusicVideoKeyOptions) (*amcore.KeyMaterial, error) {
				gotAccount = amcore.AccountFromContext(ctx)
				k, _ := fairplay.NewKey(make([]byte, 16), make([]byte, 16))
				return &amcore.KeyMaterial{Key: k, KeyURI: keyURI + ":" + adamID + ":" + opts.KeyServerURL}, nil
			},
		}
		vid, err := c.WebPlaybackMusicVideo(amcore.WithRegion(t.Context(), "jp"), "999")
		if err != nil || vid.HLSPlaylistURL != "https://cdn.example/999.m3u8" {
			t.Fatalf("WebPlaybackMusicVideo = (%+v, %v)", vid, err)
		}
		km, err := c.AcquireFairPlayMusicVideoKey(amcore.WithAccount(t.Context(), "acct-1"), "999", "skd://mv", amcore.FairPlayMusicVideoKeyOptions{KeyServerURL: "https://lic.example"})
		if err != nil || km == nil || km.KeyURI != "skd://mv:999:https://lic.example" {
			t.Fatalf("AcquireFairPlayMusicVideoKey = (%+v, %v)", km, err)
		}
		if gotRegion != "jp" || gotAccount != "acct-1" {
			t.Fatalf("forwarded ctx region=%q account=%q, want jp / acct-1", gotRegion, gotAccount)
		}
	})
}

func TestDRMHTTPClientUsesConfiguredOrBoundedDefault(t *testing.T) {
	t.Parallel()
	var nilClient *Client
	hc := nilClient.HTTPClient()
	if hc == nil || hc == http.DefaultClient || hc.Timeout <= 0 {
		t.Fatalf("default HTTPClient = %+v, want bounded non-DefaultClient", hc)
	}

	custom := &http.Client{Timeout: 12 * time.Second}
	c := &Client{httpClient: custom}
	if got := c.HTTPClient(); got != custom {
		t.Fatalf("configured HTTPClient = %p, want %p", got, custom)
	}
}

func TestRemoteWrapperWebPlaybackAndLicense(t *testing.T) {
	t.Parallel()
	var gotDRMType, gotAuth string
	wantLic := []byte("<PlayReadyLicense>ok</PlayReadyLicense>")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/status":
			_, _ = w.Write([]byte(`{"code":0,"msg":"OK","data":{"ready":true,"regions":["us","in"]}}`))
		case "/webplayback":
			if r.URL.Query().Get("adamId") != "1767511518" {
				_, _ = w.Write([]byte(`{"code":404,"msg":"not found"}`))
				return
			}
			_, _ = w.Write([]byte(`{"code":0,"msg":"SUCCESS","data":{"adamId":"1767511518","m3u8":"https://mvod.example/master.m3u8"}}`))
		case "/license":
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			gotDRMType = body["drm-type"]
			resp := map[string]any{
				"code": 0,
				"msg":  "SUCCESS",
				"data": map[string]string{
					"license": base64.StdEncoding.EncodeToString(wantLic),
				},
			}
			_ = json.NewEncoder(w).Encode(resp)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	rc, err := amwrapper.NewClient(amwrapper.Config{Address: srv.URL, Token: "secret-tok"})
	if err != nil {
		t.Fatalf("amwrapper.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = rc.Close() })

	c := &Client{
		httpClient: srv.Client(),
		remote:     rc,
		remoteCfg:  config.WrapperConfig{Address: srv.URL, Token: "secret-tok"},
	}

	if !c.HasReadyAccount() {
		t.Fatal("HasReadyAccount = false with remote wrapper configured")
	}
	if c.HasFairPlayMVKey() {
		t.Fatal("HasFairPlayMVKey = true with remote-only wrapper")
	}
	_, sf := c.ProbeAccount(t.Context())
	if sf != "us" {
		t.Fatalf("ProbeAccount region = %q, want us", sf)
	}

	vid, err := c.WebPlaybackMusicVideo(t.Context(), "1767511518")
	if err != nil || vid.HLSPlaylistURL != "https://mvod.example/master.m3u8" {
		t.Fatalf("WebPlaybackMusicVideo = (%+v, %v)", vid, err)
	}
	if gotAuth != "Bearer secret-tok" {
		t.Fatalf("Authorization = %q, want Bearer secret-tok", gotAuth)
	}

	lic, err := c.AcquireDRMLicense(t.Context(), "1767511518", ampapi.KeySystemPlayReady, "data:text/plain;base64,AAAA", []byte("challenge-xml"))
	if err != nil || !bytes.Equal(lic, wantLic) {
		t.Fatalf("AcquireDRMLicense = (%q, %v), want %q", lic, err, wantLic)
	}
	if gotDRMType != "pr" {
		t.Fatalf("drm-type = %q, want pr", gotDRMType)
	}
}
