package drm

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBuiltinPuppyReadyParsesAndVerifiesChain(t *testing.T) {
	t.Parallel()
	meta, raw, err := ParseBuiltinPlayReady(time.Now())
	if err != nil {
		t.Fatalf("ParseBuiltinPlayReady: %v", err)
	}
	if meta.Kind != KindPlayReady {
		t.Fatalf("Kind = %q, want %q", meta.Kind, KindPlayReady)
	}
	if meta.SecurityLevel != "SL3000" {
		t.Fatalf("SecurityLevel = %q, want SL3000", meta.SecurityLevel)
	}
	if meta.MaxQuality != Quality2160p {
		t.Fatalf("MaxQuality = %q, want %q", meta.MaxQuality, Quality2160p)
	}
	if !meta.ChainVerified || !meta.Enabled {
		t.Fatalf("expected verified enabled credential, got %+v", meta)
	}

	// Verify that a real PlayReady SOAP AcquireLicense challenge can be constructed.
	loaded, err := ParseLoadedDevice(meta, raw)
	if err != nil {
		t.Fatalf("ParseLoadedDevice: %v", err)
	}
	if loaded.PlayReady == nil {
		t.Fatal("loaded.PlayReady is nil")
	}
	wrm := `<WRMHEADER xmlns="http://schemas.microsoft.com/DRM/2007/03/PlayReadyHeader" version="4.0.0.0"><DATA><PROTECTINFO><KEYLEN>16</KEYLEN><ALGID>AESCTR</ALGID></PROTECTINFO><KID>AAAAAAAAAAAAAAAAAAAAAA==</KID></DATA></WRMHEADER>`
	sess, err := loaded.PlayReady.NewSessionFromInitData([]byte(wrm))
	if err != nil {
		t.Fatalf("NewSessionFromInitData: %v", err)
	}
	if !bytes.Contains(sess.Challenge, []byte("<AcquireLicense")) || !strings.Contains(string(sess.Challenge), "<SignatureValue>") {
		t.Fatalf("unexpected challenge payload: %d bytes", len(sess.Challenge))
	}
}

func TestEnsureBuiltinPlayReadySeedsOnceAndRespectsUserChanges(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "drm")
	st, err := NewStore(dir, nil)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	if err := st.EnsureBuiltinPlayReady(); err != nil {
		t.Fatalf("EnsureBuiltinPlayReady: %v", err)
	}
	snap := st.Snapshot()
	if len(snap.Credentials) != 1 {
		t.Fatalf("credentials len = %d, want 1", len(snap.Credentials))
	}
	if !snap.Capabilities.HasEnabled || !snap.Capabilities.Can4K || !snap.Capabilities.CanPlayReady4K {
		t.Fatalf("expected 4K PlayReady capability, got %+v", snap.Capabilities)
	}
	seededID := snap.Credentials[0].ID

	// Calling EnsureBuiltinPlayReady again is a no-op.
	if err := st.EnsureBuiltinPlayReady(); err != nil {
		t.Fatalf("second EnsureBuiltinPlayReady: %v", err)
	}
	if got := len(st.Snapshot().Credentials); got != 1 {
		t.Fatalf("duplicate seed created: %d credentials", got)
	}

	// LoadEnabledDevices returns the ready PlayReady SL3000 device.
	devs := st.LoadEnabledDevices()
	if len(devs) != 1 || devs[0].PlayReady == nil || devs[0].Credential.ID != seededID {
		t.Fatalf("LoadEnabledDevices mismatch: %+v", devs)
	}

	// If user deletes it and restarts, EnsureBuiltinPlayReady must not re-add it.
	if err := st.Delete(seededID); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	reloaded, err := NewStore(dir, nil)
	if err != nil {
		t.Fatalf("reload NewStore: %v", err)
	}
	if err := reloaded.EnsureBuiltinPlayReady(); err != nil {
		t.Fatalf("reloaded EnsureBuiltinPlayReady: %v", err)
	}
	if got := len(reloaded.Snapshot().Credentials); got != 0 {
		t.Fatalf("deleted built-in credential was re-seeded on reload: %d", got)
	}
}
