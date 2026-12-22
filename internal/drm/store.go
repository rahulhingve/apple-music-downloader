package drm

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const indexFileName = "index.json"

type persistedIndex struct {
	Version       int          `json:"version"`
	BuiltinSeeded bool         `json:"builtin_seeded,omitempty"`
	Credentials   []Credential `json:"credentials"`
}

// Store manages the prioritized pool of up to MaxCredentials PlayReady (.prd)
// and Widevine (.wvd) device credentials in a private directory (0700/0600) or
// purely in memory (NewMemoryStore).
type Store struct {
	mu            sync.RWMutex
	dir           string
	creds         []Credential
	builtinSeeded bool
	memBlobs      map[string][]byte
	live          ProbeProvider
	probes        map[probeKey]string
	now           func() time.Time
	loaded        map[string]LoadedDevice
	refresh       map[string]time.Time
	stop          context.CancelFunc
	closed        bool
	workers       sync.WaitGroup
}

// NewStore opens or initializes a file-backed DRM credential store rooted at dir.
func NewStore(dir string, live ProbeProvider) (*Store, error) {
	s := &Store{
		dir:      dir,
		memBlobs: map[string][]byte{},
		live:     live,
		now:      time.Now,
	}
	if err := s.load(); err != nil {
		return nil, err
	}
	return s, nil
}

// NewMemoryStore creates an in-memory DRM store with no disk I/O (for tests and demo mode).
func NewMemoryStore(live ProbeProvider) *Store {
	return &Store{
		memBlobs: map[string][]byte{},
		live:     live,
		now:      time.Now,
	}
}

// SetLiveProvider attaches or replaces the live license probe provider.
func (s *Store) SetLiveProvider(live ProbeProvider) {
	s.mu.Lock()
	s.live = live
	s.probes = nil
	s.loaded = nil
	s.refresh = nil
	if s.stop != nil {
		s.stop()
	}
	s.mu.Unlock()
}

func (s *Store) load() error {
	if s.dir == "" {
		return nil
	}
	raw, err := os.ReadFile(filepath.Join(s.dir, indexFileName))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("drm: read index: %w", err)
	}
	var idx persistedIndex
	if err := json.Unmarshal(raw, &idx); err != nil {
		return fmt.Errorf("drm: parse index: %w", err)
	}
	valid := make([]Credential, 0, len(idx.Credentials))
	for _, c := range idx.Credentials {
		if len(valid) >= MaxCredentials {
			break
		}
		if c.ID == "" || (c.Kind != KindPlayReady && c.Kind != KindWidevine) {
			continue
		}
		blobPath := s.blobPath(c.ID, c.Kind)
		if _, err := os.Stat(blobPath); err != nil {
			continue
		}
		valid = append(valid, c)
	}
	s.builtinSeeded = idx.BuiltinSeeded
	s.creds = normalizeCredentialOrder(valid)
	return nil
}

// EnsureBuiltinPlayReady seeds the bundled puppyready PlayReady SL3000 device
// into the store once per installation so 2160p/HDR/Dolby Vision HLS music
// video downloads work out of the box. Subsequent restarts respect user
// deletions, reordering, or disabling because BuiltinSeeded is persisted in
// index.json.
func (s *Store) EnsureBuiltinPlayReady() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.builtinSeeded {
		return nil
	}
	raw, err := DefaultPlayReadyBlob()
	if err != nil {
		return err
	}
	parsed, err := ParseAndValidate(BuiltinPuppyReadyFileName, raw, s.now())
	if err != nil {
		return fmt.Errorf("drm: validate built-in puppyready device: %w", err)
	}
	for _, existing := range s.creds {
		if existing.Fingerprint == parsed.meta.Fingerprint {
			s.builtinSeeded = true
			return s.writeIndexLocked(s.creds)
		}
	}
	if len(s.creds) >= MaxCredentials {
		s.builtinSeeded = true
		return s.writeIndexLocked(s.creds)
	}
	id, err := newCredentialID()
	if err != nil {
		return err
	}
	parsed.meta.ID = id
	if err := s.writeBlobLocked(id, parsed.meta.Kind, raw); err != nil {
		return err
	}
	next := normalizeCredentialOrder(append(slices.Clone(s.creds), parsed.meta))
	prevSeeded := s.builtinSeeded
	s.builtinSeeded = true
	if err := s.writeIndexLocked(next); err != nil {
		s.builtinSeeded = prevSeeded
		s.removeBlobLocked(id, parsed.meta.Kind)
		return err
	}
	s.creds = next
	s.loaded = nil
	return nil
}

func (s *Store) blobPath(id string, kind Kind) string {
	ext := ".wvd"
	if kind == KindPlayReady {
		ext = ".prd"
	}
	return filepath.Join(s.dir, id+ext)
}

func normalizeCredentialOrder(list []Credential) []Credential {
	enabled := make([]Credential, 0, len(list))
	disabled := make([]Credential, 0, len(list))
	for _, c := range list {
		if c.Enabled {
			enabled = append(enabled, c)
		} else {
			disabled = append(disabled, c)
		}
	}
	return append(enabled, disabled...)
}

// Snapshot returns the current ordered credentials and unlocked MV capabilities.
func (s *Store) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	list := slices.Clone(s.creds)
	if list == nil {
		list = []Credential{}
	}
	return Snapshot{
		MaxCredentials: MaxCredentials,
		Credentials:    list,
		Capabilities:   ComputeCapabilities(list),
	}
}

// Import auto-detects, validates, deduplicates, and persists a .prd or .wvd
// credential. When autoVerify is true and a live Apple Music account is ready,
// Import immediately runs a read-only Apple license probe before returning.
func (s *Store) Import(ctx context.Context, fileName string, raw []byte, autoVerify bool) (Credential, error) {
	parsed, err := ParseAndValidate(fileName, raw, s.now())
	if err != nil {
		return Credential{}, err
	}

	s.mu.Lock()
	for _, existing := range s.creds {
		if existing.Fingerprint == parsed.meta.Fingerprint {
			s.mu.Unlock()
			return existing, ErrDuplicate
		}
	}
	if len(s.creds) >= MaxCredentials {
		s.mu.Unlock()
		return Credential{}, ErrLimitReached
	}

	id, err := newCredentialID()
	if err != nil {
		s.mu.Unlock()
		return Credential{}, err
	}
	parsed.meta.ID = id
	blob := bytes.Clone(raw)

	if err := s.writeBlobLocked(id, parsed.meta.Kind, blob); err != nil {
		s.mu.Unlock()
		return Credential{}, err
	}
	// Place newly imported enabled credential at the end of the enabled block.
	next := normalizeCredentialOrder(append(slices.Clone(s.creds), parsed.meta))
	if err := s.writeIndexLocked(next); err != nil {
		s.removeBlobLocked(id, parsed.meta.Kind)
		s.mu.Unlock()
		return Credential{}, err
	}
	s.creds = next
	live := s.live
	meta := parsed.meta
	s.mu.Unlock()

	if autoVerify && live != nil && live.HasReadyAccount() {
		outcome := s.probeCredentialLive(ctx, live, parsed)
		updated, aerr := s.applyOutcome(id, outcome)
		if aerr != nil {
			if !errors.Is(aerr, ErrNotFound) {
				return meta, aerr
			}
		} else {
			meta = updated
		}
	}
	return meta, nil
}

// SetOrder sets the enabled credential IDs in priority order. Any stored
// credential omitted from enabledIDs stays in the pool as disabled (matching
// AMDL's codec priority dual-block model). Unknown IDs are rejected.
func (s *Store) SetOrder(enabledIDs []string) (Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	byID := make(map[string]Credential, len(s.creds))
	for _, c := range s.creds {
		byID[c.ID] = c
	}

	seen := make(map[string]bool, len(enabledIDs))
	next := make([]Credential, 0, len(s.creds))
	for _, rawID := range enabledIDs {
		id := strings.TrimSpace(rawID)
		if id == "" || seen[id] {
			continue
		}
		c, ok := byID[id]
		if !ok {
			return Snapshot{}, fmt.Errorf("%w: %s", ErrNotFound, id)
		}
		seen[id] = true
		c.Enabled = true
		next = append(next, c)
	}
	for _, c := range s.creds {
		if seen[c.ID] {
			continue
		}
		c.Enabled = false
		next = append(next, c)
	}
	if err := s.writeIndexLocked(next); err != nil {
		return Snapshot{}, err
	}
	s.creds = next
	s.loaded = nil
	return Snapshot{
		MaxCredentials: MaxCredentials,
		Credentials:    slices.Clone(s.creds),
		Capabilities:   ComputeCapabilities(s.creds),
	}, nil
}

// Verify runs a live read-only Apple Music license probe against credential id.
func (s *Store) Verify(ctx context.Context, id string) (Credential, error) {
	id = strings.TrimSpace(id)
	parsed, live, err := s.loadParsed(id)
	if err != nil {
		return Credential{}, err
	}
	outcome := s.probeCredentialLive(ctx, live, parsed)
	return s.applyOutcome(id, outcome)
}

// VerifyAll probes every stored credential with bounded concurrency (2).
func (s *Store) VerifyAll(ctx context.Context) (Snapshot, error) {
	snap := s.Snapshot()
	if len(snap.Credentials) == 0 {
		return snap, nil
	}
	sem := make(chan struct{}, 2)
	var (
		wg    sync.WaitGroup
		errMu sync.Mutex
		errs  []error
	)
	for _, c := range snap.Credentials {
		id := c.ID
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			if _, err := s.Verify(ctx, id); err != nil && !errors.Is(err, ErrNotFound) {
				errMu.Lock()
				errs = append(errs, fmt.Errorf("verify %s: %w", id, err))
				errMu.Unlock()
			}
		}()
	}
	wg.Wait()
	if cerr := ctx.Err(); cerr != nil {
		errs = append(errs, cerr)
	}
	return s.Snapshot(), errors.Join(errs...)
}

// Delete removes credential id from the pool and deletes its private key file.
func (s *Store) Delete(id string) error {
	id = strings.TrimSpace(id)
	s.mu.Lock()
	defer s.mu.Unlock()

	idx := slices.IndexFunc(s.creds, func(c Credential) bool { return c.ID == id })
	if idx < 0 {
		return ErrNotFound
	}
	removed := s.creds[idx]
	next := append(slices.Clone(s.creds[:idx]), s.creds[idx+1:]...)
	if err := s.writeIndexLocked(next); err != nil {
		return err
	}
	s.removeBlobLocked(removed.ID, removed.Kind)
	delete(s.loaded, id)
	delete(s.refresh, id)
	s.creds = next
	return nil
}

// LoadEnabledDevices returns all enabled, non-rejected devices in priority order
// ready for the download pipeline.
func (s *Store) LoadEnabledDevices() []LoadedDevice {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	if s.loaded == nil {
		s.loaded = make(map[string]LoadedDevice)
	}
	out := make([]LoadedDevice, 0, len(s.creds))
	for _, c := range s.creds {
		if !c.EffectiveUsable() {
			continue
		}
		// Device material is immutable for this ID. Each request still
		// creates its own session and reads the latest verification result.
		dev, ok := s.loaded[c.ID]
		if !ok {
			raw, err := s.readBlobLocked(c.ID, c.Kind)
			if err != nil {
				continue
			}
			dev, err = ParseLoadedDevice(c, raw)
			if err != nil {
				continue
			}
			s.loaded[c.ID] = dev
		}
		dev.Credential = c
		out = append(out, dev)
	}
	return out
}

func (s *Store) loadParsed(id string) (*parsedCredential, ProbeProvider, error) {
	s.mu.RLock()
	idx := slices.IndexFunc(s.creds, func(c Credential) bool { return c.ID == id })
	if idx < 0 {
		s.mu.RUnlock()
		return nil, nil, ErrNotFound
	}
	c := s.creds[idx]
	live := s.live
	s.mu.RUnlock()

	raw, err := s.readBlob(c.ID, c.Kind)
	if err != nil {
		return nil, nil, err
	}
	parsed, err := ParseAndValidate(c.FileName, raw, s.now())
	if err != nil {
		return nil, nil, err
	}
	parsed.meta.ID = c.ID
	parsed.meta.Enabled = c.Enabled
	parsed.meta.ImportedAt = c.ImportedAt
	return parsed, live, nil
}

// RecordDownload records only the device that actually produced the finished
// video. A lower-quality download proves neither a cap nor 4K support.
func (s *Store) RecordDownload(c Credential, storefront, adamID string, height int) error {
	if height < 1080 {
		return nil
	}
	quality := Quality1080p
	if height >= 2160 {
		quality = Quality2160p
	}
	if sf := strings.ToLower(strings.TrimSpace(storefront)); sf != "" && adamID != "" {
		s.rememberProbe(probeKey{sf, c.Kind, quality}, adamID)
	}
	if quality != c.MaxQuality {
		return nil
	}
	// The download may have started before a more recent recheck rejected
	// this device or reduced its capabilities.
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Contains(s.creds, c) || !c.EffectiveUsable() {
		return nil
	}
	_, err := s.applyOutcomeLocked(c.ID, verifyOutcome{
		status: StatusVerified, maxQ: quality, detail: "Apple license verified",
	})
	return err
}

func (s *Store) applyOutcome(id string, out verifyOutcome) (Credential, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applyOutcomeLocked(id, out)
}

func (s *Store) applyOutcomeLocked(id string, out verifyOutcome) (Credential, error) {
	idx := slices.IndexFunc(s.creds, func(c Credential) bool { return c.ID == id })
	if idx < 0 {
		return Credential{}, ErrNotFound
	}
	c := s.creds[idx]
	if (out.status == StatusLocalOK || out.status == StatusError) && (c.Status == StatusVerified || c.Status == StatusRejected) {
		// A transient failure or an empty chart cannot overturn online evidence.
		c.VerifyIncomplete = true
		if out.status == StatusError {
			c.VerifyError = out.errMsg
		}
	} else {
		c.VerifyIncomplete = out.incomplete
		c.Status = out.status
		c.MaxQuality = out.maxQ
		c.VerifyLatencyMS = out.latencyMS
		c.VerifyDetail = out.detail
		c.VerifyError = out.errMsg
		c.VerifyErrorCode = out.errCode
	}
	if out.status == StatusVerified || out.status == StatusRejected {
		c.VerifiedAt = s.now().UTC().Format(time.RFC3339)
	}
	next := slices.Clone(s.creds)
	next[idx] = c
	if err := s.writeIndexLocked(next); err != nil {
		return Credential{}, err
	}
	s.creds = next
	if !c.EffectiveUsable() {
		delete(s.loaded, id)
	}
	return c, nil
}

func (s *Store) readBlob(id string, kind Kind) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.readBlobLocked(id, kind)
}

func (s *Store) readBlobLocked(id string, kind Kind) ([]byte, error) {
	if raw, ok := s.memBlobs[id]; ok {
		return bytes.Clone(raw), nil
	}
	dir := s.dir
	if dir == "" {
		return nil, ErrNotFound
	}
	raw, err := os.ReadFile(s.blobPath(id, kind))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return raw, nil
}

func (s *Store) writeBlobLocked(id string, kind Kind, raw []byte) error {
	if s.dir == "" {
		s.memBlobs[id] = bytes.Clone(raw)
		return nil
	}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return fmt.Errorf("drm: create dir: %w", err)
	}
	return writeFileAtomic(s.blobPath(id, kind), raw, 0o600)
}

func (s *Store) removeBlobLocked(id string, kind Kind) {
	delete(s.memBlobs, id)
	if s.dir != "" {
		_ = os.Remove(s.blobPath(id, kind))
	}
}

func (s *Store) writeIndexLocked(creds []Credential) error {
	if s.dir == "" {
		return nil
	}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return fmt.Errorf("drm: create dir: %w", err)
	}
	raw, err := json.MarshalIndent(persistedIndex{
		Version:       1,
		BuiltinSeeded: s.builtinSeeded,
		Credentials:   creds,
	}, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(filepath.Join(s.dir, indexFileName), raw, 0o600)
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".drm-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	ok = true
	return nil
}

func newCredentialID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "drm_" + hex.EncodeToString(b[:]), nil
}
