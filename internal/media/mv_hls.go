package media

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	amcore "github.com/SyngUp/amcore-hiro-go"
	"github.com/SyngUp/amcore-hiro-go/ampapi"
	"github.com/SyngUp/amcore-hiro-go/cdnhttp"
	"github.com/SyngUp/amcore-hiro-go/hls"
	ammp4 "github.com/SyngUp/amcore-hiro-go/mp4"
	"github.com/SyngUp/amcore-hiro-go/schedule"
	"github.com/SyngUp/amcore-hiro-go/subtitles"

	"amdl/internal/config"
	"amdl/internal/db"
	"amdl/internal/domain"
	"amdl/internal/drm"
	"amdl/internal/logging"
	"amdl/internal/mvstream"
)

// ErrNoDRMCredentials reports that no enabled, non-rejected PlayReady or
// Widevine device credentials are available, so callers should use the
// built-in Classic 1080p music-video path.
var ErrNoDRMCredentials = errors.New("media: no enabled PlayReady/Widevine DRM credentials")

type fairPlayMVKeyProvider interface {
	AcquireFairPlayMusicVideoKey(ctx context.Context, adamID, keyURI string, opts amcore.FairPlayMusicVideoKeyOptions) (*amcore.KeyMaterial, error)
}

func (d *Downloader) fairPlayProvider() (fairPlayMVKeyProvider, bool) {
	return d.fairPlayProviderFor(context.Background())
}

func (d *Downloader) fairPlayProviderFor(ctx context.Context) (fairPlayMVKeyProvider, bool) {
	live := d.liveProvider(ctx)
	if live == nil {
		return nil, false
	}
	if checker, ok := live.(interface{ HasFairPlayMVKey() bool }); ok && !checker.HasFairPlayMVKey() {
		return nil, false
	}
	fp, ok := live.(fairPlayMVKeyProvider)
	if !ok || !live.HasReadyAccount() {
		return nil, false
	}
	return fp, true
}

func (d *Downloader) builtInFairPlayAvailable() bool {
	_, ok := d.fairPlayProvider()
	return ok
}

func (d *Downloader) builtInFairPlayAvailableFor(ctx context.Context) bool {
	_, ok := d.fairPlayProviderFor(ctx)
	return ok
}

func fairPlayKeyAndIV(km *amcore.KeyMaterial) (key, iv []byte) {
	if km == nil || km.Key == nil {
		return nil, nil
	}
	key = km.Key.KeyBytes()
	iv = km.Key.IVBytes()
	if len(iv) == 0 && len(km.ContentIV) > 0 {
		iv = append([]byte(nil), km.ContentIV...)
	}
	return key, iv
}

// SetDRM attaches the DRM credential pool and live license provider to d.
func (d *Downloader) SetDRM(store *drm.Store, live drm.LiveProvider) {
	if d == nil {
		return
	}
	d.drmStore = store
	d.drmLive = live
}

func (d *Downloader) recordMVDownload(ctx context.Context, adamID string, cred drm.Credential, variant hls.VideoVariant) {
	if d == nil || d.drmStore == nil || cred.ID == "" {
		return
	}
	// A bookkeeping failure cannot undo an already committed file.
	err := d.drmStore.RecordDownload(cred, amcore.RegionFromContext(ctx), adamID, variant.EffectiveHeight())
	if err != nil && !errors.Is(err, drm.ErrNotFound) {
		logging.FromContext(ctx, d.logger).Warn("record MV verification", "error", err)
	}
}

func compatibleDevicesForVariant(devs []drm.LoadedDevice, v hls.VideoVariant, pl hls.EncryptedMediaPlaylist) []drm.LoadedDevice {
	out := make([]drm.LoadedDevice, 0, len(devs))
	for _, dev := range devs {
		format := dev.Credential.Kind.KeyFormat()
		can4K := dev.Credential.MaxQuality == drm.Quality2160p
		if !can4K && v.EffectiveHeight() > 1080 {
			continue
		}
		if _, ok := pl.KeyFor(format); ok && v.AllowsDRM(format, can4K) {
			out = append(out, dev)
		}
	}
	return out
}

func contentKeyCacheID(dev drm.LoadedDevice, pl hls.EncryptedMediaPlaylist) string {
	format := dev.Credential.Kind.KeyFormat()
	dk, ok := pl.KeyFor(format)
	if !ok {
		return ""
	}
	return "drm:" + dev.Credential.ID + ":" + format + ":" + strings.TrimSpace(dk.URI)
}

// acquireContentKeyCached reuses an already-unwrapped external DRM key for
// the same (keyFormat, keyURI, credentialID) during the active playback session.
func acquireContentKeyCached(
	ctx context.Context,
	live drm.LiveProvider,
	adamID string,
	pl hls.EncryptedMediaPlaylist,
	dev drm.LoadedDevice,
	cache *mvstream.KeyCache,
) ([]byte, error) {
	ck := contentKeyCacheID(dev, pl)
	if ck == "" {
		return drm.AcquireContentKey(ctx, live, adamID, pl, dev)
	}
	res, err := cache.Load(ctx, ck, func(workCtx context.Context) (mvstream.CachedKey, error) {
		k, err := drm.AcquireContentKey(workCtx, live, adamID, pl, dev)
		if err != nil {
			return mvstream.CachedKey{}, err
		}
		return mvstream.CachedKey{Key: k}, nil
	})
	return res.Key, err
}

func acquireFairPlayKey(
	ctx context.Context,
	fp fairPlayMVKeyProvider,
	adamID, keyURI string,
	opts amcore.FairPlayMusicVideoKeyOptions,
	refresh bool,
) ([]byte, []byte, error) {
	uri := strings.TrimSpace(keyURI)
	if refresh {
		if inv, ok := fp.(interface{ InvalidateMusicVideoKey(string) }); ok {
			inv.InvalidateMusicVideoKey(uri)
		}
	}
	km, err := fp.AcquireFairPlayMusicVideoKey(ctx, adamID, uri, opts)
	if err != nil {
		return nil, nil, err
	}
	k, iv := fairPlayKeyAndIV(km)
	if len(k) == 0 {
		return nil, nil, errors.New("fairplay returned empty key material")
	}
	return k, iv, nil
}

func acquireAudioKey(
	ctx context.Context,
	live drm.LiveProvider,
	adamID string,
	pl hls.EncryptedMediaPlaylist,
	preferred drm.LoadedDevice,
	all []drm.LoadedDevice,
	fpOpts amcore.FairPlayMusicVideoKeyOptions,
	preferFairPlay bool,
	refresh bool,
) ([]byte, []byte, error) {
	if len(pl.Keys) == 0 {
		return nil, nil, nil
	}
	keyCache := mvstream.KeyCacheFromContext(ctx)
	tryFairPlay := func() ([]byte, []byte, error) {
		fp, ok := live.(fairPlayMVKeyProvider)
		if !ok || live == nil || !live.HasReadyAccount() {
			return nil, nil, nil
		}
		fpKey, ok := pl.KeyFor(hls.FairPlayKeyFormat)
		if !ok || strings.TrimSpace(fpKey.URI) == "" {
			return nil, nil, nil
		}
		return acquireFairPlayKey(ctx, fp, adamID, fpKey.URI, fpOpts, refresh)
	}
	var lastErr error
	if preferFairPlay {
		k, iv, err := tryFairPlay()
		if err == nil && len(k) > 0 {
			return k, iv, nil
		}
		if err != nil {
			if ctx.Err() != nil || isAccountFatalError(err) {
				return nil, nil, err
			}
			lastErr = err
		}
	}
	tryOrder := make([]drm.LoadedDevice, 0, len(all)+1)
	if preferred.Credential.ID != "" {
		tryOrder = append(tryOrder, preferred)
	}
	for _, d := range all {
		if d.Credential.ID != preferred.Credential.ID {
			tryOrder = append(tryOrder, d)
		}
	}
	for _, dev := range tryOrder {
		k, err := acquireContentKeyCached(ctx, live, adamID, pl, dev, keyCache)
		if err == nil && len(k) > 0 {
			return k, nil, nil
		}
		if ctx.Err() != nil || isAccountFatalError(err) {
			return nil, nil, err
		}
		lastErr = err
	}
	if !preferFairPlay {
		k, iv, err := tryFairPlay()
		if err == nil && len(k) > 0 {
			return k, iv, nil
		}
		if err != nil {
			if ctx.Err() != nil || isAccountFatalError(err) {
				return nil, nil, err
			}
			lastErr = err
		}
	}
	if lastErr == nil {
		lastErr = errors.New("no compatible DRM credential for audio rendition")
	}
	return nil, nil, lastErr
}

// hlsSegmentLookahead bounds how many prefetched segments may sit ahead of the
// in-order decrypt consumer; active concurrent fetches are gated by 1 primary
// slot plus the shared segmentPool.extraConns semaphore (at most
// defaultPerTrackSegments-1 extra per stream).
const (
	hlsSegmentLookahead   = 8
	hlsSegmentMaxAttempts = 3
	hlsInMemMaxSegBytes   = 8 << 20
	hlsProgressStepBytes  = 256 << 10
)

// hlsResumeSpec identifies a persistent resumable checkpoint under temp_dir
// for a single-file HLS MV track so pause/restart reuses downloaded ranges.
type hlsResumeSpec struct {
	dir   string
	owner string
	key   string
}

func (s hlsResumeSpec) enabled() bool {
	return s.dir != "" && s.owner != "" && s.key != ""
}

func (s hlsResumeSpec) paths() (rawPath, metaPath string) {
	return resumableDownloadPaths(s.dir, s.owner, s.key)
}

func (s hlsResumeSpec) cleanup() {
	if !s.enabled() {
		return
	}
	rawPath, _ := s.paths()
	cleanupResumableDownload(rawPath)
}

// hlsMuxHeadPadding reserves enough leading free space before mdat so
// ammp4.WriteTags can commit metadata + embedded cover art in-place via
// Fast Path 1 instead of copying the entire 200 MiB–1.5 GiB video payload.
func hlsMuxHeadPadding(embedCover bool, coverBytes int) uint64 {
	const base = uint64(32 << 10)
	if !embedCover || coverBytes <= 0 {
		return base
	}
	want := uint64(coverBytes) + (64 << 10)
	const maxPad = uint64(64 << 20)
	if want > maxPad {
		return maxPad
	}
	return want
}

func (d *Downloader) beginHLSStreamTransfer(uri string) (*http.Client, func(cdnhttp.DownloadResult, error)) {
	if d != nil && d.routes != nil && !d.cfg.Simulate.Enabled {
		return d.beginMediaTransfer(uri)
	}
	return d.hlsHTTPClient(), nil
}

func (d *Downloader) downloadHLSAVPair(
	ctx context.Context,
	videoPlaylistURL string,
	videoPL hls.EncryptedMediaPlaylist,
	videoKey, videoIV []byte,
	videoDst string,
	audioPlaylistURL string,
	audioPL hls.EncryptedMediaPlaylist,
	audioKey, audioIV []byte,
	audioDst string,
	onProgress func(frac float64, doneBytes int64),
) error {
	_, err := d.downloadHLSAVPairWithResume(
		ctx,
		videoPlaylistURL, videoPL, videoKey, videoIV, videoDst, hlsResumeSpec{},
		audioPlaylistURL, audioPL, audioKey, audioIV, audioDst, hlsResumeSpec{},
		onProgress,
	)
	return err
}

func (d *Downloader) downloadHLSAVPairWithResume(
	ctx context.Context,
	videoPlaylistURL string,
	videoPL hls.EncryptedMediaPlaylist,
	videoKey, videoIV []byte,
	videoDst string,
	videoResume hlsResumeSpec,
	audioPlaylistURL string,
	audioPL hls.EncryptedMediaPlaylist,
	audioKey, audioIV []byte,
	audioDst string,
	audioResume hlsResumeSpec,
	onProgress func(frac float64, doneBytes int64),
) (int64, error) {
	dlCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var reportMu sync.Mutex
	var (
		videoDone, audioDone       int64
		videoTotal                 = videoPL.EstimatedBytes()
		audioTotal                 = audioPL.EstimatedBytes()
		videoSegFrac, audioSegFrac float64
		maxFrac                    float64
		maxDoneBytes               int64
	)
	updateTrack := func(isVideo bool, done, total int64, segFrac float64) {
		reportMu.Lock()
		defer reportMu.Unlock()
		if isVideo {
			if done > videoDone {
				videoDone = done
			}
			if total > 0 {
				videoTotal = total
			}
			if f := clampFrac(segFrac); f > videoSegFrac {
				videoSegFrac = f
			}
		} else {
			if done > audioDone {
				audioDone = done
			}
			if total > 0 {
				audioTotal = total
			}
			if f := clampFrac(segFrac); f > audioSegFrac {
				audioSegFrac = f
			}
		}
		if onProgress == nil {
			return
		}
		doneSum := videoDone + audioDone
		if doneSum < maxDoneBytes {
			doneSum = maxDoneBytes
		} else {
			maxDoneBytes = doneSum
		}
		var frac float64
		if videoTotal > 0 && audioTotal > 0 {
			frac = float64(doneSum) / float64(videoTotal+audioTotal)
		} else {
			frac = 0.90*videoSegFrac + 0.10*audioSegFrac
		}
		frac = clampFrac(frac)
		if frac < maxFrac {
			frac = maxFrac
		} else {
			maxFrac = frac
		}
		onProgress(frac, doneSum)
	}

	var videoErr, audioErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		videoErr = d.downloadAndDecryptHLSStreamWithResume(dlCtx, videoPlaylistURL, videoPL, videoKey, videoIV, videoDst, videoResume, func(done, total int64, segFrac float64) {
			updateTrack(true, done, total, segFrac)
		})
		if videoErr != nil {
			cancel()
		}
	}()
	go func() {
		defer wg.Done()
		audioErr = d.downloadAndDecryptHLSStreamWithResume(dlCtx, audioPlaylistURL, audioPL, audioKey, audioIV, audioDst, audioResume, func(done, total int64, segFrac float64) {
			updateTrack(false, done, total, segFrac)
		})
		if audioErr != nil {
			cancel()
		}
	}()
	wg.Wait()
	reportMu.Lock()
	totalBytes := max(maxDoneBytes, videoTotal+audioTotal)
	reportMu.Unlock()
	if videoErr != nil {
		return totalBytes, fmt.Errorf("video track: %w", videoErr)
	}
	if audioErr != nil {
		return totalBytes, fmt.Errorf("audio track: %w", audioErr)
	}
	return totalBytes, nil
}

func (d *Downloader) downloadAndDecryptHLSStreamWithResume(
	ctx context.Context,
	playlistURL string,
	pl hls.EncryptedMediaPlaylist,
	key []byte,
	contentIV []byte,
	dstPath string,
	resume hlsResumeSpec,
	onProgress func(doneBytes, totalBytes int64, segFrac float64),
) error {
	if spec, ok := pl.ContiguousSingleFile(playlistURL, defaultMinSegmentedBytes); ok {
		return d.downloadAndDecryptSingleFileHLSWithResume(ctx, spec, key, contentIV, dstPath, resume, onProgress)
	}
	return d.downloadAndDecryptMultiSegmentHLS(ctx, playlistURL, pl, key, contentIV, dstPath, onProgress)
}

func decryptHLSReaderToFile(
	ctx context.Context,
	r io.Reader,
	initLen int64,
	key []byte,
	contentIV []byte,
	dstPath string,
) error {
	var initBytes []byte
	var encInfo ammp4.InitEncryption
	if initLen > 0 {
		initBytes = make([]byte, initLen)
		if _, err := io.ReadFull(r, initBytes); err != nil {
			return fmt.Errorf("read init segment: %w", err)
		}
		initSeg, _, err := ammp4.ReadInitSegment(bytes.NewReader(initBytes), 0)
		if err != nil {
			return fmt.Errorf("parse init segment: %w", err)
		}
		encInfo = ammp4.InspectInitEncryption(initSeg)
	} else {
		var initBuf bytes.Buffer
		initSeg, _, err := ammp4.ReadInitSegment(io.TeeReader(r, &initBuf), 0)
		if err != nil {
			return fmt.Errorf("parse init segment: %w", err)
		}
		encInfo = ammp4.InspectInitEncryption(initSeg)
		initBytes = initBuf.Bytes()
	}
	src := io.MultiReader(bytes.NewReader(initBytes), r)

	outFile, err := os.Create(dstPath)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(outFile, transferBufferBytes)
	var runErr error
	if len(key) == 0 || encInfo.Scheme == "" {
		_, runErr = io.Copy(bw, src)
	} else {
		dec, derr := ammp4.NewSampleDecrypterWithIV(encInfo, key, contentIV)
		if derr != nil {
			runErr = derr
		} else {
			keyOf := func(_ int, _ bool) (ammp4.SampleDecrypter, error) {
				return dec, nil
			}
			runErr = ammp4.DecryptStream(ctx, src, bw, keyOf, ammp4.StreamOptions{})
		}
	}
	if runErr != nil {
		_ = outFile.Close()
		return runErr
	}
	if err := bw.Flush(); err != nil {
		_ = outFile.Close()
		return err
	}
	return outFile.Close()
}

func (d *Downloader) downloadAndDecryptSingleFileHLS(
	ctx context.Context,
	spec hls.SingleFileSpec,
	key []byte,
	contentIV []byte,
	dstPath string,
	onProgress func(doneBytes, totalBytes int64, segFrac float64),
) error {
	return d.downloadAndDecryptSingleFileHLSWithResume(ctx, spec, key, contentIV, dstPath, hlsResumeSpec{}, onProgress)
}

func (d *Downloader) downloadAndDecryptSingleFileHLSWithResume(
	ctx context.Context,
	spec hls.SingleFileSpec,
	key []byte,
	contentIV []byte,
	dstPath string,
	resume hlsResumeSpec,
	onProgress func(doneBytes, totalBytes int64, segFrac float64),
) error {
	var rawPath, metaPath string
	if resume.enabled() {
		rawPath, metaPath = resume.paths()
		if err := os.MkdirAll(filepath.Dir(rawPath), 0o755); err != nil {
			return fmt.Errorf("create hls resume dir: %w", err)
		}
	} else {
		rawPath = dstPath + ".raw.part"
		metaPath = rawPath + ".meta"
		defer func() {
			_ = os.Remove(rawPath)
			_ = os.Remove(metaPath)
		}()
	}

	client, finish := d.beginHLSStreamTransfer(spec.URL)
	var (
		res              cdnhttp.DownloadResult
		dlErr            error
		transferFinished bool
	)
	finishTransfer := func(r cdnhttp.DownloadResult, err error) {
		if transferFinished || finish == nil {
			return
		}
		transferFinished = true
		if ctx.Err() != nil {
			finish(r, context.Canceled)
		} else {
			finish(r, err)
		}
	}
	defer func() {
		finishTransfer(res, dlErr)
	}()

	var pool *segmentPool
	if d != nil {
		pool = d.segmentPool
	}
	segCfg := defaultSegmentConfig(pool)
	if d != nil {
		segCfg.logger = logging.FromContext(ctx, d.logger)
	}
	dl := cdnhttp.NewSegmentedDownloader(segCfg.toSegmentedOptions(client, mediaStallTimeout))

	var gate *bandwidthGate
	if pool != nil {
		gate = pool.controller()
	}
	var progress transferProgress
	if onProgress != nil {
		progress = func(done, total int64) {
			effTotal := total
			if spec.TotalSize > 0 {
				effTotal = spec.TotalSize
				if done > effTotal {
					done = effTotal
				}
			}
			var frac float64
			if effTotal > 0 {
				frac = float64(done) / float64(effTotal)
			}
			onProgress(done, effTotal, frac)
		}
	}
	if gate != nil {
		gate.begin()
		defer func() {
			retries := res.ChunkRetries
			stalled := errors.Is(dlErr, errTransferStalled)
			if ctx.Err() != nil {
				retries = 0
				stalled = false
			}
			gate.end(retries, stalled)
		}()
		progress = gate.progress(progress)
	}

	var (
		liveMu      sync.Mutex
		liveWG      sync.WaitGroup
		liveStarted bool
		liveErr     error
		liveCancel  context.CancelFunc
		liveStream  *cdnhttp.CheckpointStream
	)
	stopLive := func(abortErr error) {
		liveMu.Lock()
		c := liveCancel
		st := liveStream
		liveMu.Unlock()
		if st != nil && abortErr != nil {
			st.Abort(abortErr)
		}
		if c != nil {
			c()
		}
		liveWG.Wait()
	}

	dlOpts := cdnhttp.DownloadOptions{
		MetaPath:   metaPath,
		OnProgress: cdnhttp.ProgressFunc(progress),
		OnStreamReady: func(stream *cdnhttp.CheckpointStream) {
			if d != nil && d.disableStreamOverlap {
				return
			}
			if total := stream.TotalBytes(); total > 0 && total < minLiveDecryptBytes {
				return
			}
			stopLive(context.Canceled)
			liveCtx, cancel := context.WithCancel(ctx)
			reader, rerr := stream.OpenReader(liveCtx, nil, nil)
			if rerr != nil {
				cancel()
				return
			}
			liveMu.Lock()
			liveStarted = true
			liveErr = nil
			liveCancel = cancel
			liveStream = stream
			liveMu.Unlock()
			liveWG.Add(1)
			go func() {
				defer liveWG.Done()
				defer cancel()
				defer reader.Close()
				var src io.Reader = reader
				if spec.TotalSize > 0 {
					src = io.LimitReader(reader, spec.TotalSize)
				}
				err := decryptHLSReaderToFile(liveCtx, src, spec.InitLen, key, contentIV, dstPath)
				liveMu.Lock()
				liveErr = err
				liveMu.Unlock()
			}()
		},
	}

	res, dlErr = dl.DownloadToFile(ctx, spec.URL, rawPath, dlOpts)
	finishTransfer(res, dlErr)
	if dlErr != nil {
		stopLive(dlErr)
		return dlErr
	}
	if liveStarted {
		liveWG.Wait()
		liveMu.Lock()
		err := liveErr
		liveMu.Unlock()
		if err != nil {
			return err
		}
		if onProgress != nil {
			tot := spec.TotalSize
			if tot <= 0 {
				tot = res.Written
			}
			onProgress(tot, tot, 1)
		}
		return nil
	}

	f, err := os.Open(rawPath)
	if err != nil {
		return err
	}
	defer f.Close()
	var src io.Reader = f
	if spec.TotalSize > 0 {
		src = io.LimitReader(f, spec.TotalSize)
	}
	if err := decryptHLSReaderToFile(ctx, src, spec.InitLen, key, contentIV, dstPath); err != nil {
		return err
	}
	if onProgress != nil {
		tot := spec.TotalSize
		if tot <= 0 {
			tot = res.Written
		}
		onProgress(tot, tot, 1)
	}
	return nil
}

type hlsSegmentResult struct {
	data    []byte
	release func()
	path    string
	size    int64
	err     error
}

func isRetryableHLSSegmentErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if errors.Is(err, errTransferStalled) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "HTTP 400"), strings.Contains(msg, "HTTP 401"),
		strings.Contains(msg, "HTTP 403"), strings.Contains(msg, "HTTP 404"),
		strings.Contains(msg, "HTTP 410"):
		return false
	case strings.Contains(msg, "HTTP 429"), strings.Contains(msg, "HTTP 5"),
		strings.Contains(msg, "incomplete "), strings.Contains(msg, "connection reset"),
		strings.Contains(msg, "broken pipe"):
		return true
	}
	return false
}

type stallResetWriter struct {
	w          io.Writer
	timer      *time.Timer
	timeout    time.Duration
	lastReset  time.Time
	onBytes    func(int64)
	pendingOut int64
	reported   int64
}

func (s *stallResetWriter) Write(p []byte) (int, error) {
	n, err := s.w.Write(p)
	if n > 0 {
		if s.timer != nil && s.timeout > 0 {
			now := time.Now()
			if now.Sub(s.lastReset) >= 250*time.Millisecond {
				s.timer.Reset(s.timeout)
				s.lastReset = now
			}
		}
		if s.onBytes != nil {
			s.pendingOut += int64(n)
			if s.pendingOut >= hlsProgressStepBytes {
				s.onBytes(s.pendingOut)
				s.reported += s.pendingOut
				s.pendingOut = 0
			}
		}
	}
	return n, err
}

func (s *stallResetWriter) flushPending() {
	if s.onBytes != nil && s.pendingOut > 0 {
		s.onBytes(s.pendingOut)
		s.reported += s.pendingOut
		s.pendingOut = 0
	}
}

func hlsSegmentAttemptLimit(ctx context.Context, d *Downloader) int {
	limit := hlsSegmentMaxAttempts
	if d != nil && d.cfg.Download.MaxAttempts > 0 {
		limit = clampAttempts(d.cfg.Download.MaxAttempts)
	}
	if maxRetries, ok := schedule.MaxRetriesFromContext(ctx); ok {
		limit = min(limit, maxRetries+1)
	}
	if limit < 1 {
		return 1
	}
	return limit
}

func streamHLSSegmentWithRetry(
	ctx context.Context,
	hc *http.Client,
	segURL string,
	br *hls.ByteRange,
	stallTimeout time.Duration,
	maxAttempts int,
	onBytes func(int64),
	onRetry func(stalled bool),
	openDst func() (io.Writer, func(commit bool) error, error),
) (int64, error) {
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	var lastErr error
	for attempt := range maxAttempts {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if attempt > 0 {
			backoff := time.Duration(attempt) * 200 * time.Millisecond
			var hint retryDelayHint
			if errors.As(lastErr, &hint) && hint.RetryDelay() > backoff {
				backoff = hint.RetryDelay()
			}
			timer := time.NewTimer(backoff)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return 0, ctx.Err()
			}
		}
		dst, finishDst, err := openDst()
		if err != nil {
			return 0, err
		}
		baseCtx := ctx
		if attempt > 0 {
			baseCtx = cdnhttp.WithHedgeDial(ctx, "")
		}
		attemptCtx, cancelAttempt := context.WithCancelCause(baseCtx)
		var stallTimer *time.Timer
		if stallTimeout > 0 {
			stallTimer = time.AfterFunc(stallTimeout, func() {
				cancelAttempt(errTransferStalled)
			})
		}
		cw := &countingWriter{w: dst}
		sw := &stallResetWriter{
			w:         cw,
			timer:     stallTimer,
			timeout:   stallTimeout,
			lastReset: time.Now(),
			onBytes:   onBytes,
		}
		serr := hls.StreamResource(attemptCtx, hc, segURL, br, sw)
		if stallTimer != nil {
			stallTimer.Stop()
		}
		cause := context.Cause(attemptCtx)
		cancelAttempt(nil)
		if serr != nil && errors.Is(cause, errTransferStalled) && ctx.Err() == nil {
			serr = errTransferStalled
		}
		if serr == nil {
			sw.flushPending()
			if ferr := finishDst(true); ferr != nil {
				return 0, ferr
			}
			return cw.n, nil
		}
		_ = finishDst(false)
		// Roll back only bytes already reported from this failed attempt so
		// unreported bytes never inflate progress or bandwidth accounting.
		sw.pendingOut = 0
		if onBytes != nil && sw.reported > 0 {
			onBytes(-sw.reported)
			sw.reported = 0
		}
		lastErr = serr
		if !isRetryableHLSSegmentErr(serr) || ctx.Err() != nil {
			return 0, serr
		}
		if onRetry != nil {
			onRetry(errors.Is(serr, errTransferStalled))
		}
	}
	return 0, lastErr
}

func (d *Downloader) downloadAndDecryptMultiSegmentHLS(
	ctx context.Context,
	playlistURL string,
	pl hls.EncryptedMediaPlaylist,
	key []byte,
	contentIV []byte,
	dstPath string,
	onProgress func(doneBytes, totalBytes int64, segFrac float64),
) error {
	initURL := hls.ResourceURL(playlistURL, pl.InitURI)
	routeURI := initURL
	if routeURI == "" && len(pl.Segments) > 0 {
		routeURI = hls.ResourceURL(playlistURL, pl.Segments[0].URI)
	}
	hc, finishRoute := d.beginHLSStreamTransfer(routeURI)
	var gate *bandwidthGate
	var extraSem *ampapi.Semaphore
	if d != nil && d.segmentPool != nil {
		gate = d.segmentPool.controller()
		extraSem = d.segmentPool.extraConns
	}
	var segRetries atomic.Int64
	var segStalled atomic.Bool
	if gate != nil {
		gate.begin()
		defer func() {
			retries := int(segRetries.Load())
			stalled := segStalled.Load()
			if ctx.Err() != nil {
				retries = 0
				stalled = false
			}
			gate.end(retries, stalled)
		}()
	}
	noteSegRetry := func(stalled bool) {
		segRetries.Add(1)
		if stalled {
			segStalled.Store(true)
		}
	}
	segAttempts := hlsSegmentAttemptLimit(ctx, d)
	var downloadedBytes atomic.Int64
	var fetchedBytes atomic.Int64
	var fetchedSegs atomic.Int64
	var progressMu sync.Mutex
	var maxReportedBytes int64
	var maxSegFrac float64
	estTotal := pl.EstimatedBytes()
	totalSegs := len(pl.Segments)
	reportProgress := func() {
		if onProgress == nil {
			return
		}
		progressMu.Lock()
		defer progressMu.Unlock()
		n := downloadedBytes.Load()
		var segFrac float64
		if totalSegs > 0 {
			doneSegs := fetchedSegs.Load()
			doneBytes := fetchedBytes.Load()
			switch {
			case doneSegs >= int64(totalSegs):
				segFrac = 1
			case doneSegs > 0 && doneBytes > 0:
				avgSeg := float64(doneBytes) / float64(doneSegs)
				inFlight := max(int64(0), n-doneBytes)
				partial := min(float64(totalSegs-int(doneSegs))*0.95, float64(inFlight)/avgSeg)
				segFrac = (float64(doneSegs) + partial) / float64(totalSegs)
			case n > 0:
				// Move smoothly before the very first segment finishes on large 4K streams.
				segFrac = min(0.9, float64(n)/(8<<20)) / float64(totalSegs)
			}
		}
		segFrac = clampFrac(segFrac)
		// Keep reported bytes and fraction strictly monotonic across retries
		// and concurrent segment workers by serializing the callback under progressMu.
		if n < maxReportedBytes {
			n = maxReportedBytes
		} else {
			maxReportedBytes = n
		}
		if segFrac < maxSegFrac {
			segFrac = maxSegFrac
		} else {
			maxSegFrac = segFrac
		}
		onProgress(n, estTotal, segFrac)
	}
	reportBytes := func(delta int64) {
		if gate != nil && delta > 0 {
			gate.add(delta)
		}
		n := downloadedBytes.Add(delta)
		if n < 0 {
			downloadedBytes.Store(0)
		}
		reportProgress()
	}
	markSegFetched := func(segBytes int64) {
		if segBytes > 0 {
			fetchedBytes.Add(segBytes)
		}
		fetchedSegs.Add(1)
		reportProgress()
	}

	var initBytes []byte
	var initErr error
	if pl.InitURI != "" {
		var initBuf bytes.Buffer
		_, initErr = streamHLSSegmentWithRetry(ctx, hc, initURL, pl.InitRange, mediaStallTimeout, segAttempts, nil, noteSegRetry, func() (io.Writer, func(bool) error, error) {
			initBuf.Reset()
			return &initBuf, func(bool) error { return nil }, nil
		})
		initBytes = initBuf.Bytes()
	}
	if initErr != nil {
		if finishRoute != nil {
			finishRoute(cdnhttp.DownloadResult{}, initErr)
		}
		return fmt.Errorf("fetch init segment: %w", initErr)
	}
	initSeg, _, err := ammp4.ReadInitSegment(bytes.NewReader(initBytes), 0)
	if err != nil {
		if finishRoute != nil {
			finishRoute(cdnhttp.DownloadResult{}, err)
		}
		return fmt.Errorf("parse init segment: %w", err)
	}
	encInfo := ammp4.InspectInitEncryption(initSeg)
	reportBytes(int64(len(initBytes)))

	var memBudget *cdnhttp.ByteBudget
	if d != nil && d.segmentPool != nil {
		memBudget = d.segmentPool.memBudget
	}

	fetchCtx, cancelFetch := context.WithCancel(ctx)
	defer cancelFetch()

	segDir := filepath.Dir(dstPath)
	segPrefix := filepath.Base(dstPath)

	fetchSegment := func(idx int, s hls.Segment) hlsSegmentResult {
		segURL := hls.ResourceURL(playlistURL, s.URI)

		// Fast path: keep small/medium segments (including Apple's
		// separate .m4s segments with nil ByteRange) in bounded RAM
		// up to hlsInMemMaxSegBytes, spilling to a 256 KiB buffered
		// temp file only if a segment exceeds the cap or budget.
		memReserve := int64(2 << 20)
		if s.ByteRange != nil && s.ByteRange.Length > 0 {
			if s.ByteRange.Length <= hlsInMemMaxSegBytes {
				memReserve = s.ByteRange.Length
			} else {
				memReserve = 0
			}
		}
		var memRelease func()
		if memReserve > 0 {
			if memBudget == nil {
				memRelease = func() {}
			} else if granted, ok := memBudget.TryAcquire(memReserve); ok {
				memRelease = func() { memBudget.Release(granted) }
			}
		}
		segPath := filepath.Join(segDir, fmt.Sprintf("%s.seg%05d.part", segPrefix, idx))
		if memRelease != nil {
			var (
				buf       bytes.Buffer
				spilled   bool
				spillFile *os.File
				spillBW   *bufio.Writer
			)
			n, serr := streamHLSSegmentWithRetry(fetchCtx, hc, segURL, s.ByteRange, mediaStallTimeout, segAttempts, reportBytes, noteSegRetry, func() (io.Writer, func(bool) error, error) {
				buf.Reset()
				spilled = false
				spillFile, spillBW = nil, nil
				sw := &spillableSegWriter{
					buf:     &buf,
					limit:   hlsInMemMaxSegBytes,
					segPath: segPath,
					onSpill: func(f *os.File, bw *bufio.Writer) {
						spilled = true
						spillFile, spillBW = f, bw
					},
				}
				return sw, func(commit bool) error {
					if !spilled {
						return nil
					}
					var flushErr error
					if commit && spillBW != nil {
						flushErr = spillBW.Flush()
					}
					var closeErr error
					if spillFile != nil {
						closeErr = spillFile.Close()
					}
					if !commit || flushErr != nil || closeErr != nil {
						_ = os.Remove(segPath)
					}
					if flushErr != nil {
						return flushErr
					}
					return closeErr
				}, nil
			})
			if serr != nil {
				memRelease()
				_ = os.Remove(segPath)
				return hlsSegmentResult{err: serr}
			}
			markSegFetched(n)
			if spilled {
				memRelease()
				return hlsSegmentResult{path: segPath, size: n}
			}
			return hlsSegmentResult{data: buf.Bytes(), release: memRelease, size: n}
		}

		// Spill path for huge 4K segments or tight memory budget:
		// write through a 256 KiB bufio.Writer.
		n, serr := streamHLSSegmentWithRetry(fetchCtx, hc, segURL, s.ByteRange, mediaStallTimeout, segAttempts, reportBytes, noteSegRetry, func() (io.Writer, func(bool) error, error) {
			f, ferr := os.Create(segPath)
			if ferr != nil {
				return nil, nil, ferr
			}
			bw := bufio.NewWriterSize(f, transferBufferBytes)
			return bw, func(commit bool) error {
				var flushErr error
				if commit {
					flushErr = bw.Flush()
				}
				closeErr := f.Close()
				if !commit || flushErr != nil || closeErr != nil {
					_ = os.Remove(segPath)
				}
				if flushErr != nil {
					return flushErr
				}
				return closeErr
			}, nil
		})
		if serr != nil {
			_ = os.Remove(segPath)
			return hlsSegmentResult{err: serr}
		}
		markSegFetched(n)
		return hlsSegmentResult{path: segPath, size: n}
	}

	pr, pw := io.Pipe()
	writeSegment := func(res hlsSegmentResult) error {
		if res.err != nil {
			return res.err
		}
		if res.release != nil {
			_, werr := pw.Write(res.data)
			res.release()
			return werr
		}
		f, oerr := os.Open(res.path)
		if oerr != nil {
			_ = os.Remove(res.path)
			return oerr
		}
		_, cerr := io.CopyBuffer(pw, f, make([]byte, transferBufferBytes))
		_ = f.Close()
		_ = os.Remove(res.path)
		return cerr
	}
	var feederWG sync.WaitGroup
	feederWG.Add(1)
	go func() {
		defer feederWG.Done()
		defer pw.Close()
		if _, werr := pw.Write(initBytes); werr != nil {
			_ = pw.CloseWithError(werr)
			return
		}
		if totalSegs <= 1 {
			// Buffer/spill single-segment fetches before writing to pw so a
			// short-read retry never duplicates partial bytes into the pipe.
			for i, seg := range pl.Segments {
				res := fetchSegment(i, seg)
				if werr := writeSegment(res); werr != nil {
					_ = pw.CloseWithError(werr)
					return
				}
			}
			return
		}

		// Gate concurrent HTTP segment fetches through 1 guaranteed primary
		// slot plus the shared segmentPool.extraConns semaphore (bounded to
		// defaultPerTrackSegments-1 extra per stream) so multi-segment HLS
		// obeys global bandwidthGate throttling instead of opening unbounded
		// parallel connections.
		primarySem := make(chan struct{}, 1)
		maxExtraPerStream := max(0, defaultPerTrackSegments-1)
		var fallbackExtraSem chan struct{}
		if extraSem == nil && maxExtraPerStream > 0 {
			fallbackExtraSem = make(chan struct{}, maxExtraPerStream)
		}
		var activeExtra atomic.Int32
		acquireNetSlot := func() (func(), error) {
			if err := fetchCtx.Err(); err != nil {
				return nil, err
			}
			select {
			case primarySem <- struct{}{}:
				return func() { <-primarySem }, nil
			default:
			}
			if extraSem != nil && int(activeExtra.Load()) < maxExtraPerStream {
				if rel, ok := extraSem.TryAcquire(); ok {
					activeExtra.Add(1)
					return func() {
						activeExtra.Add(-1)
						rel()
					}, nil
				}
			} else if fallbackExtraSem != nil {
				select {
				case fallbackExtraSem <- struct{}{}:
					return func() { <-fallbackExtraSem }, nil
				default:
				}
			}
			select {
			case primarySem <- struct{}{}:
				return func() { <-primarySem }, nil
			case <-fetchCtx.Done():
				return nil, fetchCtx.Err()
			}
		}

		lookahead := make(chan struct{}, hlsSegmentLookahead)
		slots := make([]chan hlsSegmentResult, totalSegs)
		for i := range slots {
			slots[i] = make(chan hlsSegmentResult, 1)
		}

		var workerWG sync.WaitGroup
		workerWG.Add(1)
		go func() {
			defer workerWG.Done()
			for i, seg := range pl.Segments {
				select {
				case lookahead <- struct{}{}:
				case <-fetchCtx.Done():
					return
				}
				releaseNet, acqErr := acquireNetSlot()
				if acqErr != nil {
					select {
					case <-lookahead:
					default:
					}
					return
				}
				workerWG.Add(1)
				go func(idx int, s hls.Segment, relNet func()) {
					defer workerWG.Done()
					defer relNet()
					slots[idx] <- fetchSegment(idx, s)
				}(i, seg, releaseNet)
			}
		}()

		defer func() {
			cancelFetch()
			workerWG.Wait()
			for _, ch := range slots {
				select {
				case res := <-ch:
					if res.release != nil {
						res.release()
					}
					if res.path != "" {
						_ = os.Remove(res.path)
					}
				default:
				}
			}
		}()

		for i := range totalSegs {
			var res hlsSegmentResult
			select {
			case res = <-slots[i]:
			case <-fetchCtx.Done():
				_ = pw.CloseWithError(fetchCtx.Err())
				return
			}
			<-lookahead
			if werr := writeSegment(res); werr != nil {
				_ = pw.CloseWithError(werr)
				return
			}
		}
	}()

	outFile, err := os.Create(dstPath)
	if err != nil {
		cancelFetch()
		_ = pr.Close()
		feederWG.Wait()
		if finishRoute != nil {
			finishRoute(cdnhttp.DownloadResult{}, err)
		}
		return err
	}
	bw := bufio.NewWriterSize(outFile, transferBufferBytes)

	var runErr error
	if len(key) == 0 || encInfo.Scheme == "" {
		_, runErr = io.Copy(bw, pr)
	} else {
		dec, derr := ammp4.NewSampleDecrypterWithIV(encInfo, key, contentIV)
		if derr != nil {
			runErr = derr
		} else {
			keyOf := func(_ int, _ bool) (ammp4.SampleDecrypter, error) {
				return dec, nil
			}
			runErr = ammp4.DecryptStream(ctx, pr, bw, keyOf, ammp4.StreamOptions{})
		}
	}
	cancelFetch()
	_ = pr.Close()
	feederWG.Wait()
	if runErr == nil {
		runErr = bw.Flush()
	}
	closeErr := outFile.Close()
	if runErr == nil {
		runErr = closeErr
	}
	if finishRoute != nil {
		written := downloadedBytes.Load()
		dlRes := cdnhttp.DownloadResult{Written: written, Total: written}
		if ctx.Err() != nil {
			finishRoute(dlRes, context.Canceled)
		} else {
			finishRoute(dlRes, runErr)
		}
	}
	return runErr
}

type spillableSegWriter struct {
	buf     *bytes.Buffer
	limit   int64
	segPath string
	onSpill func(*os.File, *bufio.Writer)
	bw      *bufio.Writer
}

func (w *spillableSegWriter) Write(p []byte) (int, error) {
	if w.bw != nil {
		return w.bw.Write(p)
	}
	if int64(w.buf.Len())+int64(len(p)) <= w.limit {
		return w.buf.Write(p)
	}
	f, err := os.Create(w.segPath)
	if err != nil {
		return 0, err
	}
	bw := bufio.NewWriterSize(f, transferBufferBytes)
	if w.buf.Len() > 0 {
		if _, err := bw.Write(w.buf.Bytes()); err != nil {
			_ = f.Close()
			_ = os.Remove(w.segPath)
			return 0, err
		}
		w.buf.Reset()
	}
	w.bw = bw
	if w.onSpill != nil {
		w.onSpill(f, bw)
	}
	return bw.Write(p)
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

func (d *Downloader) hlsHTTPClient() *http.Client {
	if d != nil && d.http != nil {
		return d.http
	}
	if d != nil && d.drmLive != nil {
		if hc := d.drmLive.HTTPClient(); hc != nil {
			return hc
		}
	}
	return http.DefaultClient
}

func hlsVideoTierLabel(effectiveHeight int) string {
	switch {
	case effectiveHeight >= 2160:
		return "2160p"
	case effectiveHeight >= 1080:
		return "1080p"
	case effectiveHeight >= 720:
		return "720p"
	case effectiveHeight >= 480:
		return "480p"
	default:
		return "sd"
	}
}

func hlsVideoCodecLabel(codecs string) string {
	low := strings.ToLower(strings.TrimSpace(codecs))
	if strings.Contains(low, "hvc") || strings.Contains(low, "hev") || strings.Contains(low, "dvh") {
		return "hevc"
	}
	return "h264"
}

func hlsMusicVideoQualityLabel(v hls.VideoVariant, a hls.MediaRendition) string {
	tier := hlsVideoTierLabel(v.EffectiveHeight())
	var videoParts []string
	videoParts = append(videoParts, tier)
	switch {
	case v.IsDolbyVision():
		videoParts = append(videoParts, "Dolby Vision")
	case v.IsHDR():
		if strings.EqualFold(strings.TrimSpace(v.VideoRange), "HLG") {
			videoParts = append(videoParts, "HLG")
		} else {
			videoParts = append(videoParts, "HDR10")
		}
	}
	label := strings.Join(videoParts, " ")
	audioLow := strings.ToLower(strings.TrimSpace(a.GroupID + " " + a.Name))
	switch {
	case strings.Contains(audioLow, "atmos") || strings.Contains(audioLow, "ec-3") || strings.Contains(audioLow, "ec3"):
		label += " · Atmos"
	case strings.Contains(audioLow, "ac-3") || strings.Contains(audioLow, "ac3"):
		label += " · AC-3"
	}
	return label
}

func (d *Downloader) activeDRMDevices() ([]drm.LoadedDevice, drm.Capabilities) {
	if d == nil || d.drmStore == nil || d.drmLive == nil {
		return nil, drm.Capabilities{}
	}
	devs := d.drmStore.LoadEnabledDevices()
	if len(devs) == 0 {
		return nil, drm.Capabilities{}
	}
	creds := make([]drm.Credential, len(devs))
	for i, dev := range devs {
		creds[i] = dev.Credential
	}
	return devs, drm.ComputeCapabilities(creds)
}

type hlsVideoSource struct {
	master  mvstream.MasterData
	devices []drm.LoadedDevice
	catalog *mvstream.Catalog
}

func (r *trackRun) hlsVideoCandidates(ctx context.Context, set publishStage) (hlsVideoSource, []musicVideoCandidate, error) {
	d := r.d
	devs, caps := d.activeDRMDevices()
	allowFairPlay := d.builtInFairPlayAvailable()
	if !caps.HasEnabled && !allowFairPlay {
		return hlsVideoSource{}, nil, nil
	}
	set(domain.ItemResolving, "Selecting HLS music video stream", nil)
	start := time.Now()
	cat := &mvstream.Catalog{}
	master, ordered, err := d.mvMaster(amcore.WithRegion(ctx, r.target.storefront), r.song.ID, d.cfg.Download, caps, allowFairPlay, cat)
	r.timings.selectStream += time.Since(start)
	if err != nil {
		return hlsVideoSource{}, nil, err
	}
	candidates := make([]musicVideoCandidate, 0, len(ordered))
	for i := range ordered {
		v := &ordered[i]
		candidates = append(candidates, musicVideoCandidate{variant: v, qualityLabel: hlsVideoTierLabel(v.EffectiveHeight())})
	}
	return hlsVideoSource{master: master, devices: devs, catalog: cat}, candidates, nil
}

// tryHLSVariant returns handled on completion, adoption or a terminal error.
// Otherwise the caller continues with the next candidate across both sources.
func (r *trackRun) tryHLSVariant(ctx context.Context, set publishStage, source hlsVideoSource, variant hls.VideoVariant, requestedTier, prevTier string, lastErr error) (handled bool, err error) {
	d, item := r.d, &r.item
	liveCtx := amcore.WithRegion(ctx, r.target.storefront)
	tier := hlsVideoTierLabel(variant.EffectiveHeight())
	outCodec := hlsVideoCodecLabel(variant.Codecs)

	pair, err := d.mvRenditions(liveCtx, r.song.ID, source.master, variant, source.devices, d.cfg.Download.MusicVideoAudio, "", source.catalog, false)
	if err != nil {
		if ctx.Err() != nil || isAccountFatalError(err) {
			return true, err
		}
		return false, err
	}
	videoPL, videoKey, videoIV, usedDev := pair.video, pair.videoKey, pair.videoIV, pair.device
	audioRend, audioPL, audioKey, audioIV := pair.rendition, pair.audio, pair.audioKey, pair.audioIV
	drmLabel := string(usedDev.Credential.Kind)
	if drmLabel == "" && pair.fairPlay {
		drmLabel = "fairplay"
	}
	qualityLabel := hlsMusicVideoQualityLabel(variant, audioRend)
	item.Codec = outCodec
	item.QualityLabel = ""
	item.BitDepth, item.SampleRate, item.Bitrate = 0, 0, variant.Bandwidth
	item.ALACDamage = nil
	item.CodecFallback = nil
	item.Progress.ResetForAttempt()

	pendingFallback := r.videoFallback(ctx, requestedTier, prevTier, tier, lastErr)

	d.setItemQuality(ctx, r.reporter, item, 0, 0, variant.Bandwidth)
	_ = r.reporter.Event(ctx, domain.Event{
		JobID:  r.job.ID,
		ItemID: item.ID,
		Type:   domain.EventCodecSelected,
		Phase:  tier,
		Payload: domain.MarshalEventPayload(*item, map[string]any{
			"codec_id": variant.Codecs, "bitrate": variant.Bandwidth,
			"quality": qualityLabel, "drm": drmLabel,
		}),
	})

	outPath, perr := r.resolveVideoOutputPathWithExt(ctx, outCodec, tier, ".mp4")
	if perr != nil {
		return true, perr
	}
	skipped, cerr := r.claimVideoOutput(ctx, outPath, qualityLabel)
	if cerr != nil {
		r.output.release()
		if ctx.Err() != nil || errors.Is(cerr, db.ErrPathTaken) {
			return true, cerr
		}
		return false, cerr
	}
	if skipped {
		r.output.release()
		return true, nil
	}
	r.startEnrich(ctx)

	replaceOldPath := ""
	if r.target.replace && r.target.fixedPath != "" && filepath.Clean(r.target.fixedPath) != filepath.Clean(outPath) {
		replaceOldPath = r.target.fixedPath
	}

	tmpBase := d.cfg.Download.TempDir
	if strings.TrimSpace(tmpBase) == "" {
		tmpBase = filepath.Dir(outPath)
	}
	if err := os.MkdirAll(tmpBase, 0o755); err != nil {
		r.output.release()
		return true, fmt.Errorf("create mv temp root: %w", err)
	}
	tmpDir, err := os.MkdirTemp(tmpBase, "amdl-mv-hls-*")
	if err != nil {
		r.output.release()
		return true, fmt.Errorf("create mv temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	videoDecPath := filepath.Join(tmpDir, "video.mp4")
	audioDecPath := filepath.Join(tmpDir, "audio.mp4")
	stagedMP4 := filepath.Join(tmpDir, "muxed.mp4")
	videoResume := hlsResumeSpec{dir: tmpBase, owner: r.owner, key: outPath + "#hls-video:" + tier}
	audioResume := hlsResumeSpec{dir: tmpBase, owner: r.owner, key: outPath + "#hls-audio:" + audioRend.GroupID}

	// Acquire unified in-flight + download permits under disk-pressure control.
	waitDownload := func() { set(domain.ItemWaitingDownload, "waiting for download slot", nil) }
	pressure := d.diskController()
	releaseInFlight, err := acquirePermitSpan(ctx, d.logger, d.inFlightLimit, "wait_inflight", waitDownload)
	if err != nil {
		r.output.release()
		return true, err
	}
	releaseDL, err := acquirePermitSpan(ctx, d.logger, d.downloadLimit, "wait_download", waitDownload)
	if err != nil {
		pressure.returnPermits(nil, releaseInFlight)
		r.output.release()
		return true, err
	}
	noteTransferStarted(ctx)

	maxAttempts := r.maxAttempts()
	fetchCap := clampAttempts(maxAttempts) - r.fetchRetriesUsed
	if fetchCap < 1 {
		fetchCap = 1
	}
	codecName := strings.ToUpper(outCodec)
	dlStart := time.Now()
	dlBytes, fetchAttempts, streamErr := retryValue(ctx, fetchCap, retryBackoff, func(n int) (int64, error) {
		dlCtx := ctx
		if n == fetchCap {
			_, dlCtx = withFinalAttemptCaps(ctx)
		}
		d.setItemAttempt(ctx, r.reporter, item, "download", n, fetchCap, fmt.Sprintf("Downloading HLS music video %s (%d/%d)", qualityLabel, n, fetchCap))
		set(domain.ItemDownloading, fmt.Sprintf("Downloading HLS music video (%s)", qualityLabel), func(p *domain.ItemProgress) {
			markResolved(p)
			startDownload(p)
		})
		cdnWatch := d.startCDNWatchdog(dlCtx, codecName)
		defer cdnWatch.stop()
		return d.downloadHLSAVPairWithResume(
			dlCtx,
			variant.URI, videoPL, videoKey, videoIV, videoDecPath, videoResume,
			audioRend.URI, audioPL, audioKey, audioIV, audioDecPath, audioResume,
			func(frac float64, doneBytes int64) {
				cdnWatch.noteBytes(doneBytes)
				set(domain.ItemDownloading, fmt.Sprintf("Downloading HLS music video (%s)", qualityLabel), func(p *domain.ItemProgress) {
					p.Download = clampFrac(frac)
					dec := clampFrac(frac * 0.9)
					if dec > p.Decrypt {
						p.Decrypt = dec
					}
					if doneBytes > p.DownloadBytes {
						p.DownloadBytes = doneBytes
					}
				})
			},
		)
	}, func(failure retryFailure) {
		if r.output.held() && outPath != "" {
			r.media.discardOutput(outPath)
		}
		d.setRetryFailure(ctx, r.reporter, item, "download", tier, failure)
		d.emitRetryEvent(ctx, r.reporter, r.job.ID, item, "download", tier, failure)
	})
	r.fetchRetriesUsed += fetchAttempts - 1
	r.timings.download += time.Since(dlStart)
	if streamErr != nil {
		pressure.returnPermits(releaseDL, releaseInFlight)
		r.output.release()
		if ctx.Err() != nil {
			// Preserve single-file checkpoints across pause/restart.
			return true, streamErr
		}
		// Abandoning this variant (or failing fatally): drop its checkpoints.
		videoResume.cleanup()
		audioResume.cleanup()
		d.reportCodecFailed(ctx, r.reporter, r.job, *item, tier, "download", fetchCap, fetchAttempts, streamErr)
		if isAccountFatalError(streamErr) {
			return true, streamErr
		}
		return false, streamErr
	}
	if fetchAttempts > 1 {
		d.emitRecoveredEvent(ctx, r.reporter, r.job.ID, item, "download", tier, fetchAttempts)
	}

	// Transfer download/in-flight permits to disk-pressure post-download tracking.
	estBytes := max(dlBytes, estimatedMediaBytes(r.song.DurationInMillis, variant.Bandwidth))
	var (
		remuxedFn         func()
		suspendNetWait    func() func()
		releaseInFlightFn func()
	)
	if pressure != nil {
		lease := pressure.downloadedTrack(estBytes, releaseDL, releaseInFlight)
		remuxedFn = lease.remuxed
		suspendNetWait = lease.suspendNetWait
		releaseInFlightFn = lease.finished
	} else {
		remuxedFn = releaseInFlight
		releaseDL()
		releaseInFlightFn = func() {}
	}
	defer releaseInFlightFn()
	pauseNetWait := func() func() {
		if suspendNetWait != nil {
			return suspendNetWait()
		}
		return func() {}
	}

	// Enrichment started concurrently before download; await cover now (while
	// pausing disk-pressure accounting for network wait) so MuxInterleavedMP4File
	// reserves exact HeadPadding for in-place WriteTags.
	_, cover, enrichErr := r.awaitEnrichWithPause(ctx, pauseNetWait)
	if enrichErr != nil {
		r.output.release()
		return true, enrichErr
	}

	var subTracks []subtitles.Track
	if d.cfg.Download.MusicVideoEmbedSubtitles || len(d.cfg.Download.MusicVideoSubtitleFiles) > 0 {
		resumePressure := pauseNetWait()
		subTracks = d.extractMVSubtitles(liveCtx, source.master.Playlist, variant, videoDecPath)
		if ctx.Err() == nil {
			resumePressure()
		}
	}

	// Acquire unified decrypt/mux CPU slot before two-pass interleaved muxing.
	releaseDecrypt, err := acquirePermitSpan(ctx, d.logger, d.decryptLimit, "wait_decrypt", func() {
		set(domain.ItemWaitingDecrypt, "waiting for decrypt slot", nil)
	})
	if err != nil {
		r.output.release()
		return true, err
	}
	// Keep progress strictly monotonic into remuxing (never reset Decrypt to 0).
	set(domain.ItemRemuxing, fmt.Sprintf("Muxing HLS music video (%s)", qualityLabel), func(p *domain.ItemProgress) {
		p.Download = 1
		if p.Decrypt < 0.9 {
			p.Decrypt = 0.9
		}
	})
	stopMuxWatch := d.watchSlowStage(ctx, d.slowThresholds().Decrypt, domain.WaitDecryptSlow, "decrypt", "muxing HLS music video")
	muxStart := time.Now()
	muxOpts := ammp4.InterleavedMuxOptions{
		MajorBrand:  "mp42",
		HeadPadding: hlsMuxHeadPadding(d.cfg.Download.EmbedCover, len(cover)),
	}
	if d.cfg.Download.MusicVideoEmbedSubtitles && len(subTracks) > 0 {
		muxOpts.Subtitles = toMP4SubtitleInputs(subTracks)
	}
	_, muxErr := ammp4.MuxInterleavedMP4File(ctx, videoDecPath, audioDecPath, stagedMP4, muxOpts)
	stopMuxWatch()
	releaseDecrypt()
	muxDur := time.Since(muxStart)
	r.timings.decrypt += muxDur
	r.timings.decryptWork += muxDur
	if muxErr != nil {
		r.output.release()
		if ctx.Err() != nil {
			return true, muxErr
		}
		videoResume.cleanup()
		audioResume.cleanup()
		return false, fmt.Errorf("mux interleaved mv: %w", muxErr)
	}
	set(domain.ItemRemuxing, "remuxed", func(p *domain.ItemProgress) {
		p.Download = 1
		p.Decrypt = 1
		markRemuxed(p)
	})
	if remuxedFn != nil {
		remuxedFn()
	}

	staged := stagedFile{
		path:       stagedMP4,
		codec:      outCodec,
		quality:    qualityLabel,
		tagCodec:   outCodec,
		tagQuality: qualityLabel,
		isVideo:    true,
	}
	if err := d.finalizeTrackOutput(ctx, r.media, trackOutput{
		job:       r.job,
		item:      item,
		reporter:  r.reporter,
		song:      r.song,
		codec:     outCodec,
		quality:   qualityLabel,
		subtitles: subTracks,
		cover:     cover,
		staged:    staged,
		outPath:   outPath,
		labels:    enhancedOutputLabels,
		timings:   &r.timings,
	}, set); err != nil {
		r.media.discardOutput(outPath)
		r.output.release()
		if ctx.Err() != nil {
			return true, err
		}
		videoResume.cleanup()
		audioResume.cleanup()
		return true, err
	}

	// Single-file checkpoints are no longer needed once output is committed.
	videoResume.cleanup()
	audioResume.cleanup()

	if replaceOldPath != "" && !d.cfg.Simulate.Enabled {
		if r.slot != nil {
			r.replaceOldPath = replaceOldPath
		} else {
			_ = os.Remove(replaceOldPath)
			removeStagedFileParts(replaceOldPath)
		}
	}

	item.CodecFallback = pendingFallback
	item.QualityLabel = qualityLabel
	r.quality = qualityLabel
	r.lastOutPath = outPath
	switch {
	case pendingFallback != nil:
		item.StatusMessage = fmt.Sprintf("Music video completed after fallback to %s (%s)", qualityLabel, strings.ToUpper(outCodec))
	case fetchAttempts > 1:
		item.StatusMessage = fmt.Sprintf("Music video completed (%s, %s; %d attempts)", strings.ToUpper(outCodec), qualityLabel, fetchAttempts)
	default:
		item.StatusMessage = fmt.Sprintf("Music video completed (%s, %s)", strings.ToUpper(outCodec), qualityLabel)
	}
	d.persistTerminal(ctx, r.reporter, item, func() domain.Event {
		return domain.Event{
			JobID:   r.job.ID,
			ItemID:  item.ID,
			Type:    domain.EventItemCompleted,
			Message: item.StatusMessage,
			Payload: domain.MarshalEventPayload(*item, map[string]any{
				"codec": outCodec, "quality": qualityLabel,
				"drm": drmLabel, "download_attempts": fetchAttempts,
				"max_attempts": clampAttempts(maxAttempts),
			}),
		}
	})
	d.recordMVDownload(liveCtx, r.song.ID, usedDev.Credential, variant)
	r.cover = nil
	r.output.release()
	return true, nil
}

// selectMVVideoVariants orders eligible HLS video variants via amcore-hiro-go/hls
// with strict SDR exclusion and HEVC-only 4K enforcement.
func selectMVVideoVariants(variants []hls.VideoVariant, cfg config.DownloadConfig, caps drm.Capabilities) ([]hls.VideoVariant, error) {
	return selectMVVideoVariantsWithFairPlay(variants, cfg, caps, false)
}

func selectMVVideoVariantsWithFairPlay(variants []hls.VideoVariant, cfg config.DownloadConfig, caps drm.Capabilities, allowFairPlay bool) ([]hls.VideoVariant, error) {
	return hls.OrderMVVideoVariants(variants, hls.MVSelectOptions{
		Quality:              cfg.MusicVideoQuality,
		Codec:                hls.VideoCodecPolicy(cfg.MusicVideoCodec),
		DynamicRange:         hls.VideoDynamicRange(cfg.MusicVideoDynamicRange),
		Allow4K:              caps.Can4K,
		AllowFairPlay:        allowFairPlay,
		AllowPlayReadySL2000: caps.HasPlayReady,
		AllowWidevineL3:      caps.HasWidevine,
		AllowPlayReadySL3000: caps.CanPlayReady4K,
		AllowWidevineL1:      caps.CanWidevine4K,
		StrictDynamicRange:   true,
		RequireHEVC4K:        true,
	})
}
