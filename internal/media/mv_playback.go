package media

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	amcore "github.com/SyngUp/amcore-hiro-go"
	"github.com/SyngUp/amcore-hiro-go/hls"
	"github.com/SyngUp/amcore-hiro-go/subtitles"

	"amdl/internal/config"
	"amdl/internal/drm"
	"amdl/internal/mvstream"
	"amdl/internal/wrapper"
)

func (d *Downloader) liveProvider(ctx context.Context) drm.LiveProvider {
	if live := mvstream.LiveProviderFromContext(ctx); live != nil {
		return live
	}
	if d != nil {
		return d.drmLive
	}
	return nil
}

func (d *Downloader) fetchMVPlaylistText(ctx context.Context, rawURL string) (string, error) {
	if fg := mvstream.HTTPClientFromContext(ctx); fg != nil {
		return downloadText(ctx, fg, rawURL)
	}
	if d != nil && d.routes != nil && !d.cfg.Simulate.Enabled {
		return d.fetchAudioPlaylistText(ctx, rawURL)
	}
	if d != nil {
		return downloadText(ctx, d.hlsHTTPClient(), rawURL, d.requestGate)
	}
	return downloadText(ctx, http.DefaultClient, rawURL)
}

func (d *Downloader) loadMVMaster(ctx context.Context, id string, catalog *mvstream.Catalog) (mvstream.MasterData, error) {
	live := d.liveProvider(ctx)
	if live == nil {
		return mvstream.MasterData{}, wrapper.ErrUnavailable
	}
	if catalog == nil {
		catalog = &mvstream.Catalog{}
	}
	return catalog.Master.Load(ctx, id, func() (mvstream.MasterData, error) {
		vid, err := live.WebPlaybackMusicVideo(ctx, id)
		if err != nil {
			return mvstream.MasterData{}, fmt.Errorf("mv webPlayback %s: %w", id, err)
		}
		body, err := d.fetchMVPlaylistText(ctx, vid.HLSPlaylistURL)
		if err != nil {
			return mvstream.MasterData{}, fmt.Errorf("mv master playlist: %w", err)
		}
		pl, err := hls.ParseMasterPlaylist(body, vid.HLSPlaylistURL)
		if err != nil {
			return mvstream.MasterData{}, fmt.Errorf("parse mv master playlist: %w", err)
		}
		return mvstream.MasterData{
			Playlist:     pl,
			KeyServerURL: vid.KeyServerURL,
			KeyCertURL:   vid.KeyCertURL,
		}, nil
	})
}

func (d *Downloader) mvMaster(ctx context.Context, id string, cfg config.DownloadConfig, caps drm.Capabilities, allowFairPlay bool, catalog *mvstream.Catalog) (mvstream.MasterData, []hls.VideoVariant, error) {
	master, err := d.loadMVMaster(ctx, id, catalog)
	if err != nil {
		return mvstream.MasterData{}, nil, err
	}
	ordered, err := selectMVVideoVariantsWithFairPlay(master.Playlist.Variants, cfg, caps, allowFairPlay)
	return master, ordered, err
}

type mvPair struct {
	video, audio       hls.EncryptedMediaPlaylist
	videoKey, audioKey []byte
	videoIV, audioIV   []byte
	device             drm.LoadedDevice
	fairPlay           bool
	rendition          hls.MediaRendition
}

// mvRenditions is shared with downloads. A failed variant must not leave a
// video key or device selection behind for the next candidate.
func (d *Downloader) mvRenditions(ctx context.Context, id string, master mvstream.MasterData, v hls.VideoVariant, devices []drm.LoadedDevice, audio, audioGroup string, catalog *mvstream.Catalog, refresh bool) (mvPair, error) {
	fetch := func(uri string) (hls.EncryptedMediaPlaylist, error) {
		body, err := d.fetchMVPlaylistText(ctx, uri)
		if err != nil {
			return hls.EncryptedMediaPlaylist{}, err
		}
		return hls.ParseEncryptedMediaPlaylist(body, uri)
	}
	var (
		r  hls.MediaRendition
		ok bool
	)
	if ag := strings.TrimSpace(audioGroup); ag != "" {
		for _, cand := range master.Playlist.AudioRenditions("") {
			if strings.EqualFold(strings.TrimSpace(cand.GroupID), ag) && strings.TrimSpace(cand.URI) != "" {
				r, ok = cand, true
				break
			}
		}
	}
	if !ok {
		r, ok = hls.SelectMVAudioRendition(master.Playlist, v, hls.VideoAudioPolicy(audio))
	}
	if !ok || r.URI == "" {
		return mvPair{}, errors.New("mv master playlist has no audio rendition")
	}
	var p mvPair
	p.rendition = r
	// Only interactive playback overlaps the two small playlist requests.
	// Do not speculate on segments or dispatch extra license requests.
	var audioErr error
	var done chan struct{}
	if catalog != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		done = make(chan struct{})
		go func() {
			defer close(done)
			p.audio, audioErr = catalog.Audio.Load(ctx, r.URI, func() (hls.EncryptedMediaPlaylist, error) { return fetch(r.URI) })
		}()
		defer func() { cancel(); <-done }()
	}
	var err error
	p.video, err = fetch(v.URI)
	if err != nil {
		return mvPair{}, err
	}
	live := d.liveProvider(ctx)
	if live == nil {
		return mvPair{}, wrapper.ErrUnavailable
	}
	fpOpts := amcore.FairPlayMusicVideoKeyOptions{
		KeyServerURL: master.KeyServerURL,
		KeyCertURL:   master.KeyCertURL,
	}
	var videoFPKeyURI string
	if len(p.video.Keys) > 0 {
		keyCache := mvstream.KeyCacheFromContext(ctx)
		compat := compatibleDevicesForVariant(devices, v, p.video)
		// Prefer a compatible device whose key is already warm in the session
		// cache so failover credentials don't pay a failing primary roundtrip on
		// every quality switch.
		if keyCache != nil {
			for _, dev := range compat {
				if ck := contentKeyCacheID(dev, p.video); ck != "" {
					if cached, ok := keyCache.Peek(ck); ok && len(cached.Key) > 0 {
						p.videoKey = cached.Key
						p.device = dev
						break
					}
				}
			}
		}
		if len(p.videoKey) == 0 {
			for _, dev := range compat {
				p.videoKey, err = acquireContentKeyCached(ctx, live, id, p.video, dev, keyCache)
				if err == nil && len(p.videoKey) > 0 {
					p.device = dev
					break
				}
				if ctx.Err() != nil || isAccountFatalError(err) {
					return mvPair{}, err
				}
				if d.drmStore != nil {
					d.drmStore.RecheckAfterRefusal(dev.Credential, err)
				}
			}
		}
		if len(p.videoKey) == 0 {
			if fp, ok := d.fairPlayProviderFor(ctx); ok && v.AllowsDRM(hls.FairPlayKeyFormat, false) {
				if fpKey, hasFP := p.video.KeyFor(hls.FairPlayKeyFormat); hasFP && strings.TrimSpace(fpKey.URI) != "" {
					k, iv, fpErr := acquireFairPlayKey(ctx, fp, id, fpKey.URI, fpOpts, refresh)
					if fpErr == nil {
						p.videoKey, p.videoIV = k, iv
						p.fairPlay = true
						videoFPKeyURI = strings.TrimSpace(fpKey.URI)
						err = nil
					} else {
						if ctx.Err() != nil || isAccountFatalError(fpErr) {
							return mvPair{}, fpErr
						}
						err = fpErr
					}
				}
			}
		}
		if err != nil {
			return mvPair{}, err
		}
		if len(p.videoKey) == 0 {
			return mvPair{}, fmt.Errorf("no compatible DRM credential for %dx%d %s", v.Width, v.Height, v.Codecs)
		}
	}
	if done != nil {
		<-done
	} else {
		p.audio, audioErr = fetch(r.URI)
	}
	if audioErr != nil {
		return mvPair{}, audioErr
	}
	if p.fairPlay && videoFPKeyURI != "" {
		if afp, ok := p.audio.KeyFor(hls.FairPlayKeyFormat); ok && strings.TrimSpace(afp.URI) == videoFPKeyURI {
			p.audioKey, p.audioIV = p.videoKey, p.videoIV
			return p, nil
		}
	}
	p.audioKey, p.audioIV, err = acquireAudioKey(ctx, live, id, p.audio, p.device, devices, fpOpts, p.fairPlay, refresh)
	return p, err
}

// CODECS on the chosen video can refer to a different audio group. Only
// advertise the audio codec from a variant carrying the selected group.
func mvCodecs(master *hls.MasterPlaylist, v hls.VideoVariant, audioGroup string) (video, audio string) {
	for tok := range strings.SplitSeq(v.Codecs, ",") {
		tok = strings.TrimSpace(tok)
		c := hls.VideoVariant{Codecs: tok}
		if c.IsAVC() || c.IsHEVC() {
			video = tok
			break
		}
	}
	for _, candidate := range master.Variants {
		if candidate.Audio != audioGroup {
			continue
		}
		for tok := range strings.SplitSeq(candidate.Codecs, ",") {
			tok = strings.TrimSpace(tok)
			family, _, _ := strings.Cut(tok, ".")
			switch family {
			case "mp4a", "ec-3", "ac-3", "alac", "flac":
				return video, tok
			}
		}
	}
	return video, ""
}

func variantDRMTags(v hls.VideoVariant, caps drm.Capabilities, allowFairPlay bool) []string {
	var tags []string
	if caps.HasPlayReady && (v.EffectiveHeight() <= 1080 || caps.CanPlayReady4K) && v.AllowsDRM(hls.PlayReadyKeyFormat, caps.CanPlayReady4K) {
		tags = append(tags, "PR")
	}
	if caps.HasWidevine && (v.EffectiveHeight() <= 1080 || caps.CanWidevine4K) && v.AllowsDRM(hls.WidevineKeyFormat, caps.CanWidevine4K) {
		tags = append(tags, "WV")
	}
	if allowFairPlay && v.EffectiveHeight() <= 1080 && v.AllowsDRM(hls.FairPlayKeyFormat, false) {
		tags = append(tags, "FP")
	}
	return tags
}

func formatBitrateShort(bps int) string {
	switch {
	case bps >= 1_000_000:
		return fmt.Sprintf("%.1fM", float64(bps)/1_000_000)
	case bps >= 1_000:
		return fmt.Sprintf("%dk", bps/1_000)
	default:
		return ""
	}
}

func formatFPS(fps float64) string {
	if fps <= 0 {
		return ""
	}
	if float64(int(fps+0.5)) == fps || (fps-float64(int(fps)) < 0.05) {
		return fmt.Sprintf("%.0ffps", fps)
	}
	return fmt.Sprintf("%.2ffps", fps)
}

func shortCodecToken(tok string) string {
	family, _, _ := strings.Cut(strings.TrimSpace(tok), ".")
	if family != "" {
		return family
	}
	return strings.TrimSpace(tok)
}

func rawHLSStreamLabel(v hls.VideoVariant, vc, ac string, drmTags []string) string {
	parts := []string{"HLS"}
	if v.Width > 0 && v.Height > 0 {
		parts = append(parts, fmt.Sprintf("%d×%d", v.Width, v.Height))
	} else {
		parts = append(parts, playbackTier(v))
	}
	if c := shortCodecToken(vc); c != "" {
		parts = append(parts, c)
	}
	switch {
	case v.IsDolbyVision():
		parts = append(parts, "DV")
	case strings.TrimSpace(v.VideoRange) != "":
		parts = append(parts, strings.ToUpper(strings.TrimSpace(v.VideoRange)))
	}
	if fps := formatFPS(v.FrameRate); fps != "" {
		parts = append(parts, fps)
	}
	if br := formatBitrateShort(v.Bandwidth); br != "" {
		parts = append(parts, br)
	}
	if a := shortCodecToken(ac); a != "" {
		parts = append(parts, a)
	}
	if hdcp := strings.TrimSpace(v.HDCP); hdcp != "" && !strings.EqualFold(hdcp, "NONE") {
		parts = append(parts, hdcp)
	}
	label := strings.Join(parts, " · ")
	if len(drmTags) > 0 {
		label += " [" + strings.Join(drmTags, "/") + "]"
	}
	return label
}

func rawHLSStreamOptions(master *hls.MasterPlaylist, caps drm.Capabilities, allowFairPlay, avcOnly, aacOnly bool, audioPolicy string) []mvstream.StreamOption {
	if master == nil {
		return nil
	}
	if aacOnly {
		audioPolicy = config.MusicVideoAudioAAC
	}
	type item struct {
		v   hls.VideoVariant
		opt mvstream.StreamOption
	}
	seen := make(map[string]bool)
	items := make([]item, 0, len(master.Variants))
	for _, v := range master.Variants {
		if !v.IsVideo() || strings.TrimSpace(v.URI) == "" || seen[v.URI] {
			continue
		}
		if avcOnly && !v.IsAVC() {
			continue
		}
		drmTags := variantDRMTags(v, caps, allowFairPlay)
		if len(drmTags) == 0 {
			continue
		}
		audioGroup := v.Audio
		if r, ok := hls.SelectMVAudioRendition(master, v, hls.VideoAudioPolicy(audioPolicy)); ok && r.GroupID != "" {
			audioGroup = r.GroupID
		}
		vc, ac := mvCodecs(master, v, audioGroup)
		if aacOnly && ac != "" && !strings.HasPrefix(ac, "mp4a") {
			continue
		}
		seen[v.URI] = true
		vr := strings.TrimSpace(v.VideoRange)
		if v.IsDolbyVision() {
			vr = "DV"
		}
		items = append(items, item{
			v: v,
			opt: mvstream.StreamOption{
				ID:         "hls:" + v.URI,
				Protocol:   "hls",
				Label:      rawHLSStreamLabel(v, vc, ac, drmTags),
				Quality:    playbackTier(v),
				Width:      v.Width,
				Height:     v.Height,
				FrameRate:  v.FrameRate,
				VideoCodec: vc,
				AudioCodec: ac,
				VideoRange: vr,
				Bandwidth:  v.Bandwidth,
				HDCP:       v.HDCP,
				AllowedCPC: v.AllowedCPC,
				DRM:        strings.Join(drmTags, "/"),
			},
		})
	}
	slices.SortStableFunc(items, func(a, b item) int {
		if ah, bh := a.v.EffectiveHeight(), b.v.EffectiveHeight(); ah != bh {
			return bh - ah
		}
		if a.v.Width != b.v.Width {
			return b.v.Width - a.v.Width
		}
		if a.v.Bandwidth != b.v.Bandwidth {
			return b.v.Bandwidth - a.v.Bandwidth
		}
		if a.v.IsHEVC() != b.v.IsHEVC() {
			if a.v.IsHEVC() {
				return -1
			}
			return 1
		}
		return strings.Compare(a.v.URI, b.v.URI)
	})
	out := make([]mvstream.StreamOption, len(items))
	for i, it := range items {
		out[i] = it.opt
	}
	return out
}

func rawHLSAudioOptions(master *hls.MasterPlaylist, aacOnly bool) []mvstream.AudioOption {
	if master == nil {
		return nil
	}
	groupCodec := make(map[string]string)
	for _, v := range master.Variants {
		if v.Audio == "" || groupCodec[v.Audio] != "" {
			continue
		}
		_, ac := mvCodecs(master, v, v.Audio)
		if ac != "" {
			groupCodec[v.Audio] = ac
		}
	}
	type bestRend struct {
		rank    int
		bitrate int
		opt     mvstream.AudioOption
	}
	byFamily := make(map[string]bestRend)
	for _, r := range master.AudioRenditions("") {
		if strings.TrimSpace(r.URI) == "" || strings.TrimSpace(r.GroupID) == "" || r.IsSpatialDownmix() {
			continue
		}
		codec := groupCodec[r.GroupID]
		low := strings.ToLower(codec + " " + r.GroupID + " " + r.Name)
		var family, label, codecShort string
		var rank int
		switch {
		case strings.Contains(low, "ec-3") || strings.Contains(low, "ec+3") || strings.Contains(low, "atmos"):
			if aacOnly {
				continue
			}
			family, label, codecShort, rank = "atmos", "Dolby Atmos", "EC-3", 0
		case strings.Contains(low, "ac-3") || strings.Contains(low, "ac3"):
			if aacOnly {
				continue
			}
			family, label, codecShort, rank = "ac3", "Dolby Digital 5.1", "AC-3", 1
		default:
			family, label, codecShort, rank = "aac", "Stereo AAC", "AAC", 2
		}
		br := r.BitrateHint()
		spec := codecShort
		if br > 0 {
			spec = fmt.Sprintf("%s · %dk", codecShort, br)
		}
		cand := bestRend{
			rank:    rank,
			bitrate: br,
			opt: mvstream.AudioOption{
				GroupID:  r.GroupID,
				Label:    label,
				Spec:     spec,
				Codec:    codec,
				Channels: r.Channels,
				Bitrate:  br,
			},
		}
		if cur, exists := byFamily[family]; !exists || cand.bitrate > cur.bitrate {
			byFamily[family] = cand
		}
	}
	list := make([]bestRend, 0, len(byFamily))
	for _, v := range byFamily {
		list = append(list, v)
	}
	slices.SortStableFunc(list, func(a, b bestRend) int { return a.rank - b.rank })
	out := make([]mvstream.AudioOption, len(list))
	for i, it := range list {
		out[i] = it.opt
	}
	return out
}

// ResolveHLSVideo resolves manifests only. Native and Wasm clients open
// initialization and media segments directly, on demand.
func (d *Downloader) ResolveHLSVideo(ctx context.Context, req mvstream.Request, cfg config.DownloadConfig) (mvstream.Result, error) {
	live := d.liveProvider(ctx)
	var caps drm.Capabilities
	if d != nil && d.drmStore != nil && live != nil && live.HasReadyAccount() {
		caps = d.drmStore.Snapshot().Capabilities
	}
	allowFairPlay := d.builtInFairPlayAvailableFor(ctx)
	if !caps.HasEnabled && !allowFairPlay {
		return mvstream.Result{QualityLimit: cfg.MusicVideoQuality}, ErrNoDRMCredentials
	}
	if req.AACOnly {
		cfg.MusicVideoAudio = config.MusicVideoAudioAAC
	}
	catalog := mvstream.CatalogFromContext(ctx)
	if req.Refresh {
		catalog.Invalidate()
		mvstream.KeyCacheFromContext(ctx).Invalidate()
		if inv, ok := live.(interface {
			InvalidateWebPlaybackMusicVideo(context.Context, string)
		}); ok {
			inv.InvalidateWebPlaybackMusicVideo(ctx, req.VideoID)
		}
	}
	master, err := d.loadMVMaster(ctx, req.VideoID, catalog)
	if err != nil {
		return mvstream.Result{QualityLimit: cfg.MusicVideoQuality}, err
	}
	rawStreams := rawHLSStreamOptions(master.Playlist, caps, allowFairPlay, req.AVCOnly, req.AACOnly, cfg.MusicVideoAudio)
	audioTracks := rawHLSAudioOptions(master.Playlist, req.AACOnly)
	subOpts := rawHLSSubtitleOptions(master.Playlist, "")

	var available []string
	var candidates []hls.VideoVariant
	if wantURI, isExact := strings.CutPrefix(strings.TrimSpace(req.StreamID), "hls:"); isExact {
		for _, s := range rawStreams {
			if s.Quality != "" && !slices.Contains(available, s.Quality) {
				available = append(available, s.Quality)
			}
		}
		for _, v := range master.Playlist.Variants {
			if v.URI == wantURI {
				candidates = append(candidates, v)
				break
			}
		}
	} else {
		ordered, oerr := selectMVVideoVariantsWithFairPlay(master.Playlist.Variants, cfg, caps, allowFairPlay)
		if oerr != nil && (!req.DiscoverOnly || len(rawStreams) == 0) {
			return mvstream.Result{QualityLimit: cfg.MusicVideoQuality, Streams: rawStreams, AudioTracks: audioTracks}, oerr
		}
		seen := make(map[string]bool)
		for _, v := range ordered {
			if req.AVCOnly && !v.IsAVC() {
				continue
			}
			tier := playbackTier(v)
			if !slices.Contains(available, tier) {
				available = append(available, tier)
			}
			// The same video URI is often repeated for several audio groups.
			if !seen[v.URI] && (req.Quality == "best" || req.Quality == tier) {
				candidates = append(candidates, v)
				seen[v.URI] = true
			}
		}
		if len(available) == 0 {
			for _, s := range rawStreams {
				if s.Quality != "" && !slices.Contains(available, s.Quality) {
					available = append(available, s.Quality)
				}
			}
		}
	}
	if req.DiscoverOnly && (len(available) > 0 || len(rawStreams) > 0) {
		return mvstream.Result{Protocol: "hls", Available: available, Streams: rawStreams, AudioTracks: audioTracks, Subtitles: subOpts}, nil
	}
	if len(candidates) == 0 {
		return mvstream.Result{Available: available, Streams: rawStreams, AudioTracks: audioTracks, QualityLimit: cfg.MusicVideoQuality}, hls.ErrNoVariants
	}
	var devs []drm.LoadedDevice
	if d.drmStore != nil {
		devs = d.drmStore.LoadEnabledDevices()
	}
	var lastErr error = hls.ErrNoVariants
	for _, v := range candidates {
		if err := ctx.Err(); err != nil {
			return mvstream.Result{}, err
		}
		p, err := d.mvRenditions(ctx, req.VideoID, master, v, devs, cfg.MusicVideoAudio, req.AudioGroup, catalog, req.Refresh)
		if err != nil {
			if ctx.Err() != nil || isAccountFatalError(err) {
				return mvstream.Result{}, err
			}
			lastErr = err
			continue
		}
		vc, ac := mvCodecs(master.Playlist, v, p.rendition.GroupID)
		if req.AACOnly && !strings.HasPrefix(ac, "mp4a") {
			continue
		}
		video, err := mvstream.NewTrackWithIV(v.URI, vc, p.video, p.videoKey, p.videoIV)
		if err != nil {
			lastErr = err
			continue
		}
		audio, err := mvstream.NewTrackWithIV(p.rendition.URI, ac, p.audio, p.audioKey, p.audioIV)
		if err != nil {
			lastErr = err
			continue
		}
		varSubOpts := rawHLSSubtitleOptions(master.Playlist, v.ClosedCaptions)
		if len(varSubOpts) == 0 {
			varSubOpts = subOpts
		}
		return mvstream.Result{
			Protocol: "hls", Quality: playbackTier(v), StreamID: "hls:" + v.URI, AudioGroup: p.rendition.GroupID, Codec: hlsVideoCodecLabel(vc), QualityLimit: cfg.MusicVideoQuality,
			DurationMS: mvstream.TrackDuration(video).Milliseconds(), Available: available, Streams: rawStreams, AudioTracks: audioTracks, Subtitles: varSubOpts,
			HLS: &mvstream.Plan{Video: video, Audio: audio, Bandwidth: v.Bandwidth},
		}, nil
	}
	return mvstream.Result{Available: available, Streams: rawStreams, AudioTracks: audioTracks, Subtitles: subOpts, QualityLimit: cfg.MusicVideoQuality}, lastErr
}

func rawHLSSubtitleOptions(master *hls.MasterPlaylist, ccGroup string) []mvstream.SubtitleOption {
	if master == nil {
		return nil
	}
	var out []mvstream.SubtitleOption
	seen := make(map[string]bool)
	for _, cc := range master.ClosedCaptionRenditions(ccGroup) {
		id := "cc:" + firstNonEmpty(strings.TrimSpace(cc.InstreamID), "CC1")
		if seen[id] {
			continue
		}
		seen[id] = true
		name := strings.TrimSpace(cc.Name)
		if name == "" {
			name = "Closed Captions"
		}
		out = append(out, mvstream.SubtitleOption{
			ID:       id,
			Language: strings.TrimSpace(cc.Language),
			Name:     name + " (CC)",
			Kind:     subtitles.KindCC,
			Forced:   cc.Forced,
		})
	}
	for _, sub := range master.SubtitleRenditions("") {
		id := "vtt:" + sub.URI
		if seen[id] {
			continue
		}
		seen[id] = true
		name := strings.TrimSpace(sub.Name)
		if name == "" {
			name = strings.ToUpper(strings.TrimSpace(sub.Language))
		}
		if name == "" {
			name = "Subtitles"
		}
		out = append(out, mvstream.SubtitleOption{
			ID:       id,
			Language: strings.TrimSpace(sub.Language),
			Name:     name,
			Kind:     subtitles.KindWebVTT,
			Forced:   sub.Forced,
			URI:      sub.URI,
		})
	}
	return out
}

func playbackTier(v hls.VideoVariant) string {
	return hlsVideoTierLabel(max(480, v.EffectiveHeight()))
}
