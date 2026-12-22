package config

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestDownloadOverridesApplyMergesOnlySetFields(t *testing.T) {
	t.Parallel()
	base := Default()
	var nilOverrides *DownloadOverrides
	if got := nilOverrides.Apply(base); !reflect.DeepEqual(got, base) {
		t.Fatalf("nil overrides changed config: %+v", got)
	}
	alternative := false
	rate := 48000
	quality := []string{"aac"}
	overrides := &DownloadOverrides{
		QualityPriority:   &quality,
		CodecAlternative:  &alternative,
		ALACMaxSampleRate: &rate,
	}
	got := overrides.Apply(base)

	if !reflect.DeepEqual(got.Download.QualityPriority, []string{"aac"}) {
		t.Fatalf("quality_priority = %v, want [aac]", got.Download.QualityPriority)
	}
	if got.Download.CodecAlternative != false || got.Download.ALACMaxSampleRate != 48000 {
		t.Fatalf("overridden fields not applied: %+v", got.Download)
	}
	// Untouched fields keep the base values.
	if got.Download.ALACMaxBitDepth != base.Download.ALACMaxBitDepth {
		t.Fatalf("unset fields changed: %+v", got.Download)
	}
	// The base config must not be mutated in place.
	if !reflect.DeepEqual(base.Download.QualityPriority, Default().Download.QualityPriority) || base.Download.CodecAlternative != true {
		t.Fatalf("Apply mutated the base config: %+v", base.Download)
	}
}

// Rows stored before the overrides shrank carry keys that are no longer
// fields: the token, the hook selection, directories, path templates, lyrics,
// covers and retry settings. They decode with those keys ignored, the kept
// keys intact, and none of them reaches the effective config.
func TestDownloadOverridesIgnoreRemovedKeysInPersistedJSON(t *testing.T) {
	t.Parallel()
	stored := `{"media_user_token":"old-token","hooks":["notify"],"downloads_dir":"/elsewhere","temp_dir":"/elsewhere/tmp",` +
		`"song_path_format":"{SongName}","save_album_cover":false,"lyrics_extras":[],"max_attempts":99,"check_integrity":false,` +
		`"memory_mode":"high","max_parallel_tracks":64,"force_overwrite":true,"codec_alternative":false}`
	var overrides DownloadOverrides
	if err := json.Unmarshal([]byte(stored), &overrides); err != nil {
		t.Fatalf("decode historical override: %v", err)
	}
	if overrides.CodecAlternative == nil || *overrides.CodecAlternative {
		t.Fatalf("kept field was not decoded: %+v", overrides)
	}
	raw, err := json.Marshal(overrides)
	if err != nil || string(raw) != `{"codec_alternative":false}` {
		t.Fatalf("re-encoded override = %s, %v; want only codec_alternative", raw, err)
	}
	base := Default()
	got, err := overrides.ApplyValidated(base)
	if err != nil {
		t.Fatalf("historical override no longer validates: %v", err)
	}
	want := base
	want.Download.CodecAlternative = false
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("historical override changed more than codec_alternative: %+v", got.Download)
	}
}

func TestDownloadOverridesApplyValidated(t *testing.T) {
	t.Parallel()
	unknown := []string{"flac"}
	if _, err := (&DownloadOverrides{QualityPriority: &unknown}).ApplyValidated(Default()); err == nil || !strings.Contains(err.Error(), "quality_priority") {
		t.Fatalf("unknown codec error = %v, want quality_priority validation error", err)
	}
	empty := []string{}
	if _, err := (&DownloadOverrides{QualityPriority: &empty}).ApplyValidated(Default()); err == nil {
		t.Fatal("an explicitly empty quality_priority was accepted")
	}
	good := []string{"aac", "alac"}
	if _, err := (&DownloadOverrides{QualityPriority: &good}).ApplyValidated(Default()); err != nil {
		t.Fatalf("valid overrides rejected: %v", err)
	}
	legacy := []string{"alac", "aac-lc", "aac"}
	got, err := (&DownloadOverrides{QualityPriority: &legacy}).ApplyValidated(Default())
	if err != nil {
		t.Fatalf("legacy aac-lc override rejected: %v", err)
	}
	if !reflect.DeepEqual(got.Download.QualityPriority, []string{"alac", "aac"}) {
		t.Fatalf("legacy override quality_priority = %v, want [alac aac]", got.Download.QualityPriority)
	}
	flacFmt := LosslessFormatFLAC
	level := 8
	gotFLAC, err := (&DownloadOverrides{LosslessFormat: &flacFmt, FLACCompressionLevel: &level}).ApplyValidated(Default())
	if err != nil {
		t.Fatalf("valid FLAC overrides rejected: %v", err)
	}
	if gotFLAC.Download.LosslessFormat != LosslessFormatFLAC || gotFLAC.Download.FLACCompressionLevel != 8 {
		t.Fatalf("FLAC overrides not applied: %+v", gotFLAC.Download)
	}
	badFmt := "wav"
	if _, err := (&DownloadOverrides{LosslessFormat: &badFmt}).ApplyValidated(Default()); err == nil || !strings.Contains(err.Error(), "lossless_format") {
		t.Fatalf("invalid lossless_format error = %v, want lossless_format error", err)
	}
	badLevel := 9
	if _, err := (&DownloadOverrides{FLACCompressionLevel: &badLevel}).ApplyValidated(Default()); err == nil || !strings.Contains(err.Error(), "flac_compression_level") {
		t.Fatalf("invalid flac_compression_level error = %v, want flac_compression_level error", err)
	}
	embedCC := false
	embedCov := false
	subFiles := []string{"srt", "vtt"}
	gotMV, err := (&DownloadOverrides{
		MusicVideoEmbedSubtitles: &embedCC,
		MusicVideoSubtitleFiles:  &subFiles,
		EmbedCover:               &embedCov,
	}).ApplyValidated(Default())
	if err != nil {
		t.Fatalf("valid MV subtitle/cover overrides rejected: %v", err)
	}
	if gotMV.Download.MusicVideoEmbedSubtitles || gotMV.Download.EmbedCover || !reflect.DeepEqual(gotMV.Download.MusicVideoSubtitleFiles, []string{"srt", "vtt"}) {
		t.Fatalf("MV subtitle/cover overrides not applied: %+v", gotMV.Download)
	}
	badSub := []string{"ass"}
	if _, err := (&DownloadOverrides{MusicVideoSubtitleFiles: &badSub}).ApplyValidated(Default()); err == nil || !strings.Contains(err.Error(), "music_video_subtitle_files") {
		t.Fatalf("invalid music_video_subtitle_files error = %v, want validation error", err)
	}
}

func TestLoadBytesMigratesLegacyAACLC(t *testing.T) {
	t.Parallel()
	raw := []byte("download:\n  quality_priority:\n    - alac\n    - aac-lc\n")
	cfg, err := loadBytes("config.yaml", raw)
	if err != nil {
		t.Fatalf("loadBytes with legacy aac-lc failed: %v", err)
	}
	if !reflect.DeepEqual(cfg.Download.QualityPriority, []string{"alac", "aac"}) {
		t.Fatalf("quality_priority = %v, want [alac aac]", cfg.Download.QualityPriority)
	}
	// Duplicate aac-lc + aac collapses while preserving order.
	rawDup := []byte("download:\n  quality_priority:\n    - aac-lc\n    - alac\n    - aac\n")
	cfgDup, err := loadBytes("config.yaml", rawDup)
	if err != nil {
		t.Fatalf("loadBytes with duplicate aac-lc+aac failed: %v", err)
	}
	if !reflect.DeepEqual(cfgDup.Download.QualityPriority, []string{"aac", "alac"}) {
		t.Fatalf("quality_priority = %v, want [aac alac]", cfgDup.Download.QualityPriority)
	}
}

func TestBackfillClassicAAC(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		in          []string
		want        []string
		wantChanged bool
	}{
		{name: "empty", in: nil, want: nil, wantChanged: false},
		{name: "alac only", in: []string{"alac"}, want: []string{"alac"}, wantChanged: false},
		{name: "alac then he", in: []string{"alac", "he"}, want: []string{"alac", "he"}, wantChanged: false},
		{name: "alac then aac", in: []string{"alac", "aac"}, want: []string{"alac", "aac", "aac-classic"}, wantChanged: true},
		{name: "aac only", in: []string{"aac"}, want: []string{"aac", "aac-classic"}, wantChanged: true},
		{name: "aac in middle", in: []string{"ec3", "alac", "aac", "he"}, want: []string{"ec3", "alac", "aac", "aac-classic", "he"}, wantChanged: true},
		{name: "legacy aac-lc", in: []string{"alac", "aac-lc", "he"}, want: []string{"alac", "aac", "aac-classic", "he"}, wantChanged: true},
		{name: "already has classic after aac", in: []string{"alac", "aac", "aac-classic"}, want: []string{"alac", "aac", "aac-classic"}, wantChanged: false},
		{name: "already has classic before aac", in: []string{"alac", "aac-classic", "aac"}, want: []string{"alac", "aac-classic", "aac"}, wantChanged: false},
		{name: "classic only", in: []string{"alac", "aac-classic"}, want: []string{"alac", "aac-classic"}, wantChanged: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			inCopy := append([]string(nil), tt.in...)
			got, changed := BackfillClassicAAC(tt.in)
			if changed != tt.wantChanged || !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("BackfillClassicAAC(%v) = (%v, %v), want (%v, %v)", tt.in, got, changed, tt.want, tt.wantChanged)
			}
			if !reflect.DeepEqual(tt.in, inCopy) {
				t.Fatalf("BackfillClassicAAC mutated caller slice: got %v, want %v", tt.in, inCopy)
			}
		})
	}
}

func TestOverridesEmptyListSurvivesJSONRoundTrip(t *testing.T) {
	t.Parallel()
	empty := []string{}
	raw, err := json.Marshal(&DownloadOverrides{QualityPriority: &empty})
	if err != nil {
		t.Fatal(err)
	}
	decoded := &DownloadOverrides{}
	if err := json.Unmarshal(raw, decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.QualityPriority == nil || len(*decoded.QualityPriority) != 0 {
		t.Fatalf("empty quality_priority override lost in round trip: %s -> %+v", raw, decoded.QualityPriority)
	}
}

// overrideExclusions are runtime download keys a job deliberately cannot
// override; the reason is in the DownloadOverrides godoc.
var overrideExclusions = map[string]bool{
	"download.progress_event_interval_ms": true,
	// Install settings that Settings changes for every job.
	"download.max_attempts":            true,
	"download.give_up_after_runs":      true,
	"download.downloads_dir":           true,
	"download.overwrite_existing":      true,
	"download.library_path_format":     true,
	"download.playlist_path_format":    true,
	"download.station_path_format":     true,
	"download.music_video_path_format": true,
	"download.disc_folder_format":      true,
	"download.disabled_tags":           true,
	"download.artist_separator":        true,
	"download.temp_dir":                true,
	"download.cover_size":              true,
	"download.cover_format":            true,
	"download.embed_cover_size":        true,
	"download.embed_cover_format":      true,
	"download.save_album_cover":        true,
	"download.save_artist_cover":       true,
	"download.save_playlist_cover":     true,
	"download.motion_cover_files":      true,
	"download.motion_cover_quality":    true,
	"download.embed_lyrics":            true,
	"download.lyrics_files":            true,
	"download.lyrics_timing":           true,
	"download.lyrics_file_timing":      true,
	"download.lyrics_file_extras":      true,
	"download.lyrics_extras":           true,
	"download.check_integrity":         true,
	"download.alac_escape_repair":      true,
	"download.replaygain":              true,
	"download.media_cdn_auto":          true,
	"download.media_cdn_ip":            true,
	"download.radio_duration_seconds":  true,
	// Restart keys, so never runtime; listed to keep the godoc's list whole.
	"download.max_running_jobs":       true,
	"download.max_parallel_downloads": true,
}

// DownloadOverrides mirrors DownloadConfig by hand. A new runtime download key
// must get a same-named override field (plus its Apply branch and the OpenAPI
// schema) or an entry in overrideExclusions, and every override field must
// still name a runtime download key.
func TestDownloadOverridesCoverRuntimeDownloadKeys(t *testing.T) {
	t.Parallel()
	overrideFields := map[string]bool{}
	overrideType := reflect.TypeOf(DownloadOverrides{})
	for i := range overrideType.NumField() {
		name, _, _ := strings.Cut(overrideType.Field(i).Tag.Get("json"), ",")
		overrideFields[name] = true
	}
	known := knownKeys()
	for _, field := range configFields() {
		section, leaf, _ := strings.Cut(field.key, ".")
		if section != "download" || !isRuntime(field.key) {
			continue
		}
		if overrideExclusions[field.key] {
			if overrideFields[leaf] {
				t.Errorf("%s is excluded but DownloadOverrides has a %s field", field.key, leaf)
			}
			continue
		}
		if !overrideFields[leaf] {
			t.Errorf("runtime key %s has no DownloadOverrides field %q and is not in overrideExclusions", field.key, leaf)
		}
	}
	for name := range overrideFields {
		if key := "download." + name; !known[key] || !isRuntime(key) {
			t.Errorf("DownloadOverrides field %q does not name a runtime download key", name)
		}
	}
}
