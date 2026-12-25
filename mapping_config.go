package main

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-anilist-sync/mapping"
	"google.golang.org/protobuf/types/known/structpb"
)

// mappingConfigKey is the global settings section that holds the mapping
// settings beside the provider's own.
const mappingConfigKey = "provider"

// animapCheckInterval is how often the plugin asks whether animap is due.
// The mapping client checks for a new release once a day and retries a
// failed check with a backoff, so most of these calls do nothing.
const animapCheckInterval = time.Hour

// animapConfigureWait is how long the plugin waits for Silo's settings
// before it checks animap with the defaults. Silo sends them before its
// first call, so this only matters for a host that never does.
const animapConfigureWait = 30 * time.Second

// mappingConfig is the mapping section of the global settings.
type mappingConfig struct {
	animap    bool
	animapURL string
}

// readMappingConfig reads the mapping section, defaulting to animap on with
// its latest release. A malformed or non-HTTP(S) URL falls back to the
// default rather than failing the plugin's start.
func readMappingConfig(entries []*pluginv1.ConfigEntry) mappingConfig {
	config := mappingConfig{animap: true, animapURL: mapping.DefaultAnimapURL}
	for _, entry := range entries {
		if entry.GetKey() != mappingConfigKey {
			continue
		}
		fields := entry.GetValue().GetFields()
		if value, isBool := fields["animap"].GetKind().(*structpb.Value_BoolValue); isBool {
			config.animap = value.BoolValue
		}
		if value := strings.TrimSpace(fields["animap_url"].GetStringValue()); value != "" {
			if parsed, err := url.Parse(value); err == nil && (parsed.Scheme == "https" || parsed.Scheme == "http") && parsed.Host != "" {
				config.animapURL = value
			}
		}
	}
	return config
}

// configureMappings applies the mapping settings Silo sends at start-up,
// starts reading the saved mapping data and starts the daily animap check.
// Silo restarts the plugin when the settings change, so the check starts
// once.
func (s *server) configureMappings(_ context.Context, entries []*pluginv1.ConfigEntry) error {
	config := readMappingConfig(entries)
	animapURL := ""
	if config.animap {
		animapURL = config.animapURL
	}
	s.mappings.ConfigureAnimap(animapURL, pluginStateDir(pluginID))
	s.mappings.LoadSaved()
	// Not under this call's context, which ends with it.
	s.warmOnce.Do(func() { go s.keepAnimapFresh(context.Background()) })
	return nil
}

// startAnimapWithoutConfigure starts the animap check with the default
// settings when Silo has not sent the plugin's settings shortly after start.
func (s *server) startAnimapWithoutConfigure(ctx context.Context) {
	if !sleep(ctx, animapConfigureWait) {
		return
	}
	s.warmOnce.Do(func() { go s.keepAnimapFresh(ctx) })
}

// keepAnimapFresh checks animap at start-up and then hourly; the client
// downloads only when its copy is a day old and the release changed.
func (s *server) keepAnimapFresh(ctx context.Context) {
	for {
		check, cancel := context.WithTimeout(ctx, 5*time.Minute)
		s.mappings.WarmAnimap(check)
		cancel()
		if !sleep(ctx, animapCheckInterval) {
			return
		}
	}
}

// sleep waits for d and reports false when ctx ends first.
func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// pluginStateDir is plugin-state/<plugin> in Silo's plugin cache directory,
// which Silo's Docker image keeps on its plugin volume, or "" when that
// directory cannot be found. Silo no longer always passes
// SILO_PLUGIN_CACHE_DIR, so the directory is otherwise read from this
// binary's path, <cache>/<plugin>/<version>/install-*/plugin.
func pluginStateDir(plugin string) string {
	cache := os.Getenv("SILO_PLUGIN_CACHE_DIR")
	if cache == "" {
		exe, err := os.Executable()
		if err != nil {
			return ""
		}
		cache = installedCacheDir(exe, plugin)
	}
	if cache == "" || !filepath.IsAbs(cache) {
		return ""
	}
	return filepath.Join(filepath.Clean(cache), "plugin-state", plugin)
}

// installedCacheDir returns the cache directory of a binary Silo installed
// at <cache>/<plugin>/<version>/install-*/plugin, or "" for any other path.
func installedCacheDir(exe, plugin string) string {
	install := filepath.Dir(filepath.Clean(exe))
	pluginDir := filepath.Dir(filepath.Dir(install))
	if plugin == "" || filepath.Base(pluginDir) != plugin || !strings.HasPrefix(filepath.Base(install), "install-") {
		return ""
	}
	return filepath.Dir(pluginDir)
}
