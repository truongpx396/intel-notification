package main

import (
	"bytes"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

// R-32: an operator can tell what is running, and how much it says.

func TestTheVersionIsTheOneTheBuildWasGivenOrElseTheModules(t *testing.T) {
	t.Parallel()
	built := func(v string) *debug.BuildInfo { return &debug.BuildInfo{Main: debug.Module{Version: v}} }
	for _, tc := range []struct {
		name, linked string
		info         *debug.BuildInfo
		want         string
	}{
		{"given at the link", "v1.2.3", built("v0.0.0-20261224-abcdef"), "v1.2.3"},
		{"from a checkout", "", built("v0.0.0-20261224-abcdef+dirty"), "v0.0.0-20261224-abcdef+dirty"},
		{"a build with no version", "", built(""), "(devel)"},
		{"a build with no information", "", nil, "(devel)"},
	} {
		if got := buildVersion(tc.linked, tc.info); got != tc.want {
			t.Errorf("%s: buildVersion = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestTheLogLevelSaysWhatIsWritten(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, level        string
		debug, info, warns bool
		why                string
	}{
		{name: "unset", level: "", info: true, warns: true},
		{name: "debug", level: "debug", debug: true, info: true, warns: true},
		{name: "warn, however it is written", level: " WARN ", warns: true},
		{name: "not a level", level: "loud", info: true, warns: true,
			why: "the service refuses it, and has to be able to say so"},
	} {
		var out bytes.Buffer
		log := newLogger(&out, env(map[string]string{"NOTIFY_LOG_LEVEL": tc.level}))
		log.Debug("at-debug")
		log.Info("at-info")
		log.Warn("at-warn")
		for msg, want := range map[string]bool{"at-debug": tc.debug, "at-info": tc.info, "at-warn": tc.warns} {
			if got := strings.Contains(out.String(), msg); got != want {
				t.Errorf("%s: %s written = %v, want %v. %s", tc.name, msg, got, want, tc.why)
			}
		}
	}
}

// The first line says what is starting, so that it is there when the start fails.
func TestTheStartupLogNamesTheVersion(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	if code := run(t.Context(), nil, env(nil), newLogger(&out, env(nil))); code != 2 {
		t.Fatalf("run with no configuration = %d, want 2", code)
	}
	first, _, _ := strings.Cut(out.String(), "\n")
	for _, want := range []string{`"msg":"notifyd is starting"`, `"version":"` + version() + `"`, `"go":"` + runtime.Version() + `"`} {
		if !strings.Contains(first, want) {
			t.Errorf("the first log line %s has no %s", first, want)
		}
	}
}
