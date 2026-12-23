package main

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/ini.v1"
)

type General struct {
	Target            string `ini:"target"`
	Targets           []string
	Categorize        string `ini:"categorize"`
	Success_wait_time int    `ini:"success_wait_time"`
	Error_wait_time   int    `ini:"error_wait_time"`
	Debug             bool   `ini:"debug"`
}

type Execute struct {
	Passtofile      bool   `ini:"passtofile"`
	Passtoclipboard bool   `ini:"passtoclipboard"`
	Nzbsavepath     string `ini:"nzbsavepath"`
	Category_folder bool   `ini:"category_folder"`
	Dontexecute     bool   `ini:"dontexecute"`
	SaveAsZip       bool   `ini:"save_as_zip"`
	CleanUpEnable   bool   `ini:"clean_up_enable"`
	CleanUpMaxAge   int    `ini:"clean_up_max_age"`
}

type SABnzbd struct {
	Host              string `ini:"host"`
	Port              int    `ini:"port"`
	Ssl               bool   `ini:"ssl"`
	SkipCheck         bool   `ini:"skip_check"`
	Nzbkey            string `ini:"nzbkey"`
	BasicauthUsername string `ini:"basicauth_username"`
	BasicauthPassword string `ini:"basicauth_password"`
	Basepath          string `ini:"basepath"`
	Category          string `ini:"category"`
	Addpaused         bool   `ini:"addpaused"`
	Compression       string `ini:"compression"`
	Timeout           int    `ini:"timeout"`
}

type NZBGet struct {
	Host              string `ini:"host"`
	Port              int    `ini:"port"`
	Ssl               bool   `ini:"ssl"`
	SkipCheck         bool   `ini:"skip_check"`
	BasicauthUsername string `ini:"user"`
	BasicauthPassword string `ini:"pass"`
	Basepath          string `ini:"basepath"`
	Category          string `ini:"category"`
	Addpaused         bool   `ini:"addpaused"`
	Timeout           int    `ini:"timeout"`
}

type SynologyDS struct {
	Host              string `ini:"host"`
	Port              int    `ini:"port"`
	Ssl               bool   `ini:"ssl"`
	SkipCheck         bool   `ini:"skip_check"`
	Username          string `ini:"user"`
	Password          string `ini:"pass"`
	BasicauthUsername string
	BasicauthPassword string
	Basepath          string `ini:"basepath"`
	Timeout           int    `ini:"timeout"`
}

type NZBcheck struct {
	SkipFailed                bool    `ini:"skip_failed"`
	MaxMissingSegmentsPercent float64 `ini:"max_missing_segments_percent"`
	MaxMissingFiles           int     `ini:"max_missing_files"`
	BestNZB                   bool    `ini:"best_nzb"`
}

type CategorySettings struct {
	name  string
	regex string
}

type Easynews struct {
	Username          string `ini:"username"`
	Password          string `ini:"password"`
	SubjectSearchOnly bool   `ini:"subject_search_only"`
	OldestResult      bool   `ini:"oldest_result"`
}

type DirectSearch struct {
	Host                       string `ini:"host"`
	Port                       int    `ini:"port"`
	SSL                        bool   `ini:"ssl"`
	Username                   string `ini:"username"`
	Password                   string `ini:"password"`
	Connections                int    `ini:"connections"`
	Hours                      int    `ini:"hours"`
	ForwardHours               int    `ini:"forward_hours"`
	Step                       int    `ini:"step"`
	OverviewTimeout            int    `ini:"overview_timeout"`
	OverviewRetries            int    `ini:"overview_retries"`
	Skip                       bool   `ini:"skip"`
	FirstGroupOnly             bool   `ini:"first_group_only"`
	UseANSICodes               bool   `ini:"use_ansi_codes"`
	ShowCounter                bool   `ini:"show_counter"`
	OneInstanceOnly            bool   `ini:"one_instance_only"`
	BoundariesScannerStep      int    `ini:"boundaries_scanner_step"`
	BoundariesScannerTolerance int    `ini:"boundaries_scanner_tolerance"`
}

type WebUI struct {
	Host     string `ini:"host"`
	Port     int    `ini:"port"`
	Username string `ini:"username"`
	Password string `ini:"password"`
	ApiKey   string `ini:"api_key"`
	History  int    `ini:"history"`
}

// configuration structure
type Configuration struct {
	General       General            `ini:"GENERAL"`
	Execute       Execute            `ini:"EXECUTE"`
	Sabnzbd       SABnzbd            `ini:"SABNZBD"`
	Nzbget        NZBGet             `ini:"NZBGET"`
	Synologyds    SynologyDS         `ini:"SYNOLOGYDLS"`
	Nzbcheck      NZBcheck           `ini:"NZBCheck"`
	Categories    []CategorySettings `ini:"-"` // will hold the categories regex patterns
	Searchengines []string           `ini:"-"` // will hold the search engines
	Easynews      Easynews           `ini:"EASYNEWS"`
	Directsearch  DirectSearch       `ini:"DIRECTSEARCH"`
	Webui         WebUI              `ini:"WEBUI"`
}

// global configuration variable
var (
	conf Configuration
)

// loadConfig loads the configuration file into the global conf variable.
func loadConfig() error {
	c, err := parseConfig(confPath, Log.Warn)
	if err != nil {
		return err
	}
	conf = c

	// check debug parameter
	if !args.Debug {
		args.Debug = conf.General.Debug
	}
	return nil
}

// parseConfig parses and validates a configuration from source (a file path or []byte).
// Non-fatal problems are reported through warn.
func parseConfig(source any, warn func(string, ...any)) (Configuration, error) {

	c := Configuration{
		Directsearch: DirectSearch{
			Connections:                20,
			Hours:                      12,
			ForwardHours:               12,
			Step:                       20000,
			OverviewTimeout:            5,
			OverviewRetries:            3,
			Skip:                       true,
			FirstGroupOnly:             false,
			UseANSICodes:               true,
			ShowCounter:                true,
			OneInstanceOnly:            true, // Default must stay aligned with the generated config's one_instance_only value.
			BoundariesScannerStep:      500,
			BoundariesScannerTolerance: 30,
		},
		Webui: WebUI{
			Host:    "127.0.0.1",
			Port:    7999,
			History: 50,
		},
	}

	iniOption := ini.LoadOptions{
		IgnoreInlineComment: true,
	}
	cfg, err := ini.LoadSources(iniOption, source)
	if err != nil {
		if path, ok := source.(string); ok {
			return c, fmt.Errorf("Unable to load configuration file '%s': %s", path, err.Error())
		}
		return c, fmt.Errorf("Unable to load configuration: %s", err.Error())
	}

	err = cfg.MapTo(&c)
	if err != nil {
		return c, fmt.Errorf("Unable to parse configuration file: %s", err.Error())
	}

	// load categories
	if cfg.HasSection("CATEGORIZER") {
		for _, key := range cfg.Section("CATEGORIZER").Keys() {
			c.Categories = append(c.Categories, struct {
				name  string
				regex string
			}{name: key.Name(), regex: key.Value()})
		}
	}

	// load searchengines
	searchengines := make(map[string]int)
	if cfg.HasSection("SEARCHENGINES") {
		for _, key := range cfg.Section("SEARCHENGINES").Keys() {
			if _, ok := searchEngines[key.Name()]; ok {
				value, err := strconv.Atoi(key.Value())
				if err != nil {
					warn("Unknown value for searchengine '%s' in configuration file: %s", key.Name(), key.Value())
				} else {
					if value != 0 {
						searchengines[key.Name()] = value
					}
				}
			} else {
				if key.Name() == "binsearch_alternative" || key.Name() == "nzbindex_beta" {
					warn("Searchengine '%s' is no longer available", key.Name())
				} else {
					warn("Unknown searchengine '%s' in configuration file", key.Name())
				}
			}
		}
		if len(searchengines) == 0 {
			return c, fmt.Errorf("No searchengine set in configuration file")
		}
		// sort the searchengines
		engines := make([]string, 0, len(searchengines))
		for engine := range searchengines {
			engines = append(engines, engine)
		}
		sort.SliceStable(engines, func(i, j int) bool {
			return searchengines[engines[i]] < searchengines[engines[j]]
		})
		// add the searchengines to the configonfig
		c.Searchengines = engines
	}

	// check target parameter
	for target := range strings.SplitSeq(c.General.Target, ",") {
		target = strings.TrimSpace(target)
		if _, ok := targets[target]; ok {
			c.General.Targets = append(c.General.Targets, target)
		} else {
			warn("Undefined target '%s'", target)
		}
	}
	if len(c.General.Targets) == 0 {
		return c, fmt.Errorf("Configuration error: no valid targets")
	}
	return c, nil
}
