package main

import (
	"fmt"
	"regexp"
	"strings"
)

// The web interface edits the configuration file line by line so that comments,
// order and formatting of the file are preserved.

type configKey struct {
	Name    string   `json:"name"`
	Value   string   `json:"value"`
	Help    string   `json:"help,omitempty"`
	Type    string   `json:"type"` // bool, number, password, select or text
	Options []string `json:"options,omitempty"`
}

type configSection struct {
	Name string      `json:"name"`
	Help string      `json:"help,omitempty"`
	Keys []configKey `json:"keys"`
}

var (
	configSectionRegex = regexp.MustCompile(`^\s*\[([^\]]+)\]\s*$`)
	configKeyRegex     = regexp.MustCompile(`^(\s*)([^\s=#;\[][^=]*?)(\s*=\s*)(.*?)\s*$`)
	configNumberRegex  = regexp.MustCompile(`^-?\d+(\.\d+)?$`)

	// keys with a fixed set of values
	configOptions = map[string][]string{
		"GENERAL.categorize":  {"off", "auto", "manual"},
		"SABNZBD.compression": {"none", "zip"},
	}
)

func isConfigComment(line string) bool {
	trimmed := strings.TrimSpace(line)
	return strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, ";")
}

func unquoteConfigValue(value string) (string, bool) {
	if len(value) >= 2 {
		first, last := value[0], value[len(value)-1]
		if first == last && (first == '"' || first == '`') {
			return value[1 : len(value)-1], true
		}
	}
	return value, false
}

// parseConfigForm turns the configuration file into sections and keys for the settings form.
// The comments in front of a key (or section) are used as help text.
func parseConfigForm(raw string) []configSection {
	sections := []configSection{}
	var current *configSection
	var comments []string

	for line := range strings.Lines(raw) {
		line = strings.TrimRight(line, "\r\n")
		switch {
		case strings.TrimSpace(line) == "":
			comments = nil
		case isConfigComment(line):
			text := strings.TrimSpace(line)[1:]
			comments = append(comments, strings.TrimSpace(text))
		case configSectionRegex.MatchString(line):
			name := configSectionRegex.FindStringSubmatch(line)[1]
			sections = append(sections, configSection{Name: name, Help: strings.Join(comments, "\n"), Keys: []configKey{}})
			current = &sections[len(sections)-1]
			comments = nil
		default:
			m := configKeyRegex.FindStringSubmatch(line)
			if m == nil || current == nil {
				comments = nil
				continue
			}
			name := strings.TrimSpace(m[2])
			value, _ := unquoteConfigValue(m[4])
			key := configKey{Name: name, Value: value, Help: strings.Join(comments, "\n")}
			lowerName := strings.ToLower(name)
			switch {
			case configOptions[current.Name+"."+name] != nil:
				key.Type, key.Options = "select", configOptions[current.Name+"."+name]
			case value == "true" || value == "false":
				key.Type = "bool"
			case strings.Contains(lowerName, "pass") || strings.Contains(lowerName, "key"):
				key.Type = "password"
			case configNumberRegex.MatchString(value):
				key.Type = "number"
			default:
				key.Type = "text"
			}
			current.Keys = append(current.Keys, key)
			comments = nil
		}
	}
	return sections
}

// applyConfigValues writes the given values (section -> key -> value) into the raw configuration.
// Only existing keys are changed, everything else is kept as it is.
func applyConfigValues(raw string, values map[string]map[string]string) (string, error) {
	var out strings.Builder
	section := ""
	for line := range strings.Lines(raw) {
		content := strings.TrimRight(line, "\r\n")
		ending := line[len(content):]
		if m := configSectionRegex.FindStringSubmatch(content); m != nil {
			section = m[1]
		} else if !isConfigComment(content) {
			if m := configKeyRegex.FindStringSubmatch(content); m != nil {
				name := strings.TrimSpace(m[2])
				if value, ok := values[section][name]; ok {
					if strings.ContainsAny(value, "\r\n") {
						return "", fmt.Errorf("the value for '%s' in [%s] must not contain line breaks", name, section)
					}
					_, quoted := unquoteConfigValue(m[4])
					hasQuote, hasBacktick := strings.Contains(value, `"`), strings.Contains(value, "`")
					switch {
					case hasQuote && hasBacktick:
						return "", fmt.Errorf("the value for '%s' in [%s] must not contain both \" and `", name, section)
					case hasQuote:
						// the ini parser keeps double quotes around values that contain double quotes
						value = "`" + value + "`"
					case quoted || value == "" || value != strings.TrimSpace(value) || hasBacktick:
						value = `"` + value + `"`
					}
					content = m[1] + m[2] + m[3] + value
				}
			}
		}
		out.WriteString(content + ending)
	}
	return out.String(), nil
}
