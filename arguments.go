package main

import (
	"bufio"
	"bytes"
	"fmt"
	"html"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	parser "github.com/alexflint/go-arg"
)

// arguments structure
type Args struct {
	Nzblnk      string   `arg:"positional" help:"a qualified NZBLNK URI (nzblnk://?h=...)"`
	Header      string   `arg:"-s,--subject" help:"the header/subject to search for"`
	Title       string   `arg:"-t,--title" help:"the title/tag for the NZB file"`
	Password    string   `arg:"-p,--password" help:"the password to extract the download"`
	Groups      []string `arg:"-g,--group" help:"the group(s) to search in (several groups seperated with space)"`
	Date        string   `arg:"-d,--date" help:"the date the upload was posted to Usenet (either in the format DD.MM.YYYY or as a Unix timestamp)"`
	Category    string   `arg:"-c,--category" help:"the category to use for the target (if supportet by the target)"`
	UnixDate    int64    `arg:"-"` // will hold the parsed Unix timestamp
	IsTimestamp bool     `arg:"-"` // will indicate if exact timestamp was passed as date
	Config      string   `arg:"--config" help:"path to the config file"`
	Debug       bool     `arg:"--debug" help:"logs output to log file"`
	Register    bool     `arg:"--register" help:"register the NZBLNK protocol"`
	WebUI       bool     `arg:"--webui" help:"start the web interface (webhook queue, progress and configuration)"`
	Listen      string   `arg:"--listen" help:"address for the web interface, e.g. 127.0.0.1:7999 (overrides the [WEBUI] settings)"`
}

// version information
func (Args) Version() string {
	return " "
}

// additional description
func (Args) Epilogue() string {
	return "   Parameters that are passed as arguments have precedence over the parameters of the NZBLNK.\n\n   For more information visit github.com/Tensai75/nzb-monkey-go\n"
}

// global arguments variable
var args struct {
	Args
}

// parser variable
var argParser *parser.Parser

func parseArguments() {

	parserConfig := parser.Config{
		IgnoreEnv: true,
	}

	// parse flags
	argParser, _ = parser.NewParser(parserConfig, &args)
	if err := parser.Parse(&args); err != nil {
		if err.Error() == "help requested by user" {
			writeHelp(argParser)
			fmt.Println(args.Epilogue())
			exit(0)
		} else if err.Error() == "version requested by user" {
			fmt.Println(args.Version())
			exit(0)
		}
		writeUsage(argParser)
		Log.Error(err.Error())
		exit(1)
	}

}

func checkArguments() {

	if args.Register {
		fmt.Println()
		Log.Info("Registering the 'nzblnk' URL protocol ...")
		registerProtocol()
		exit(0)
	}

	// the web interface receives its NZBLNKs from the queue
	if args.WebUI {
		return
	}

	if args.Header == "" && args.Nzblnk == "" {
		writeUsage(argParser)
		Log.Error("You must provide either --subject or a NZBLNK URI")
		exit(1)
	}

	if err := prepareArgs(&args.Args); err != nil {
		writeUsage(argParser)
		Log.Error(err.Error())
		exit(1)
	}

}

// prepareArgs parses the NZBLNK (if provided) and the date of a and fills in the derived values.
// Values already set in a have precedence over the parameters of the NZBLNK.
func prepareArgs(a *Args) error {

	// parse nzblink if provided
	isNzblnk := false
	if a.Nzblnk != "" {
		if nzblnk, err := url.Parse(a.Nzblnk); err == nil {
			if query, err := url.ParseQuery(nzblnk.RawQuery); err == nil {
				if h := query.Get("h"); h != "" && a.Header == "" {
					a.Header = strings.TrimSpace(h)
				} else {
					return fmt.Errorf("Invalid NZBLNK URI: missing 'h' parameter")
				}
				if t := query.Get("t"); t != "" && a.Title == "" {
					a.Title = strings.TrimSpace(t)
				}
				if p := query.Get("p"); p != "" && a.Password == "" {
					a.Password = strings.TrimSpace(p)
				}
				if query.Get("g") != "" && a.Groups == nil {
					for _, group := range query["g"] {
						if strings.Contains(group, ",") || strings.Contains(group, ";") || strings.Contains(group, " ") {
							divider := regexp.MustCompile(` *[,; ] *`)
							for _, splitGroup := range divider.Split(group, -1) {
								a.Groups = append(a.Groups, strings.TrimSpace(splitGroup))
							}
						} else {
							a.Groups = append(a.Groups, strings.TrimSpace(group))
						}
					}
				}
				if d := query.Get("d"); d != "" && a.Date == "" {
					isNzblnk = true
					a.Date = strings.TrimSpace(d)
				}
			}
		}
	}

	// date argument needs to be parsed because it can have two formats
	if a.Date != "" {
		dateRegexDate := regexp.MustCompile(`^[0-3]\d\.[0-1]\d\.(?:19|20)\d\d$`)
		dateRegexTimestamp := regexp.MustCompile(`^[1-9]\d{9}$`)
		var parseError error
		if match := dateRegexDate.FindStringIndex(a.Date); match != nil {
			var date time.Time
			zone, _ := time.Now().Zone()
			if date, parseError = time.Parse("02.01.2006 MST", fmt.Sprintf("%s %s", a.Date, zone)); parseError == nil {
				a.UnixDate = date.Unix()
			}
		} else if match := dateRegexTimestamp.FindStringIndex(a.Date); match != nil {
			a.UnixDate, parseError = strconv.ParseInt(a.Date, 10, 64)
			a.IsTimestamp = true
		} else {
			parseError = fmt.Errorf("ERROR")
		}
		if parseError != nil || a.UnixDate == 0 {
			if isNzblnk {
				Log.Warn("Invalid NZBLNK URI: invalid input for parameter 'd'")
			} else {
				return fmt.Errorf("Invalid input for --date")
			}
		}
	}

	// set title to header if empty
	if a.Title == "" {
		a.Title = a.Header
	}

	// replace a.b. in groups
	for i, group := range a.Groups {
		a.Groups[i] = strings.Replace(group, "a.b.", "alt.binaries.", 1)
	}

	// unescape title
	a.Title = html.UnescapeString(a.Title)

	return nil
}

func writeUsage(parser *parser.Parser) {
	var buf bytes.Buffer
	parser.WriteUsage(&buf)
	scanner := bufio.NewScanner(&buf)
	for scanner.Scan() {
		fmt.Println("   " + scanner.Text())
	}

}

func writeHelp(parser *parser.Parser) {
	var buf bytes.Buffer
	parser.WriteHelp(&buf)
	scanner := bufio.NewScanner(&buf)
	for scanner.Scan() {
		fmt.Println("   " + scanner.Text())
	}

}
