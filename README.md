[![Release Workflow](https://github.com/Tensai75/nzb-monkey-go/actions/workflows/build_and_publish.yml/badge.svg?event=release)](https://github.com/Tensai75/nzb-monkey-go/actions/workflows/build_and_publish.yml)
[![Latest Release)](https://img.shields.io/github/v/release/Tensai75/nzb-monkey-go?logo=github)](https://github.com/Tensai75/nzb-monkey-go/releases/latest)

<img src="https://raw.githubusercontent.com/Tensai75/nzb-monkey-go/refs/heads/main/resources/nzb-monkey-go.svg" alt="Logo" width="128"/>

# NZB Monkey Go

A completely rewritten version in Golang of the [NZB Monkey](https://github.com/nzblnk/nzb-monkey), the reference implementation written in Python of how to handle a [NZBLNK](https://nzblnk.github.io/)-URI.
NZB Monkey Go also includes the functionality of the [NZBSearcher](https://github.com/Tensai75/nzbsearcher) so besides in the nzb search engines it can also search directly on the news server and create the NZB file from the article headers.

## Running the Monkey

Running the NZB Monkey Go is virtually identical to running the original NZB Monkey.

Differences are that in the configuration file, 'directsearch' can be enabled as an additional search engine in the section 'SEARCHENGINES' and an additional section 'DIRECTSEARCH' is included, with additional configuration options required for the direct search on the news server to work.

See the [NZB Monkey Go Wiki](https://github.com/Tensai75/nzb-monkey-go/wiki) for further information regarding installation and configuration.

The direct search reads only the compressed subjects of the messages, starts at the date of the NZBLNK and stops as soon as the post is complete. The search engine is based on [nzblnk-turbo](https://github.com/baunauhau/nzblnk-turbo) by baunauhau (MIT license, see `internal/LICENSE`).

Note that directsearch requires the NZBLNK to include the news groups (parameter 'g') and an additional parameter for the date ('d') when the post was uploaded to the Usenet.
Parameter 'd' can be provided either in the format 'DD.MM.YYYY' or as an unix timestamp.

## Web interface

Start the monkey with `--webui` to run it as a small server instead of a one-shot command:

```
nzb-monkey-go --webui                         # listens on http://127.0.0.1:7999
nzb-monkey-go --webui --listen 0.0.0.0:7999   # reachable from other devices
```

The web interface queues any number of NZBLNKs and processes them one after the other, shows the progress and log of the current scan (including the message scan of the direct search), keeps a history of finished jobs, and lets you edit the configuration in the browser (as a form or as the raw file). Configuration changes apply to the next job.

NZBLNKs can be added in the browser or via webhook with `POST /api/queue`:

```
curl -X POST http://127.0.0.1:7999/api/queue \
  -H "Content-Type: application/json" \
  -d '{"nzblnks": ["nzblnk://?t=...&h=..."], "category": "movies"}'
```

The endpoint also accepts form data or query parameters (`nzblnk`, repeatable, and `category`) and plain text with one NZBLNK per line. Other endpoints: `GET /api/status`, `GET|DELETE /api/jobs/{id}` (deleting the running job cancels it), `DELETE /api/history`, `GET|PUT /api/config`.

Settings are in the `[WEBUI]` section of the configuration file (`host`, `port`, `username`, `password`, `api_key`, `history`). Without credentials, the web interface only accepts requests addressed to an IP address or `localhost`. Set a username and password before making it reachable from other devices. The API key can be sent as header `X-Api-Key` or as query parameter `apikey`, for webhook senders that cannot use basic auth. In the web interface, manual category selection is not available and a missing NZB save path is created automatically.

![Monkey-Gif](https://github.com/Tensai75/nzb-monkey-go/raw/main/resources/nzbmonkey-go.gif)

## Windows and Linux binaries

The binaries are available on the [release page](https://github.com/Tensai75/nzb-monkey-go/releases).

For Arch Linux / Manjao user a AUR package is kindly provided by [nzb-tuxxx](https://github.com/nzb-tuxxx): https://aur.archlinux.org/packages/nzb-monkey-go-bin

### macOS Support

Please see the beta app bundle release here: [NZB Monkey Go v0.4.0-beta1 (darwin only)](https://github.com/Tensai75/nzb-monkey-go/releases/tag/v0.4.0-beta1).
Feedback and error reports are welcome!

## Contribution

Feel free to send pull requests.
