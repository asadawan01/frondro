package mcp

import (
	"bytes"
	_ "embed" // the fern mark (spec L2-M4-B09 D4)
	"encoding/base64"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// serverTitle is the name clients display for the server: the product's, lower case (spec L2-M4-B09 D2).
const serverTitle = "frondro"

// markSVG is the brand's fern mark, a byte copy of the design kit's drawing that the private tree keeps equal to
// its source (spec L2-M4-B09 D3).
//
//go:embed frondro-mark.svg
var markSVG []byte

// markIconSrc is markSVG as a base64 data: URI, CR LF folded to LF first so every checkout sends the same bytes (D4).
var markIconSrc = svgDataURI(markSVG)

// svgDataURI returns svg, with CR LF folded to LF, as a data:image/svg+xml;base64 URI.
func svgDataURI(svg []byte) string {
	return "data:image/svg+xml;base64," + base64.StdEncoding.EncodeToString(bytes.ReplaceAll(svg, []byte("\r\n"), []byte("\n")))
}

// serverImplementation is what the server announces: serverInfo on initialize and, under protocol 2026-07-28, the
// go-sdk's _meta stamp on every non-empty result, so its size is bounded (spec L2-M4-B09 D6, T3). A fresh value
// each call: NewServer keeps the pointer.
func serverImplementation() *mcpsdk.Implementation {
	return &mcpsdk.Implementation{Name: serverName, Title: serverTitle, Version: serverVersion,
		Icons: []mcpsdk.Icon{{Source: markIconSrc, MIMEType: "image/svg+xml", Sizes: []string{"any"}}}}
}
