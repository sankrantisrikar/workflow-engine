// Package web holds the page.
package web

import "embed"

// Files contains the page. It needs no build step.
//
//go:embed index.html style.css app.js graph.js
var Files embed.FS
