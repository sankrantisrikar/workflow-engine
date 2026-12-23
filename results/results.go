// Package results holds the committed result files, so that the page and the documents show
// the same numbers.
package results

import "embed"

// Files contains sim.json, mutation.json and bench.json.
//
//go:embed *.json
var Files embed.FS
