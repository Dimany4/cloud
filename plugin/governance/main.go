package main

import (
	"fmt"
	"os"

	"hanzo.ai/cloud/apps/governance"
	_ "hanzo.ai/cloud/internal/driver"
	_ "hanzo.ai/cloud/internal/host"
	"hanzo.ai/cloud/sdk"
)

// Standalone entry for the governance app.
//
// This is the app's own composition root: it links only apps/governance and
// the cloud request tier, never package apps, so the build is this one
// subsystem and not the whole fleet. The light host loads it as a plugin; run
// directly it serves standalone. Its OpenAPI subset comes from
// `governance describe`.
func main() {
	if err := cloud.Listen([]cloud.Plugin{{
		Name:     "governance",
		Price:    cloud.Free,
		Use:      governance.Use,
		Shutdown: governance.Shutdown,
	}}, []string{"governance"}); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
