// Command nefertty is the NeferTTY compositor process.
package main

import (
	"fmt"
	"os"

	"github.com/bnema/nefertty/internal/app"
)

func main() {
	if err := app.RunCompositor(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "nefertty: %v\n", err)
		os.Exit(1)
	}
}
