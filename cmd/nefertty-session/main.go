// Command nefertty-session owns canonical session state and PTY lifecycles.
package main

import (
	"fmt"
	"os"

	"github.com/bnema/nefertty/internal/app"
)

func main() {
	if err := app.RunSession(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "nefertty-session: %v\n", err)
		os.Exit(1)
	}
}
