// Command mockllm is a tiny OpenAI-compatible server used in tests and demos.
//
// T01 skeleton: only --version works. Real behaviour arrives in later tasks (spec 09 §12).
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/jxdn/gpucloud-api/version"
)

func main() {
	showVersion := flag.Bool("version", false, "print version and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println("mockllm", version.String())
		return
	}

	fmt.Fprintln(os.Stderr, "mockllm: not implemented yet (T01 skeleton). Try --version.")
	os.Exit(1)
}
