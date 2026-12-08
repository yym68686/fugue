//go:build !linux

package main

import (
	"fmt"
	"os"
)

func main() {
	fmt.Fprintln(os.Stderr, "fugue-fs-helper requires Linux openat2 support")
	os.Exit(1)
}
