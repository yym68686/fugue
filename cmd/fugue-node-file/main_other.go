//go:build !linux

package main

import "log"

func main() {
	log.Fatal("fugue-node-file requires Linux CSI mount verification")
}
