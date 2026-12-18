// The installed manager has a fixed root and no network listener. Local
// requests must carry a machine-bound Fleet signature to change ownership.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"

	"fugue/internal/edgehost"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "fleet" {
		c, err := edgehost.DecodeCommand(os.Stdin)
		if err != nil {
			log.Fatal(err)
		}
		result, err := edgehost.ExecuteCommand(c)
		if err != nil {
			log.Fatal(err)
		}
		if err = json.NewEncoder(os.Stdout).Encode(result); err != nil {
			log.Fatal(err)
		}
		return
	}
	if len(os.Args) == 4 && os.Args[1] == "verify-package" {
		hash, err := edgehost.VerifyPackage(os.Args[2], os.Args[3])
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(hash)
		return
	}
	if len(os.Args) == 5 && os.Args[1] == "configuration" {
		hash, err := edgehost.Configuration(os.Args[2], os.Args[3], os.Args[4])
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(hash)
		return
	}
	if len(os.Args) == 3 {
		v, err := edgehost.Execute(os.Args[1], os.Args[2])
		if err != nil {
			log.Fatal(err)
		}
		if err = json.NewEncoder(os.Stdout).Encode(v); err != nil {
			log.Fatal(err)
		}
		return
	}
	log.Fatal("usage: fugue-edge-host fleet | verify-package DIRECTORY REVISION | configuration DIRECTORY ROLE ENGINE | check-selected|observe|stage|plan|apply|resolve ROLE")
}
