package main

import (
	"log"

	"github.com/rishirishhh/chrono-stocks/cmd"
)

func main() {
	if err := cmd.RootCmd.Execute(); err != nil {
		log.Fatal(err)
	}
}
