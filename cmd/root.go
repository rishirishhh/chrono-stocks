package cmd

import "github.com/spf13/cobra"

var RootCmd = &cobra.Command{
	Use:   "chrono-stocks",
	Short: "CLI tool for Finnhub real-time WebSocket streaming",
}
