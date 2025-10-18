package cmd

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/gorilla/websocket"
	"github.com/spf13/cobra"
)

type Trade struct {
	Type string `json:"type"`
	Data []struct {
		Symbol string  `json:"s"`
		Price  float64 `json:"p"`
		Volume float64 `json:"v"`
		Time   int64   `json:"t"`
	} `json:"data"`
}

var (
	symbols []string
	token   string
)

// streamCmd defines the CLI command
var streamCmd = &cobra.Command{
	Use:   "stream",
	Short: "Stream live prices from Finnhub WebSocket API",
	Run: func(cmd *cobra.Command, args []string) {
		runStream()
	},
}

func init() {
	// Add flags
	streamCmd.Flags().StringSliceVarP(&symbols, "symbols", "s", nil, "Comma-separated list of stock symbols (required)")
	streamCmd.Flags().StringVarP(&token, "token", "t", "", "Finnhub API token (required)")
	streamCmd.MarkFlagRequired("token")

	// Attach command to root
	RootCmd.AddCommand(streamCmd)
}

func runStream() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	url := fmt.Sprintf("wss://ws.finnhub.io?token=%s", token)
	fmt.Printf(" Connecting to Finnhub WebSocket...\n")

	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		log.Fatalf("Connection failed")
	}

	defer conn.Close()

	// Subscribe to all Symbols
	for _, sym := range symbols {
		sub := fmt.Sprintf(`{"type":"subscribe","symbol":"%s"}`, strings.ToUpper(sym))
		conn.WriteMessage(websocket.TextMessage, []byte(sub))
		fmt.Printf("Subscribed to %s\n", strings.ToUpper(sym))
	}

	fmt.Println("Streaming live prices... (Press Ctrl+C to stop)")

	for {
		select {
		case <-ctx.Done():
			fmt.Println("Stopping stream...")
			return
		default:
			_, message, err := conn.ReadMessage()
			if err != nil {
				log.Printf("Read error: %v", err)
				continue
			}
			var trade Trade
			if err := json.Unmarshal(message, &trade); err != nil {
				continue
			}

			if trade.Type == "trade" {
				for _, d := range trade.Data {
					fmt.Printf(" %s | $%.2f | Vol: %.2f\n", d.Symbol, d.Price, d.Volume)
				}
			}
		}
	}
}
