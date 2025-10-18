package cmd

import (
	"encoding/json"
	"fmt"
	"log"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/spf13/cobra"
)

var (
	symbols string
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
	streamCmd.Flags().StringVarP(&symbols, "symbols", "s", "AAPL,AMZN", "Comma-separated list of symbols to subscribe to")
	streamCmd.Flags().StringVarP(&token, "token", "t", "", "Finnhub API token (required)")
	streamCmd.MarkFlagRequired("token")

	// Attach command to root
	RootCmd.AddCommand(streamCmd)
}

func runStream() {
	symbolList := strings.Split(symbols, ",")
	url := fmt.Sprintf("wss://ws.finnhub.io?token=%s", token)

	// Connect to WebSocket
	w, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		log.Fatalf("Connection failed: %v", err)
	}
	defer w.Close()

	fmt.Println("✅ Connected to Finnhub WebSocket")
	fmt.Println("📡 Subscribing to:", symbolList)

	// Subscribe to symbols
	for _, s := range symbolList {
		msg, _ := json.Marshal(map[string]interface{}{
			"type":   "subscribe",
			"symbol": strings.TrimSpace(s),
		})
		w.WriteMessage(websocket.TextMessage, msg)
	}

	var msg any
	for {
		err := w.ReadJSON(&msg)
		if err != nil {
			log.Fatalf("Read error: %v", err)
		}
		fmt.Println("💬 Message:", msg)
	}
}
