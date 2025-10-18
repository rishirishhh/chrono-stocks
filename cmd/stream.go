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
	"time"

	"github.com/gorilla/websocket"
	"github.com/spf13/cobra"
)

type StockPrice struct {
	Symbol string
	Price  float64
	Volume float64
	Time   int64
}

var (
	symbols string
	token   string
)

var streamCmd = &cobra.Command{
	Use:   "stream",
	Short: "Stream live prices from Finnhub WebSocket API",
	Run: func(cmd *cobra.Command, args []string) {
		runStream()
	},
}

func init() {
	streamCmd.Flags().StringVarP(&symbols, "symbols", "s", "", "Comma-separated list of stock symbols (required)")
	streamCmd.Flags().StringVarP(&token, "token", "t", "", "Finnhub API token (required)")
	streamCmd.MarkFlagRequired("token")
	RootCmd.AddCommand(streamCmd)
}

func runStream() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	symbolList := strings.Split(symbols, ",")
	url := fmt.Sprintf("wss://ws.finnhub.io?token=%s", token)

	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		log.Fatalf("Connection failed: %v", err)
	}
	defer conn.Close()

	fmt.Println("✅ Connected to Finnhub WebSocket")

	for _, s := range symbolList {
		msg, _ := json.Marshal(map[string]any{
			"type":   "subscribe",
			"symbol": strings.TrimSpace(s),
		})
		conn.WriteMessage(websocket.TextMessage, msg)
		fmt.Println("📡 Subscribed to:", s)
	}

	priceCh := make(chan StockPrice, 100)

	for _, s := range symbolList {
		go monitorSymbol(strings.TrimSpace(s), priceCh)
	}

	// Reader goroutine
	go func() {
		for {
			var msg map[string]any
			if err := conn.ReadJSON(&msg); err != nil {
				log.Printf("Read error: %v", err)
				return
			}
			if data, ok := msg["data"].([]any); ok {
				for _, d := range data {
					entry := d.(map[string]any)
					priceCh <- StockPrice{
						Symbol: entry["s"].(string),
						Price:  entry["p"].(float64),
						Volume: entry["v"].(float64),
						Time:   int64(entry["t"].(float64)),
					}
				}
			}
		}
	}()

	// Block until Ctrl+C
	<-ctx.Done()
	fmt.Println("Stopping stream...")
}

func monitorSymbol(symbol string, priceCh <-chan StockPrice) {
	lastUpdate := time.Now()
	timeout := 15 * time.Second
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case price := <-priceCh:
			if price.Symbol == symbol {
				lastUpdate = time.Now()
				fmt.Printf("%s | $%.2f | Vol: %.2f\n", price.Symbol, price.Price, price.Volume)
			}

		case <-ticker.C:
			if time.Since(lastUpdate) > timeout {
				fmt.Printf("No recent data for %s — market may be closed\n", symbol)
			}
		}
	}
}
