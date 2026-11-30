package main

import (
	"log"
	"math/rand"
	"time"

	httpapi "github.com/anthdm/crypto-exchange/internal/gateway/http"
	"github.com/anthdm/crypto-exchange/internal/simulator"
)

func main() {
	go httpapi.StartServer()
	time.Sleep(1 * time.Second)

	c := simulator.NewClient()

	cfg := simulator.Config{
		UserID:         8,
		OrderSize:      10,
		MinSpread:      20,
		MakeInterval:   1 * time.Second,
		SeedOffset:     40,
		ExchangeClient: c,
		PriceOffset:    10,
	}
	maker := simulator.NewMarketMaker(cfg)

	maker.Start()

	time.Sleep(2 * time.Second)
	go marketOrderPlacer(c)

	select {}
}

func marketOrderPlacer(c *simulator.Client) {
	ticker := time.NewTicker(500 * time.Millisecond)

	for {
		randint := rand.Intn(10)
		bid := true
		if randint < 7 {
			bid = false
		}

		order := simulator.PlaceOrderParams{
			UserID: 7,
			Bid:    bid,
			Size:   1,
		}

		_, err := c.PlaceMarketOrder(&order)
		if err != nil {
			log.Printf("market order failed: %v", err)
		}

		<-ticker.C
	}
}
