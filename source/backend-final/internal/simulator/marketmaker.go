package simulator

import (
	"time"

	"github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/engine"
	"github.com/sirupsen/logrus"
)

type Config struct {
	UserID         int64
	OrderSize      engine.QtyLots
	MinSpread      engine.PriceTicks
	SeedOffset     engine.PriceTicks
	ExchangeClient *Client
	MakeInterval   time.Duration
	PriceOffset    engine.PriceTicks
}

type MarketMaker struct {
	userID         int64
	orderSize      engine.QtyLots
	minSpread      engine.PriceTicks
	seedOffset     engine.PriceTicks
	priceOffset    engine.PriceTicks
	exchangeClient *Client
	makeInterval   time.Duration
}

func NewMarketMaker(cfg Config) *MarketMaker {
	return &MarketMaker{
		userID:         cfg.UserID,
		orderSize:      cfg.OrderSize,
		minSpread:      cfg.MinSpread,
		seedOffset:     cfg.SeedOffset,
		exchangeClient: cfg.ExchangeClient,
		makeInterval:   cfg.MakeInterval,
		priceOffset:    cfg.PriceOffset,
	}
}

func (mm *MarketMaker) Start() {
	logrus.WithFields(logrus.Fields{
		"id":           mm.userID,
		"orderSize":    mm.orderSize,
		"makeInterval": mm.makeInterval,
		"minSpread":    mm.minSpread,
		"priceOffset":  mm.priceOffset,
	}).Info("starting market maker")

	go mm.makerLoop()
}

func (mm *MarketMaker) makerLoop() {
	ticker := time.NewTicker(mm.makeInterval)

	for {
		bestBid, err := mm.exchangeClient.GetBestBid()
		if err != nil {
			logrus.Error(err)
			break
		}

		bestAsk, err := mm.exchangeClient.GetBestAsk()
		if err != nil {
			logrus.Error(err)
			break
		}

		bidPrice, err := ParseOrderPrice(*bestBid)
		if err != nil {
			logrus.Error(err)
			break
		}
		askPrice, err := ParseOrderPrice(*bestAsk)
		if err != nil {
			logrus.Error(err)
			break
		}

		if askPrice == 0 && bidPrice == 0 {
			if err := mm.seedMarket(); err != nil {
				logrus.Error(err)
				break
			}
			continue
		}

		if bidPrice == 0 {
			bidPrice = askPrice - mm.priceOffset*2
		}

		if askPrice == 0 {
			askPrice = bidPrice + mm.priceOffset*2
		}

		spread := askPrice - bidPrice

		if spread <= mm.minSpread {
			continue
		}

		if err := mm.placeOrder(true, bidPrice+mm.priceOffset); err != nil {
			logrus.Error(err)
			break
		}
		if err := mm.placeOrder(false, askPrice-mm.priceOffset); err != nil {
			logrus.Error(err)
			break
		}

		<-ticker.C
	}
}

func (mm *MarketMaker) placeOrder(bid bool, price engine.PriceTicks) error {
	bidOrder := &PlaceOrderParams{
		UserID: mm.userID,
		Size:   mm.orderSize,
		Bid:    bid,
		Price:  price,
	}
	_, err := mm.exchangeClient.PlaceLimitOrder(bidOrder)
	return err
}

func (mm *MarketMaker) seedMarket() error {
	currentPrice := simulateFetchCurrentETHPrice()

	logrus.WithFields(logrus.Fields{
		"currentETHPrice": currentPrice,
		"seedOffset":      mm.seedOffset,
	}).Info("orderbooks empty => seeding market!")

	bidOrder := &PlaceOrderParams{
		UserID: mm.userID,
		Size:   mm.orderSize,
		Bid:    true,
		Price:  currentPrice - mm.seedOffset,
	}
	_, err := mm.exchangeClient.PlaceLimitOrder(bidOrder)
	if err != nil {
		return err
	}

	askOrder := &PlaceOrderParams{
		UserID: mm.userID,
		Size:   mm.orderSize,
		Bid:    false,
		Price:  currentPrice + mm.seedOffset,
	}
	_, err = mm.exchangeClient.PlaceLimitOrder(askOrder)

	return err
}

// this will simulate a call to an other exchange fetching
// the current ETH price so we can offset both for a bid and ask.
func simulateFetchCurrentETHPrice() engine.PriceTicks {
	time.Sleep(80 * time.Millisecond)

	return engine.PriceTicks(100_000_000_000)
}
