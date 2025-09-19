package main

import (
	"context"
	"encoding/json"
	"time"

	petname "github.com/dustinkirkland/golang-petname"
	"github.com/google/uuid"
	flag "github.com/jnovack/flag"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/rs/zerolog/log"

	"github.com/parxcasino/go-rabbitmq-test/internal/logging"
	"github.com/parxcasino/go-rabbitmq-test/internal/rabbitmq"
	"github.com/parxcasino/go-rabbitmq-test/internal/signalctx"
)

// message represents the payload that will be published to RabbitMQ.
type message struct {
	UUID      string `json:"uuid"`
	Name      string `json:"name"`
	Timestamp string `json:"timestamp"`
}

var (
	logLevel = flag.String("log-level", "info", "log level")
	uri      = flag.String("uri", "amqp://guest:guest@localhost:5672/", "RabbitMQ connection URI")
	sniHost  = flag.String("sni-host", "", "Override TLS SNI host when using amqps://")
	exchange = flag.String("exchange", "test.exchange", "Exchange name")
	mps      = flag.Int("mps", 1, "Messages per second to publish")
)

func main() {
	flag.Parse()
	logging.Configure(*logLevel)

	if *mps <= 0 {
		log.Fatal().Int("mps", *mps).Msg("invalid value for --mps")
	}

	log.Info().Str("uri", *uri).Msg("connecting...")
	conn, resolvedSNI, err := rabbitmq.Connect(*uri, *sniHost)
	if err != nil {
		log.Fatal().Err(err).Str("sniHost", resolvedSNI).Msg("failed to connect to RabbitMQ")
	}
	defer conn.Close()
	log.Info().Str("sniHost", resolvedSNI).Msg("connected")

	ch, err := conn.Channel()
	if err != nil {
		log.Fatal().Err(err).Msg("failed to open channel")
	}
	defer ch.Close()

	if err := ch.ExchangeDeclare(
		*exchange,
		"direct",
		true,  // durable
		false, // auto-delete
		false, // internal
		false, // no-wait
		nil,
	); err != nil {
		log.Fatal().Err(err).Msg("failed to declare exchange")
	}

	ctx, cancel := signalctx.WithSignals()
	defer cancel()

	interval := time.Second / time.Duration(*mps)
	if interval <= 0 {
		interval = time.Nanosecond
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	log.Info().Str("exchange", *exchange).Int("mps", *mps).Msg("Publishing messages")
	for {
		select {
		case <-ctx.Done():
			log.Info().Msg("Shutting down publisher")
			return
		case t := <-ticker.C:
			msg := message{
				UUID:      uuid.NewString(),
				Name:      petname.Generate(2, "-"),
				Timestamp: t.UTC().Format(time.RFC3339),
			}

			payload, err := json.Marshal(msg)
			if err != nil {
				log.Error().Err(err).Msg("failed to marshal message")
				continue
			}

			publishCtx, publishCancel := context.WithTimeout(ctx, 5*time.Second)
			if err := ch.PublishWithContext(
				publishCtx,
				*exchange,
				"",
				false,
				false,
				amqp.Publishing{
					ContentType:  "application/json",
					Body:         payload,
					DeliveryMode: amqp.Persistent,
					Timestamp:    t,
				},
			); err != nil {
				log.Error().Err(err).Msg("failed to publish message")
			}
			publishCancel()
		}
	}
}
