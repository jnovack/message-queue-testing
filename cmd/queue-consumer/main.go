package main

import (
	"encoding/json"

	flag "github.com/jnovack/flag"
	"github.com/rs/zerolog/log"

	"github.com/parxcasino/go-rabbitmq-test/internal/logging"
	"github.com/parxcasino/go-rabbitmq-test/internal/rabbitmq"
	"github.com/parxcasino/go-rabbitmq-test/internal/signalctx"
)

type message struct {
	UUID      string `json:"uuid"`
	Name      string `json:"name"`
	Timestamp string `json:"timestamp"`
}

var (
	logLevel    = flag.String("log-level", "info", "log level")
	uri         = flag.String("uri", "amqp://guest:guest@localhost:5672/", "RabbitMQ connection URI")
	sniHost     = flag.String("sni-host", "", "Override TLS SNI host when using amqps://")
	queue       = flag.String("queue", "test.queue", "Queue name")
	consumerTag = flag.String("consumer-tag", "queue-consumer", "Consumer tag")
)

func main() {
	flag.Parse()
	logging.Configure(*logLevel)

	log.Info().Str("uri", *uri).Msg("connecting...")
	conn, resolvedSNI, err := rabbitmq.Connect(*uri, *sniHost)
	if err != nil {
		log.Fatal().Err(err).Str("sni_host", resolvedSNI).Msg("failed to connect to RabbitMQ")
	}
	defer conn.Close()
	log.Info().Str("sni_host", resolvedSNI).Msg("connected")

	ch, err := conn.Channel()
	if err != nil {
		log.Fatal().Err(err).Msg("failed to open channel")
	}
	defer ch.Close()

	q, err := ch.QueueDeclare(
		*queue,
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		log.Fatal().Err(err).Msg("failed to declare queue")
	}

	deliveries, err := ch.Consume(
		q.Name,
		*consumerTag,
		true,
		false,
		false,
		false,
		nil,
	)
	if err != nil {
		log.Fatal().Err(err).Msg("failed to start consuming")
	}

	ctx, cancel := signalctx.WithSignals()
	defer cancel()

	log.Info().Str("queue", q.Name).Msg("Consuming from queue")
	for {
		select {
		case <-ctx.Done():
			log.Info().Msg("Shutting down consumer")
			return
		case d, ok := <-deliveries:
			if !ok {
				log.Warn().Msg("Deliveries channel closed")
				return
			}

			if len(d.Body) == 0 {
				log.Warn().Msg("Received empty message body")
				continue
			}

			var msg message
			if err := json.Unmarshal(d.Body, &msg); err != nil {
				log.Error().Err(err).Msg("failed to decode message")
				continue
			}

			log.Info().Str("uuid", msg.UUID).Str("name", msg.Name).Str("timestamp", msg.Timestamp).Msg("Received message")
		}
	}
}
