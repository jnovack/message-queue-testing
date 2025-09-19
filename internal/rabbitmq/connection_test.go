package rabbitmq

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestTLSConfigWithSNIOverride(t *testing.T) {
	config, err := tlsConfigWithServerName(amqp.URI{Scheme: "amqps", Host: "broker.internal"}, "proxy.example.com")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if config.ServerName != "proxy.example.com" {
		t.Fatalf("expected override to win, got %q", config.ServerName)
	}
}

func TestTLSConfigWithDefaultHost(t *testing.T) {
	config, err := tlsConfigWithServerName(amqp.URI{Scheme: "amqps", Host: "broker.internal"}, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if config.ServerName != "broker.internal" {
		t.Fatalf("expected URI host, got %q", config.ServerName)
	}
}

func TestTLSConfigWithServerNameFromURI(t *testing.T) {
	config, err := tlsConfigWithServerName(amqp.URI{Scheme: "amqps", Host: "broker.internal", ServerName: "from-uri"}, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if config.ServerName != "from-uri" {
		t.Fatalf("expected URI server name, got %q", config.ServerName)
	}
}

func TestParseURIHostExtraction(t *testing.T) {
	uri, err := amqp.ParseURI("amqps://guest:guest@rabbit.oz.local:5671/")
	if err != nil {
		t.Fatalf("parse URI: %v", err)
	}

	if uri.Host != "rabbit.oz.local" {
		t.Fatalf("expected host without port, got %q", uri.Host)
	}
}
