package rabbitmq

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Connect establishes an AMQP connection and, when using amqps://, ensures the
// TLS SNI extension carries the desired host name. The resolved host (after
// applying overrides) is returned alongside the connection so callers can
// report which SNI was used.

func Connect(uri string, sniHost string) (*amqp.Connection, string, error) {
	parsed, err := amqp.ParseURI(uri)
	if err != nil {
		return nil, "", fmt.Errorf("parse uri: %w", err)
	}

	if parsed.Scheme != "amqps" {
		conn, err := amqp.Dial(uri)
		return conn, "", err
	}

	tlsConfig, err := tlsConfigWithServerName(parsed, sniHost)
	if err != nil {
		return nil, "", err
	}

	conn, err := amqp.DialTLS(uri, tlsConfig)
	return conn, tlsConfig.ServerName, err
}

func tlsConfigWithServerName(uri amqp.URI, override string) (*tls.Config, error) {
	config, err := buildTLSConfig(uri)
	if err != nil {
		return nil, err
	}

	if override != "" {
		config.ServerName = override
	}

	if config.ServerName == "" {
		config.ServerName = uri.Host
	}

	return config, nil
}

func buildTLSConfig(uri amqp.URI) (*tls.Config, error) {
	certPool, err := certificatePool(uri)
	if err != nil {
		return nil, err
	}

	if uri.CertFile == "" || uri.KeyFile == "" {
		return &tls.Config{
			RootCAs:    certPool,
			ServerName: uri.ServerName,
		}, nil
	}

	certificate, err := tls.LoadX509KeyPair(uri.CertFile, uri.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load client certificate: %w", err)
	}

	return &tls.Config{
		Certificates: []tls.Certificate{certificate},
		RootCAs:      certPool,
		ServerName:   uri.ServerName,
	}, nil
}

func certificatePool(uri amqp.URI) (*x509.CertPool, error) {
	if uri.CACertFile != "" {
		data, err := os.ReadFile(uri.CACertFile)
		if err != nil {
			return nil, fmt.Errorf("read CA certificate: %w", err)
		}

		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(data)
		return pool, nil
	}

	pool, err := x509.SystemCertPool()
	if err != nil {
		return nil, fmt.Errorf("load system certificates: %w", err)
	}

	return pool, nil
}
