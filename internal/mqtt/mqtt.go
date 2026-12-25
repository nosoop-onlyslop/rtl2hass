package mqtt

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/nosoop-onlyslop/rtl2hass/internal/app"
	"github.com/nosoop-onlyslop/rtl2hass/internal/config"
)

type eventMsg struct {
	topic   string
	payload []byte
}

type Client struct {
	cfg   config.Config
	app   *app.App
	log   *slog.Logger
	mu    sync.RWMutex
	paho  paho.Client
	conn  atomic.Bool
	queue chan eventMsg
}

func New(cfg config.Config, a *app.App, log *slog.Logger) *Client {
	if log == nil {
		log = slog.Default()
	}
	return &Client{
		cfg:   cfg,
		app:   a,
		log:   log,
		queue: make(chan eventMsg, 512),
	}
}

// Publish implements app.Publisher.
func (c *Client) Publish(topic string, payload []byte, retain bool) error {
	if !c.conn.Load() {
		return errors.New("mqtt not connected")
	}
	c.mu.RLock()
	cl := c.paho
	c.mu.RUnlock()
	if cl == nil {
		return errors.New("mqtt client not initialized")
	}
	tok := cl.Publish(topic, byte(c.cfg.MQTT.QoS), retain, payload)
	if !tok.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("publish timeout for %s", topic)
	}
	return tok.Error()
}

func (c *Client) setPaho(cl paho.Client) {
	c.mu.Lock()
	c.paho = cl
	c.mu.Unlock()
}

func (c *Client) tlsConfig() (*tls.Config, error) {
	tlsCfg := &tls.Config{
		InsecureSkipVerify: c.cfg.MQTT.TLSInsecure, //nolint:gosec // explicit user configuration
		MinVersion:         tls.VersionTLS12,
	}
	if c.cfg.MQTT.CACert != "" {
		pem, err := os.ReadFile(c.cfg.MQTT.CACert)
		if err != nil {
			return nil, fmt.Errorf("read mqtt ca_cert: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("mqtt ca_cert contains no valid certificates")
		}
		tlsCfg.RootCAs = pool
	}
	if c.cfg.MQTT.Cert != "" || c.cfg.MQTT.Key != "" {
		if c.cfg.MQTT.Cert == "" || c.cfg.MQTT.Key == "" {
			return nil, errors.New("mqtt cert and key must be set together")
		}
		cert, err := tls.LoadX509KeyPair(c.cfg.MQTT.Cert, c.cfg.MQTT.Key)
		if err != nil {
			return nil, fmt.Errorf("load mqtt client certificate: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

func (c *Client) buildOptions() (*paho.ClientOptions, error) {
	opts := paho.NewClientOptions()
	scheme := "tcp"
	if c.cfg.MQTT.TLS {
		scheme = "ssl"
		tlsCfg, err := c.tlsConfig()
		if err != nil {
			return nil, err
		}
		opts.SetTLSConfig(tlsCfg)
	}
	opts.AddBroker(fmt.Sprintf("%s://%s:%d", scheme, c.cfg.MQTT.Host, c.cfg.MQTT.Port))
	opts.SetClientID(c.cfg.MQTT.ClientID)
	if c.cfg.MQTT.Username != "" {
		opts.SetUsername(c.cfg.MQTT.Username)
		opts.SetPassword(c.cfg.MQTT.Password)
	}
	opts.SetAutoReconnect(true)
	opts.SetConnectRetry(false)
	opts.SetMaxReconnectInterval(30 * time.Second)
	opts.SetKeepAlive(30 * time.Second)
	opts.SetPingTimeout(10 * time.Second)
	opts.SetOrderMatters(true)
	opts.SetCleanSession(true)
	if c.cfg.HA.Availability {
		opts.SetWill(c.app.AvailabilityTopic(), "offline", byte(c.cfg.MQTT.QoS), true)
	}
	opts.SetOnConnectHandler(func(cl paho.Client) {
		c.conn.Store(true)
		c.app.SetMQTTConnected(true)
		c.log.Info("mqtt connected", "broker", fmt.Sprintf("%s:%d", c.cfg.MQTT.Host, c.cfg.MQTT.Port))
		go c.onConnected(cl)
	})
	opts.SetConnectionLostHandler(func(_ paho.Client, err error) {
		c.conn.Store(false)
		c.app.SetMQTTConnected(false)
		c.log.Warn("mqtt connection lost", "err", err)
	})
	return opts, nil
}

func (c *Client) onConnected(cl paho.Client) {
	tok := cl.Subscribe(c.cfg.MQTT.RTL433Topic, byte(c.cfg.MQTT.QoS), func(_ paho.Client, msg paho.Message) {
		ev := eventMsg{
			topic:   msg.Topic(),
			payload: append([]byte(nil), msg.Payload()...),
		}
		select {
		case c.queue <- ev:
		default:
			c.log.Warn("event queue full; dropping mqtt message", "topic", msg.Topic())
		}
	})
	if !tok.WaitTimeout(10 * time.Second) {
		c.log.Warn("mqtt subscribe timed out", "topic", c.cfg.MQTT.RTL433Topic)
		return
	}
	if err := tok.Error(); err != nil {
		c.log.Error("mqtt subscribe failed", "topic", c.cfg.MQTT.RTL433Topic, "err", err)
		return
	}
	c.log.Info("subscribed to rtl_433 events", "topic", c.cfg.MQTT.RTL433Topic)
	c.app.PublishAvailability(true)
	c.app.ReconcileAll()
}

func (c *Client) runWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-c.queue:
			c.app.HandleEvent(ev.topic, ev.payload)
		}
	}
}

// Run connects to MQTT and processes rtl_433 events until ctx is cancelled.
// It retries the initial connection so the daemon can start alongside the
// broker or web UI even when the broker is temporarily unavailable.
func (c *Client) Run(ctx context.Context) error {
	opts, err := c.buildOptions()
	if err != nil {
		return err
	}
	go c.runWorker(ctx)

	backoff := 2 * time.Second
	for {
		if ctx.Err() != nil {
			return nil
		}
		cl := paho.NewClient(opts)
		c.setPaho(cl)
		tok := cl.Connect()
		connected := false
		if tok.WaitTimeout(15 * time.Second) {
			if err := tok.Error(); err == nil {
				connected = true
			} else {
				c.log.Warn("mqtt connect failed", "err", err)
			}
		} else {
			c.log.Warn("mqtt connect timed out")
		}
		if connected {
			break
		}
		c.setPaho(nil)
		cl.Disconnect(0)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}

	<-ctx.Done()

	// Best-effort graceful offline marker; the LWT covers crashes.
	if c.conn.Load() {
		c.app.PublishAvailability(false)
	}
	c.conn.Store(false)
	c.app.SetMQTTConnected(false)
	c.mu.RLock()
	cl := c.paho
	c.mu.RUnlock()
	if cl != nil {
		cl.Disconnect(250)
	}
	return nil
}
