package kafka

import (
	"context"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/champ-isaac/kafka/consumer"
	"github.com/champ-isaac/kafka/credentials"
	"github.com/champ-isaac/kafka/producer"
)

type Mode int

const (
	Dual Mode = 1 << iota
	Consumer
	Producer
)

var (
	KClient *Client
	once    sync.Once
	initErr error
)

// Client Kafka client to wrap up low-level consumer and producer libs
type Client struct {
	//low-level objects
	KafkaClient sarama.Client
	Consumer    *consumer.Consumer
	Producer    *producer.Producer

	//properties
	clientId       string
	brokers        []string
	mode           Mode
	initOffset     int64
	maxMsgBytes    int
	maxRetry       int
	sslEnabled     bool
	saslEnabled    bool
	saslMechanism  credentials.SASLMechanism
	saslUsername   string
	saslPassword   string
	timeout        time.Duration
	flushFrequency time.Duration
	retryBackoff   time.Duration
}

type Option func(c *Client)

func WithClientId(clientId string) Option {
	return func(c *Client) {
		c.clientId = clientId
	}
}
func WithBrokers(brokers ...string) Option {
	return func(c *Client) {
		c.brokers = brokers
	}
}
func WithMode(mode Mode) Option {
	return func(c *Client) {
		c.mode = mode
	}
}
func WithInitOffset(initOffset int64) Option {
	return func(c *Client) {
		c.initOffset = initOffset
	}
}
func WithMaxMsgBytes(maxMsgBytes int) Option {
	return func(c *Client) {
		c.maxMsgBytes = maxMsgBytes
	}
}
func WithMaxRetry(maxRetry int) Option {
	return func(c *Client) {
		c.maxRetry = maxRetry
	}
}
func WithSSLEnabled(sslEnabled bool) Option {
	return func(c *Client) {
		c.sslEnabled = sslEnabled
	}
}
func WithSASLEnabled(sslEnabled bool) Option {
	return func(c *Client) {
		c.saslEnabled = sslEnabled
	}
}
func WithSASLMechanism(mechanism credentials.SASLMechanism) Option {
	return func(c *Client) {
		c.saslMechanism = mechanism
	}
}
func WithSASLUsername(username string) Option {
	return func(c *Client) {
		c.saslUsername = username
	}
}
func WithSASLPassword(password string) Option {
	return func(c *Client) {
		c.saslPassword = password
	}
}
func WithTimeout(timeout time.Duration) Option {
	return func(c *Client) {
		c.timeout = timeout
	}
}
func WithFlushFrequency(flushFrequency time.Duration) Option {
	return func(c *Client) {
		c.flushFrequency = flushFrequency
	}
}
func WithRetryBackoff(retryBackoff time.Duration) Option {
	return func(c *Client) {
		c.retryBackoff = retryBackoff
	}
}

func New(ctx context.Context, opts ...Option) (*Client, error) {
	once.Do(func() {
		c := &Client{
			clientId: "default_kafka",
			brokers:  []string{"localhost:9092"},
		}
		for _, opt := range opts {
			opt(c)
		}
		cfg := sarama.NewConfig()
		cfg.Version = sarama.V3_2_3_0
		if c.saslEnabled {
			err := credentials.NewSASLConfig(cfg, c.saslUsername, c.saslPassword, c.saslMechanism, c.sslEnabled)
			initErr = err
			return
		}
		switch c.mode {
		case Consumer:
			c.consumerCfg(cfg)
		case Producer:
			c.producerCfg(cfg)
		case Dual:
			c.consumerCfg(cfg)
			c.producerCfg(cfg)
		default:
			c.consumerCfg(cfg)
		}
		client, err := sarama.NewClient(c.brokers, cfg)
		if err != nil {
			initErr = err
			return
		}
		c.KafkaClient = client
		cr, err := consumer.New(ctx, c.clientId, client)
		if err != nil {
			initErr = err
			return
		}
		c.Consumer = cr

		pr, err := producer.New(ctx, client)
		if err != nil {
			initErr = err
			return
		}
		c.Producer = pr
		KClient = c
	})
	if initErr != nil {
		return nil, initErr
	}
	return KClient, nil
}

// Consume retrieve messages from Kafka via pipeline
func (c *Client) Consume(ctx context.Context, msgChan <-chan any) error {
	return nil
}

// Produce receive messages from input pipeline and put messages to Kafka via output pipeline
func (c *Client) Produce(ctx context.Context, in <-chan any, out chan<- any) error {
	return nil
}

// Close the connection of Client to Kafka will be closed.
// Return if there are any errors; otherwise return nil
func (c *Client) Close() error {
	if c.Consumer != nil {
		if err := c.Consumer.Close(); err != nil {
			return err
		}
	}
	if c.Producer != nil {
		if err := c.Producer.Close(); err != nil {
			return err
		}
	}
	if c.KafkaClient != nil {
		if err := c.KafkaClient.Close(); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) consumerCfg(cfg *sarama.Config) {
	cfg.Consumer.Return.Errors = true
	cfg.Consumer.Fetch.Min = 1
	cfg.Consumer.Fetch.Default = 1024 * 1024
	cfg.Consumer.Fetch.Max = int32(c.maxMsgBytes)
	cfg.Consumer.MaxProcessingTime = 500 * time.Millisecond

	switch c.initOffset {
	case -2:
		cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	case -1:
		cfg.Consumer.Offsets.Initial = sarama.OffsetNewest
		cfg.Consumer.Offsets.AutoCommit.Enable = true
		cfg.Consumer.Offsets.CommitInterval = 1 * time.Second
	default:
		cfg.Consumer.Offsets.Initial = sarama.OffsetOldest
	}
	cfg.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategyRoundRobin(),
	}
	cfg.Net.DialTimeout = c.timeout
}

func (c *Client) producerCfg(cfg *sarama.Config) {
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Compression = sarama.CompressionSnappy
	cfg.Producer.Flush.Frequency = c.flushFrequency
	cfg.Producer.Return.Successes = true
	cfg.Producer.Return.Errors = true
	cfg.Producer.Retry.Max = c.maxRetry
	cfg.Producer.Retry.Backoff = c.retryBackoff
	cfg.Producer.Timeout = c.timeout
	cfg.Producer.Partitioner = sarama.NewManualPartitioner
	cfg.Producer.MaxMessageBytes = c.maxMsgBytes
	cfg.Producer.Retry.Backoff = c.retryBackoff
}
