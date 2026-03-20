package credentials

import (
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"errors"

	"github.com/IBM/sarama"
	"github.com/xdg-go/scram"
)

type SASLMechanism string

const (
	Plain       SASLMechanism = "PLAIN"
	ScramSHA256 SASLMechanism = "SCRAM-SHA-256"
	ScramSHA512 SASLMechanism = "SCRAM-SHA-512"
)

var (
	SHA256 scram.HashGeneratorFcn = sha256.New
	SHA512 scram.HashGeneratorFcn = sha512.New
)

type XDGSCRAMClient struct {
	*scram.Client
	*scram.ClientConversation
	scram.HashGeneratorFcn
}

func (x *XDGSCRAMClient) Begin(userName, password, authzID string) (err error) {
	x.Client, err = x.HashGeneratorFcn.NewClient(userName, password, authzID)
	if err != nil {
		return
	}
	x.ClientConversation = x.Client.NewConversation()
	return
}

func (x *XDGSCRAMClient) Step(challenge string) (response string, err error) {
	response, err = x.ClientConversation.Step(challenge)
	return
}

func (x *XDGSCRAMClient) Done() bool {
	return x.ClientConversation.Done()
}

func configSASLMechanism(mechanism SASLMechanism) (sarama.SASLMechanism, func() sarama.SCRAMClient) {
	switch mechanism {
	case Plain:
		return sarama.SASLTypePlaintext, nil
	case ScramSHA256:
		return sarama.SASLTypeSCRAMSHA256, func() sarama.SCRAMClient {
			return &XDGSCRAMClient{HashGeneratorFcn: SHA256}
		}
	case ScramSHA512:
		return sarama.SASLTypeSCRAMSHA512, func() sarama.SCRAMClient {
			return &XDGSCRAMClient{HashGeneratorFcn: SHA512}
		}
	default:
		return sarama.SASLTypePlaintext, nil
	}
}

func NewSASLConfig(cfg *sarama.Config, saslUsername, saslPassword string, saslMechanism SASLMechanism, sslEnabled bool) error {
	if len(saslUsername) == 0 || len(saslPassword) == 0 {
		return errors.New("must specify username and password")
	}
	cfg.Metadata.Full = true
	cfg.Net.SASL.Enable = true
	cfg.Net.SASL.User = saslUsername
	cfg.Net.SASL.Password = saslPassword
	cfg.Net.SASL.Handshake = true
	cfg.Net.SASL.Mechanism, cfg.Net.SASL.SCRAMClientGeneratorFunc = configSASLMechanism(saslMechanism)

	if sslEnabled {
		cfg.Net.TLS.Enable = true
		cfg.Net.TLS.Config = &tls.Config{
			InsecureSkipVerify: true,
		}
	}
	return nil
}
