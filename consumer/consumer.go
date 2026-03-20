package consumer

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/IBM/sarama"
	"github.com/champ-isaac/kafka/offset"
)

type Consumer struct {
	Group        sarama.ConsumerGroup
	Handler      *offset.Handler
	retryBackoff time.Duration
}

func New(ctx context.Context, groupId string, client sarama.Client) (*Consumer, error) {
	if client == nil {
		return nil, errors.New("client is nil")
	}
	handler, err := offset.NewOffsetManagerFromClient(groupId, client)
	if err != nil {
		return nil, err
	}
	consumer, err := sarama.NewConsumerGroupFromClient(groupId, client)
	if err != nil {
		return nil, err
	}
	return &Consumer{
		Group:        consumer,
		Handler:      handler,
		retryBackoff: client.Config().Consumer.Retry.Backoff,
	}, nil
}

// Close to prevent memory leak make sure call this close function after getting any errors or leaving the application
func (c *Consumer) Close() error {
	var err error
	if c.Handler != nil {
		err = c.Handler.Close()
		if err != nil {
			return fmt.Errorf("failed to close offset handler %v", err)
		}
	}
	if c.Group != nil {
		err = c.Group.Close()
		if err != nil {
			return fmt.Errorf("failed to close consumer group %v", err)
		}
	}
	return nil
}
