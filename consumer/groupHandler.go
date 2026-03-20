package consumer

import (
	"context"
	"fmt"
	"time"

	"github.com/IBM/sarama"
	"github.com/champ-isaac/kafka/offset"
)

// Message Kafka consumed message
type Message struct {
	Headers        []*Header
	Timestamp      time.Time
	BlockTimestamp time.Time
	Key, Value     []byte
	Topic          string
	Partition      int32
	Offset         int64
}

// Header part of Kafka consumed message
type Header struct {
	Key   []byte
	Value []byte
}

type GroupHandler struct {
	offsetHandler *offset.Handler
	ctx           context.Context
	results       chan<- *Message
	topics        []string
}

func NewGroupHandler(ctx context.Context, offsetHandler *offset.Handler, results chan<- *Message, topics []string) *GroupHandler {
	return &GroupHandler{
		offsetHandler: offsetHandler,
		ctx:           ctx,
		results:       results,
		topics:        topics,
	}
}

func (h *GroupHandler) Setup(sess sarama.ConsumerGroupSession) error {
	for topic, partitions := range sess.Claims() {
		for _, partition := range partitions {
			if ot, errStr := h.offsetHandler.Load(h.ctx, topic, partition); len(errStr) == 0 {
				sess.ResetOffset(topic, partition, ot, "reset")
			}
		}
	}
	return nil
}

func (h *GroupHandler) Cleanup(sess sarama.ConsumerGroupSession) error {
	return nil
}

func (h *GroupHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() { //get message from claim.Message() channel
		headers := make([]*Header, 0)
		for _, header := range msg.Headers {
			headers = append(headers, &Header{
				Key:   header.Key,
				Value: header.Value,
			})
		}
		m := &Message{
			Headers:        headers,
			Timestamp:      msg.Timestamp,
			BlockTimestamp: msg.BlockTimestamp,
			Key:            msg.Key,
			Value:          msg.Value,
			Topic:          msg.Topic,
			Partition:      msg.Partition,
			Offset:         msg.Offset,
		}

		select {
		case <-h.ctx.Done():
			return h.ctx.Err()
		case h.results <- m:
		}
		if err := h.offsetHandler.Commit(h.ctx, msg.Topic, msg.Partition, msg.Offset+1); err != nil {
			return fmt.Errorf("failed to commit offset: %v", err)
		}
	}
	return nil
}
