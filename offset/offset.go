package offset

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"

	"github.com/IBM/sarama"
)

type Handler struct {
	mu            sync.Mutex
	client        sarama.Client
	offsetManager sarama.OffsetManager
	partitionPoms map[string]sarama.PartitionOffsetManager
}

func NewOffsetManagerFromClient(groupId string, client sarama.Client) (*Handler, error) {
	if client == nil {
		return nil, errors.New("client is nil")
	}
	if groupId == "" {
		groupId = "default"
	}
	offsetManager, err := sarama.NewOffsetManagerFromClient(groupId, client)
	if err != nil {
		return nil, err
	}
	return &Handler{
		client:        client,
		offsetManager: offsetManager,
		partitionPoms: make(map[string]sarama.PartitionOffsetManager),
	}, nil
}

func (h *Handler) Close() error {
	h.mu.Lock()
	defer h.mu.Unlock()

	for key, pom := range h.partitionPoms {
		if err := pom.Close(); err != nil {
			return fmt.Errorf("failed to close pom: %w", err)
		}
		delete(h.partitionPoms, key)
	}
	if h.offsetManager != nil {
		return h.offsetManager.Close()
	}
	return nil
}

func (h *Handler) getManagerPartition(ctx context.Context, topic string, partition int32) (sarama.PartitionOffsetManager, error) {
	if h.partitionPoms == nil {
		h.partitionPoms = make(map[string]sarama.PartitionOffsetManager)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	key := fmt.Sprintf("%s-%d", topic, partition)
	if pom, ok := h.partitionPoms[key]; ok {
		return pom, nil
	}
	pom, err := h.offsetManager.ManagePartition(topic, partition)
	if err != nil {
		return nil, fmt.Errorf("failed to create manager partition: %w", err)
	}
	h.partitionPoms[key] = pom
	return pom, nil
}

func (h *Handler) ConsumeClaim(ctx context.Context, sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim, processMsg func(msg *sarama.ConsumerMessage) error) error {
	for msg := range claim.Messages() {
		log.Printf("[offset]processing message: %s[%v:%v] %s-%s", msg.Topic, msg.Partition, msg.Offset, string(msg.Key), string(msg.Value))
		if err := processMsg(msg); err != nil {
			log.Printf("failed to process message %s[%v:%v]: %w", msg.Topic, msg.Partition, msg.Offset, err)
			continue
		}
		pom, err := h.getManagerPartition(ctx, msg.Topic, msg.Partition)
		if err != nil {
			log.Printf("failed to get manager partition: %w", err)
			continue
		}
		pom.MarkOffset(msg.Offset+1, "processed")
		log.Printf("[offset]partition manager marks offset: %s[%v:%v] %s-%s", msg.Topic, msg.Partition, msg.Offset)
	}
	return nil
}

func (h *Handler) Commit(ctx context.Context, topic string, partition int32, offset int64) error {
	pom, err := h.getManagerPartition(ctx, topic, partition)
	if err != nil {
		return fmt.Errorf("failed to get manager partition: %w", err)
	}
	pom.MarkOffset(offset, "processed")
	return nil
}

func (h *Handler) Load(ctx context.Context, topic string, partition int32) (int64, string) {
	pom, err := h.getManagerPartition(ctx, topic, partition)
	if err != nil {
		return 0, fmt.Sprintf("failed to get manager partition: %w", err)
	}
	return pom.NextOffset()
}
