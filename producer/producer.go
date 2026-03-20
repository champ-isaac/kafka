package producer

import (
	"context"
	"errors"

	"github.com/IBM/sarama"
)

type Producer struct {
	syncP sarama.SyncProducer
}

// In the message comes from input
type In struct {
	Topic   string
	Message []byte
	Key     []byte
	Headers []map[string]string
}

// Out the produce result
type Out struct {
	Partition int32
	Offset    int64
	Err       error
}

func New(ctx context.Context, client sarama.Client) (*Producer, error) {
	if client == nil {
		return nil, errors.New("client is nil")
	}
	producer, err := sarama.NewSyncProducerFromClient(client)

	if err != nil {
		return nil, err
	}

	kafkaCfg := sarama.NewConfig()
	kafkaCfg.Producer.RequiredAcks = sarama.WaitForAll
	kafkaCfg.Producer.Partitioner = sarama.NewHashPartitioner
	return &Producer{syncP: producer}, nil
}

func (p *Producer) SendMessage(ctx context.Context, in <-chan In, out chan<- Out) error {
	for msg := range in {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			recordHeaders := make([]sarama.RecordHeader, len(msg.Headers))
			for _, vs := range msg.Headers {
				for k, v := range vs {
					recordHeaders = append(recordHeaders, sarama.RecordHeader{
						Key:   []byte(k),
						Value: []byte(v),
					})
				}
			}
			partition, offset, err := p.syncP.SendMessage(&sarama.ProducerMessage{
				Headers: recordHeaders,
				Topic:   msg.Topic,
				Key:     sarama.ByteEncoder(msg.Key),
				Value:   sarama.ByteEncoder(msg.Message),
			})
			select {
			case <-ctx.Done():
				return ctx.Err()
			case out <- Out{
				Partition: partition,
				Offset:    offset,
				Err:       err,
			}:
			}
		}
	}
	return nil
}

func (p *Producer) Close() error {
	return p.syncP.Close()
}
