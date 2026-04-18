package infra

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/fystack/multichain-indexer/pkg/common/config"
	"github.com/fystack/multichain-indexer/pkg/common/logger"
)

// RedpandaConfig holds Kafka/Redpanda connection settings.
type RedpandaConfig struct {
	Brokers       []string `yaml:"brokers"`
	TopicPrefix   string   `yaml:"topic_prefix"`
	ProducerAcks  string   `yaml:"producer_acks"` // "all", "local", "none"
	MaxRetries    int      `yaml:"max_retries"`
	FlushMessages int      `yaml:"flush_messages"`
}

// RedpandaMessageQueueManager creates Kafka/Redpanda message queues.
type RedpandaMessageQueueManager struct {
	brokers     []string
	topicPrefix string
	producer    sarama.SyncProducer
	consumers   map[string]sarama.Consumer
	mu          sync.Mutex
}

// NewRedpandaMessageQueueManager creates a new Redpanda/Kafka manager.
func NewRedpandaMessageQueueManager(cfg config.RedpandaConfig) *RedpandaMessageQueueManager {
	saramaCfg := sarama.NewConfig()
	saramaCfg.Producer.RequiredAcks = sarama.WaitForAll
	saramaCfg.Producer.Retry.Max = 5
	saramaCfg.Producer.Return.Successes = true
	saramaCfg.Producer.Idempotent = true
	saramaCfg.Net.MaxOpenRequests = 1
	saramaCfg.Producer.Timeout = 10 * time.Second

	if cfg.MaxRetries > 0 {
		saramaCfg.Producer.Retry.Max = cfg.MaxRetries
	}

	producer, err := sarama.NewSyncProducer(cfg.Brokers, saramaCfg)
	if err != nil {
		logger.Fatal("Failed to create Redpanda producer", "brokers", cfg.Brokers, "err", err)
	}

	logger.Info("Redpanda producer connected", "brokers", cfg.Brokers)

	return &RedpandaMessageQueueManager{
		brokers:     cfg.Brokers,
		topicPrefix: cfg.TopicPrefix,
		producer:    producer,
		consumers:   make(map[string]sarama.Consumer),
	}
}

// NewMessageQueue creates a MessageQueue bound to a specific topic group.
func (m *RedpandaMessageQueueManager) NewMessageQueue(topicSuffix string) MessageQueue {
	topic := topicSuffix
	if m.topicPrefix != "" {
		topic = m.topicPrefix + "." + topicSuffix
	}
	return &redpandaMQ{
		producer: m.producer,
		topic:    topic,
		brokers:  m.brokers,
	}
}

// Close shuts down the producer.
func (m *RedpandaMessageQueueManager) Close() {
	if m.producer != nil {
		if err := m.producer.Close(); err != nil {
			logger.Error("Failed to close Redpanda producer", "err", err)
		}
	}
}

type redpandaMQ struct {
	producer sarama.SyncProducer
	topic    string
	brokers  []string
	consumer sarama.Consumer
	stopCh   chan struct{}
}

// Enqueue publishes a message to the Kafka/Redpanda topic.
// The idempotency key is used as the message key for partition routing
// and deduplication.
func (mq *redpandaMQ) Enqueue(topic string, message []byte, options *EnqueueOptions) error {
	targetTopic := mq.topic
	if topic != "" {
		targetTopic = topic
	}

	var key sarama.Encoder
	if options != nil && options.IdempotententKey != "" {
		key = sarama.StringEncoder(options.IdempotententKey)
	} else {
		h := sha256.Sum256(message)
		key = sarama.StringEncoder(hex.EncodeToString(h[:8]))
	}

	msg := &sarama.ProducerMessage{
		Topic: targetTopic,
		Key:   key,
		Value: sarama.ByteEncoder(message),
		Headers: []sarama.RecordHeader{
			{
				Key:   []byte("produced_at"),
				Value: []byte(time.Now().UTC().Format(time.RFC3339Nano)),
			},
		},
	}

	partition, offset, err := mq.producer.SendMessage(msg)
	if err != nil {
		return fmt.Errorf("redpanda enqueue to %s: %w", targetTopic, err)
	}

	logger.Debug("Message published to Redpanda",
		"topic", targetTopic,
		"partition", partition,
		"offset", offset,
		"size", len(message),
	)
	return nil
}

// Dequeue consumes messages from the topic. This is a simple implementation
// for consumers — production usage would typically use consumer groups.
func (mq *redpandaMQ) Dequeue(topic string, handler func(message []byte) error) error {
	targetTopic := mq.topic
	if topic != "" {
		targetTopic = topic
	}

	cfg := sarama.NewConfig()
	cfg.Consumer.Return.Errors = true

	consumer, err := sarama.NewConsumer(mq.brokers, cfg)
	if err != nil {
		return fmt.Errorf("create consumer: %w", err)
	}
	mq.consumer = consumer
	mq.stopCh = make(chan struct{})

	partitions, err := consumer.Partitions(targetTopic)
	if err != nil {
		return fmt.Errorf("get partitions for %s: %w", targetTopic, err)
	}

	for _, partition := range partitions {
		pc, err := consumer.ConsumePartition(targetTopic, partition, sarama.OffsetNewest)
		if err != nil {
			logger.Error("Failed to consume partition", "topic", targetTopic, "partition", partition, "err", err)
			continue
		}

		go func(pc sarama.PartitionConsumer) {
			defer pc.Close()
			for {
				select {
				case msg, ok := <-pc.Messages():
					if !ok {
						return
					}
					if err := handler(msg.Value); err != nil {
						logger.Error("Message handler error", "topic", targetTopic, "err", err)
					}
				case <-mq.stopCh:
					return
				}
			}
		}(pc)
	}

	return nil
}

// Close shuts down the consumer.
func (mq *redpandaMQ) Close() {
	if mq.stopCh != nil {
		close(mq.stopCh)
	}
	if mq.consumer != nil {
		mq.consumer.Close()
	}
}

// GetRedpandaConnection is a convenience function matching the NATS pattern.
func GetRedpandaConnection(cfg config.RedpandaConfig) (*RedpandaMessageQueueManager, error) {
	manager := NewRedpandaMessageQueueManager(cfg)
	// Verify connection by listing topics
	client, err := sarama.NewClient(cfg.Brokers, sarama.NewConfig())
	if err != nil {
		return nil, fmt.Errorf("redpanda connection check failed: %w", err)
	}
	defer client.Close()

	topics, err := client.Topics()
	if err != nil {
		logger.Warn("Could not list topics", "err", err)
	} else {
		logger.Info("Redpanda connected", "topics_count", len(topics))
	}

	// Auto-create required topics if they don't exist
	admin, err := sarama.NewClusterAdminFromClient(client)
	if err == nil {
		ensureTopic(admin, TransferEventTopicQueue)
		ensureTopic(admin, UTXOEventTopicQueue)
	}

	return manager, nil
}

func ensureTopic(admin sarama.ClusterAdmin, topic string) {
	err := admin.CreateTopic(topic, &sarama.TopicDetail{
		NumPartitions:     6,
		ReplicationFactor: 1,
		ConfigEntries: map[string]*string{
			"retention.ms": strPtr("172800000"), // 2 days
		},
	}, false)
	if err != nil {
		// Topic may already exist — this is fine
		logger.Debug("Topic creation (may already exist)", "topic", topic, "result", err.Error())
	} else {
		logger.Info("Created topic", "topic", topic)
	}
}

func strPtr(s string) *string { return &s }
