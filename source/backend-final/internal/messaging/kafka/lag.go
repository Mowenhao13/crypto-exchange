package kafka

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/sirupsen/logrus"
)

type LagSource interface {
	ReadLag(context.Context) (int64, error)
}

type LagMonitorOptions struct {
	Name        string
	Group       string
	Warn        int64
	Critical    int64
	Interval    time.Duration
	ReadTimeout time.Duration
}

type GroupLagReader struct {
	client *kafkago.Client
	group  string
	topic  string
}

func NewGroupLagReader(config Config, group, topic string) (*GroupLagReader, error) {
	if len(config.Brokers) == 0 || group == "" || topic == "" {
		return nil, fmt.Errorf("kafka: group lag reader requires brokers/group/topic")
	}
	return &GroupLagReader{
		client: &kafkago.Client{
			Addr:    kafkago.TCP(config.Brokers...),
			Timeout: 5 * time.Second,
		},
		group: group,
		topic: topic,
	}, nil
}

func (r *GroupLagReader) ReadLag(ctx context.Context) (int64, error) {
	metadata, err := r.client.Metadata(ctx, &kafkago.MetadataRequest{
		Topics: []string{r.topic},
	})
	if err != nil {
		return 0, fmt.Errorf("kafka: lag metadata: %w", err)
	}
	if len(metadata.Topics) != 1 || metadata.Topics[0].Error != nil {
		return 0, fmt.Errorf("kafka: lag metadata returned no topic")
	}
	partitions := metadata.Topics[0].Partitions
	if len(partitions) == 0 {
		return 0, nil
	}

	coordinator, err := r.client.FindCoordinator(ctx, &kafkago.FindCoordinatorRequest{
		Key:     r.group,
		KeyType: kafkago.CoordinatorKeyTypeConsumer,
	})
	if err != nil {
		return 0, fmt.Errorf("kafka: find group coordinator: %w", err)
	}
	if coordinator.Error != nil || coordinator.Coordinator == nil {
		if coordinator.Error != nil {
			return 0, fmt.Errorf("kafka: find group coordinator: %w", coordinator.Error)
		}
		return 0, fmt.Errorf("kafka: find group coordinator returned no broker")
	}
	coordinatorAddress, err := net.ResolveTCPAddr(
		"tcp",
		net.JoinHostPort(coordinator.Coordinator.Host, strconv.Itoa(coordinator.Coordinator.Port)),
	)
	if err != nil {
		return 0, fmt.Errorf("kafka: resolve coordinator: %w", err)
	}

	partitionIDs := make([]int, len(partitions))
	for i, partition := range partitions {
		partitionIDs[i] = partition.ID
	}
	committedResponse, err := r.client.OffsetFetch(ctx, &kafkago.OffsetFetchRequest{
		Addr:    coordinatorAddress,
		GroupID: r.group,
		Topics: map[string][]int{
			r.topic: partitionIDs,
		},
	})
	if err != nil {
		return 0, fmt.Errorf("kafka: fetch committed offsets: %w", err)
	}
	if committedResponse.Error != nil {
		return 0, fmt.Errorf("kafka: fetch committed offsets: %w", committedResponse.Error)
	}
	committed := make(map[int]int64, len(partitionIDs))
	for _, partition := range committedResponse.Topics[r.topic] {
		if partition.Error != nil {
			return 0, fmt.Errorf(
				"kafka: committed offset partition %d: %w",
				partition.Partition,
				partition.Error,
			)
		}
		committed[partition.Partition] = partition.CommittedOffset
	}

	var lag int64
	byLeader := make(map[string][]kafkago.Partition)
	for _, partition := range partitions {
		address := net.JoinHostPort(partition.Leader.Host, strconv.Itoa(partition.Leader.Port))
		byLeader[address] = append(byLeader[address], partition)
	}
	for address, leaderPartitions := range byLeader {
		brokerAddress, err := net.ResolveTCPAddr("tcp", address)
		if err != nil {
			return 0, fmt.Errorf("kafka: resolve leader %s: %w", address, err)
		}
		requests := make([]kafkago.OffsetRequest, 0, len(leaderPartitions)*2)
		for _, partition := range leaderPartitions {
			requests = append(requests,
				kafkago.FirstOffsetOf(partition.ID),
				kafkago.LastOffsetOf(partition.ID),
			)
		}
		offsets, err := r.client.ListOffsets(ctx, &kafkago.ListOffsetsRequest{
			Addr: brokerAddress,
			Topics: map[string][]kafkago.OffsetRequest{
				r.topic: requests,
			},
		})
		if err != nil {
			return 0, fmt.Errorf("kafka: list offsets from %s: %w", address, err)
		}
		for _, partition := range offsets.Topics[r.topic] {
			if partition.Error != nil {
				return 0, fmt.Errorf(
					"kafka: list offset partition %d: %w",
					partition.Partition,
					partition.Error,
				)
			}
			current := committed[partition.Partition]
			if current < 0 {
				current = partition.FirstOffset
			}
			partitionLag := partition.LastOffset - current
			if partitionLag > 0 {
				lag += partitionLag
			}
		}
	}
	return lag, nil
}

func (r *GroupLagReader) Close() error {
	return nil
}

func RunLagMonitor(ctx context.Context, source LagSource, options LagMonitorOptions) {
	if source == nil || options.Interval <= 0 {
		return
	}
	if options.ReadTimeout <= 0 {
		options.ReadTimeout = options.Interval
	}
	ticker := time.NewTicker(options.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		readCtx, cancel := context.WithTimeout(ctx, options.ReadTimeout)
		lag, err := source.ReadLag(readCtx)
		cancel()
		if err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{
				"consumer": options.Name,
				"group":    options.Group,
			}).Warn("Read Kafka consumer lag failed")
			continue
		}

		fields := logrus.Fields{
			"consumer": options.Name,
			"group":    options.Group,
			"lag":      lag,
			"warn_at":  options.Warn,
			"crit_at":  options.Critical,
		}
		switch {
		case lag >= options.Critical:
			logrus.WithFields(fields).Error("Kafka consumer lag critical")
		case lag >= options.Warn:
			logrus.WithFields(fields).Warn("Kafka consumer lag elevated")
		default:
			logrus.WithFields(fields).Debug("Kafka consumer lag healthy")
		}
	}
}
