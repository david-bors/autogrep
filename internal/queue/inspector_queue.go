package queue

import (
	"encoding/json"
	"fmt"

	"github.com/streadway/amqp"
)

const (
	DefaultInspectorQueueName = "repo_inspector"
	DefaultResultQueueName    = "inspector_results"
)

// RepoInfo contains information about a downloaded repository
type RepoInfo struct {
	RepoURL   string `json:"repo_url"`
	LocalPath string `json:"local_path"`
	Config    string `json:"config"`
}

// ResultInfo contains the result of an inspection
type ResultInfo struct {
	RepoURL string `json:"repo_url"`
	Success bool   `json:"success"`
}

// InitInspectorQueue initializes the inspector queue
func InitInspectorQueue(ch *amqp.Channel, queueName string) (amqp.Queue, error) {
	return ch.QueueDeclare(
		queueName, // name
		true,      // durable
		false,     // delete when unused
		false,     // exclusive
		false,     // no-wait
		nil,       // arguments
	)
}

// InitResultQueue initializes the result queue
func InitResultQueue(ch *amqp.Channel, queueName string) (amqp.Queue, error) {
	return ch.QueueDeclare(
		queueName, // name
		true,      // durable
		false,     // delete when unused
		false,     // exclusive
		false,     // no-wait
		nil,       // arguments
	)
}

// PublishRepoInfo publishes repo information to the inspector queue
func PublishRepoInfo(ch *amqp.Channel, queueName string, info RepoInfo) error {
	data, err := json.Marshal(info)
	if err != nil {
		return fmt.Errorf("failed to marshal repo info: %w", err)
	}

	return ch.Publish(
		"",        // exchange
		queueName, // routing key
		false,     // mandatory
		false,     // immediate
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "application/json",
			Body:         data,
		})
}

// PublishResult publishes the inspection result
func PublishResult(ch *amqp.Channel, queueName string, result ResultInfo) error {
	data, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("failed to marshal result info: %w", err)
	}

	return ch.Publish(
		"",        // exchange
		queueName, // routing key
		false,     // mandatory
		false,     // immediate
		amqp.Publishing{
			DeliveryMode: amqp.Persistent,
			ContentType:  "application/json",
			Body:         data,
		})
}

// ParseRepoInfo parses RepoInfo from a message
func ParseRepoInfo(msg amqp.Delivery) (RepoInfo, error) {
	var info RepoInfo
	if err := json.Unmarshal(msg.Body, &info); err != nil {
		return RepoInfo{}, fmt.Errorf("failed to unmarshal repo info: %w", err)
	}
	return info, nil
}

// ParseResultInfo parses ResultInfo from a message
func ParseResultInfo(msg amqp.Delivery) (ResultInfo, error) {
	var result ResultInfo
	if err := json.Unmarshal(msg.Body, &result); err != nil {
		return ResultInfo{}, fmt.Errorf("failed to unmarshal result info: %w", err)
	}
	return result, nil
}
