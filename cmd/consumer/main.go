package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/streadway/amqp"
)

const (
	defaultRabbitMQURL = "amqp://guest:guest@localhost:5672/"
	defaultQueueName   = "github_repos"
)

func main() {
	var (
		rabbitMQURL string
		queueName   string
	)

	flag.StringVar(&rabbitMQURL, "rabbitmq-url", defaultRabbitMQURL, "URL for RabbitMQ connection")
	flag.StringVar(&queueName, "queue", defaultQueueName, "RabbitMQ queue name")
	flag.Parse()

	conn, err := amqp.Dial(rabbitMQURL)
	if err != nil {
		log.Fatalf("Failed to connect to RabbitMQ: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Failed to open a channel: %v", err)
	}
	defer ch.Close()

	q, err := ch.QueueDeclare(
		queueName, // name
		true,      // durable
		false,     // delete when unused
		false,     // exclusive
		false,     // no-wait
		nil,       // arguments
	)
	if err != nil {
		log.Fatalf("Failed to declare a queue: %v", err)
	}

	msgs, err := ch.Consume(
		q.Name, // queue
		"",     // consumer
		true,   // auto-ack
		false,  // exclusive
		false,  // no-local
		false,  // no-wait
		nil,    // args
	)
	if err != nil {
		log.Fatalf("Failed to register a consumer: %v", err)
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	log.Printf("Consumer started. Waiting for messages from queue '%s'...\n", queueName)
	log.Println("Press CTRL+C to exit")

	go func() {
		for msg := range msgs {
			parts := strings.SplitN(string(msg.Body), "|", 2)
			url := parts[0]
			config := ""
			if len(parts) > 1 {
				config = parts[1]
			}

			log.Printf("Received URL: %s", url)
			if config != "" {
				log.Printf("Config: %s", config)
			}
		}
	}()

	<-sigChan
	log.Println("Shutting down consumer...")
}
