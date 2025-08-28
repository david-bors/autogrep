package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
)

const (
	defaultRabbitMQURL = "amqp://guest:guest@localhost:5672/"
	defaultQueueName   = "github_repos"
)

func main() {
	var (
		sourceType   string
		filePath     string
		configString string
		rabbitMQURL  string
		queueName    string
	)

	flag.StringVar(&sourceType, "source", "filesystem", "Source type (currently only 'filesystem' is supported)")
	flag.StringVar(&filePath, "file", "", "Path to file containing GitHub repository URLs (one per line)")
	flag.StringVar(&configString, "config", "", "Configuration string to be sent along with each URL")
	flag.StringVar(&rabbitMQURL, "rabbitmq-url", defaultRabbitMQURL, "URL for RabbitMQ connection")
	flag.StringVar(&queueName, "queue", defaultQueueName, "RabbitMQ queue name")
	flag.Parse()

	if filePath == "" {
		log.Fatal("Error: -file argument is required")
	}

	if sourceType != "filesystem" {
		log.Fatalf("Error: unsupported source type '%s'. Currently only 'filesystem' is supported", sourceType)
	}

	mqClient, err := queue.NewRabbitMQClient(rabbitMQURL, queueName)
	if err != nil {
		log.Fatalf("Error initializing RabbitMQ: %v", err)
	}
	defer mqClient.Close()

	urls, err := readURLsFromFile(filePath)
	if err != nil {
		log.Fatalf("Error reading URLs file: %v", err)
	}

	for _, url := range urls {
		if err := mqClient.PushURL(url, configString); err != nil {
			log.Printf("Error pushing URL to queue: %v", err)
			continue
		}
		log.Printf("Pushed URL to queue: %s", url)
	}

	log.Printf("Successfully processed %d URLs", len(urls))
}

func readURLsFromFile(filePath string) ([]string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open file %s: %w", filePath, err)
	}
	defer file.Close()

	var urls []string
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line != "" && !strings.HasPrefix(line, "#") {
			urls = append(urls, line)
		}
	}

	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("error scanning file: %w", err)
	}

	return urls, nil
}
