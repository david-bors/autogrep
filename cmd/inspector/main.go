package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/streadway/amqp"
)

const (
	defaultRabbitMQURL        = "amqp://guest:guest@localhost:5672/"
	defaultInspectorQueueName = queue.DefaultInspectorQueueName
	defaultResultQueueName    = queue.DefaultResultQueueName
	defaultWorkerCount        = 3
	defaultOutputDir          = "/running_workspace/output"
	defaultConfigPath         = "configs.yml"
	defaultPubKeyPath         = "public.key"
)

func main() {
	var (
		rabbitMQURL        string
		inspectorQueueName string
		resultQueueName    string
		workerCount        int
		outputDir          string
		configPath         string
		pubKeyPath         string
		skipSignatureCheck bool
	)

	flag.StringVar(&rabbitMQURL, "rabbitmq-url", defaultRabbitMQURL, "URL for RabbitMQ connection")
	flag.StringVar(&inspectorQueueName, "inspector-queue", defaultInspectorQueueName, "RabbitMQ queue for inspector tasks")
	flag.StringVar(&resultQueueName, "result-queue", defaultResultQueueName, "RabbitMQ queue for results")
	flag.IntVar(&workerCount, "workers", defaultWorkerCount, "Number of worker goroutines")
	flag.StringVar(&outputDir, "output-dir", defaultOutputDir, "Directory for output files")
	flag.StringVar(&configPath, "config", defaultConfigPath, "Path to config.yml file")
	flag.StringVar(&pubKeyPath, "pub-key", defaultPubKeyPath, "Path to public key for signature verification")
	flag.BoolVar(&skipSignatureCheck, "skip-sig", false, "Skip configuration signature verification")
	flag.Parse()

	if err := os.MkdirAll(outputDir, 0755); err != nil {
		log.Fatalf("Failed to create output directory: %v", err)
	}

	var config *configs.Config
	var err error

	if skipSignatureCheck {
		config, err = configs.LoadConfig(configPath, "")
	} else {
		if _, err := os.Stat(pubKeyPath); os.IsNotExist(err) {
			log.Fatalf("Public key not found at %s. Use -skip-sig to skip signature verification or -pub-key to specify a different key.", pubKeyPath)
		}
		config, err = configs.LoadConfig(configPath, pubKeyPath)
	}

	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	log.Printf("Loaded config with %d commands", len(config.Commands))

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

	inspectorQueue, err := queue.InitInspectorQueue(ch, inspectorQueueName)
	if err != nil {
		log.Fatalf("Failed to declare inspector queue: %v", err)
	}

	_, err = queue.InitResultQueue(ch, resultQueueName)
	if err != nil {
		log.Fatalf("Failed to declare result queue: %v", err)
	}

	msgs, err := ch.Consume(
		inspectorQueue.Name, // queue
		"",                  // consumer
		false,               // auto-ack (we'll ack manually)
		false,               // exclusive
		false,               // no-local
		false,               // no-wait
		nil,                 // args
	)
	if err != nil {
		log.Fatalf("Failed to register a consumer: %v", err)
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	done := make(chan struct{})

	var wg sync.WaitGroup

	log.Printf("Inspector started with %d workers. Waiting for messages from queue '%s'...\n", workerCount, inspectorQueueName)
	log.Println("Press CTRL+C to exit")

	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				select {
				case <-done:
					log.Printf("Worker %d shutting down", workerID)
					return
				case msg, ok := <-msgs:
					if !ok {
						return
					}

					processRepoMessage(msg, ch, resultQueueName, config, outputDir)

					msg.Ack(false)
				}
			}
		}(i)
	}

	<-sigChan
	log.Println("Shutting down inspector...")

	close(done)

	wg.Wait()

	log.Println("Inspector shutdown complete")
}

func processRepoMessage(msg amqp.Delivery, ch *amqp.Channel, resultQueueName string, config *configs.Config, outputDir string) {
	repoInfo, err := queue.ParseRepoInfo(msg)
	if err != nil {
		log.Printf("Error parsing repo info: %v", err)
		sendErrorResult(ch, resultQueueName, "", err)
		return
	}

	configName := repoInfo.Config
	if configName == "" {
		configName = "test"
	}

	log.Printf("Inspecting repository: %s with config: %s", repoInfo.RepoURL, configName)
	log.Printf("  Local path: %s", repoInfo.LocalPath)

	cmd, err := config.GetCommand(configName)
	if err != nil {
		log.Printf("Error getting command for config '%s': %v", configName, err)
		sendErrorResult(ch, resultQueueName, repoInfo.RepoURL, err)
		return
	}

	log.Printf("Running command: %s %v", cmd.Name, cmd.Args)

	output, err := configs.RunCommand(cmd, repoInfo.LocalPath, outputDir)
	if err != nil {
		log.Printf("Error running command: %v", err)
		sendErrorResult(ch, resultQueueName, repoInfo.RepoURL, err)
		return
	}

	outputPath, err := configs.SaveOutput(output, repoInfo.RepoURL, configName, outputDir)
	if err != nil {
		log.Printf("Error saving output: %v", err)
		sendErrorResult(ch, resultQueueName, repoInfo.RepoURL, err)
		return
	}

	log.Printf("Command output saved to: %s", outputPath)

	result := queue.ResultInfo{
		RepoURL: repoInfo.RepoURL,
		Success: true,
	}

	if err := queue.PublishResult(ch, resultQueueName, result); err != nil {
		log.Printf("Error publishing result: %v", err)
		return
	}

	log.Printf("Sent success result for: %s", repoInfo.RepoURL)
}

func sendErrorResult(ch *amqp.Channel, resultQueueName string, repoURL string, err error) {
	if repoURL == "" {
		return
	}

	result := queue.ResultInfo{
		RepoURL: repoURL,
		Success: false,
	}

	if err := queue.PublishResult(ch, resultQueueName, result); err != nil {
		log.Printf("Error publishing error result: %v", err)
	}
}
