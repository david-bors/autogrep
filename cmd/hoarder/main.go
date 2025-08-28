package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/streadway/amqp"
)

const (
	defaultRabbitMQURL        = "amqp://guest:guest@localhost:5672/"
	defaultQueueName          = "github_repos"
	defaultInspectorQueueName = queue.DefaultInspectorQueueName
	defaultResultQueueName    = queue.DefaultResultQueueName
	defaultWorkerCount        = 3
	defaultTempDir            = "/running_workspace/temp_repos"
	defaultTimeoutSecs        = 300
	defaultMaxReposLocal      = 10
)

type RepoStats struct {
	URL       string
	CloneTime time.Duration
	RepoSize  int64 // in bytes
	FileCount int
}

type PendingRepo struct {
	URL      string
	LocalDir string
	Config   string
}

func main() {
	var (
		rabbitMQURL        string
		queueName          string
		inspectorQueueName string
		resultQueueName    string
		workerCount        int
		tempDir            string
		timeoutSecs        int
		maxReposLocal      int
	)

	flag.StringVar(&rabbitMQURL, "rabbitmq-url", defaultRabbitMQURL, "URL for RabbitMQ connection")
	flag.StringVar(&queueName, "queue", defaultQueueName, "RabbitMQ queue name for incoming repo URLs")
	flag.StringVar(&inspectorQueueName, "inspector-queue", defaultInspectorQueueName, "RabbitMQ queue for inspector tasks")
	flag.StringVar(&resultQueueName, "result-queue", defaultResultQueueName, "RabbitMQ queue for inspector results")
	flag.IntVar(&workerCount, "workers", defaultWorkerCount, "Number of worker goroutines for processing repos")
	flag.StringVar(&tempDir, "temp-dir", defaultTempDir, "Temporary directory for cloning repos")
	flag.IntVar(&timeoutSecs, "timeout", defaultTimeoutSecs, "Timeout in seconds for git clone operation")
	flag.IntVar(&maxReposLocal, "max-repos", defaultMaxReposLocal, "Maximum number of repositories to store locally concurrently")
	flag.Parse()

	if err := os.MkdirAll(tempDir, 0755); err != nil {
		log.Fatalf("Failed to create temp directory: %v", err)
	}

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

	_, err = queue.InitInspectorQueue(ch, inspectorQueueName)
	if err != nil {
		log.Fatalf("Failed to declare inspector queue: %v", err)
	}

	_, err = queue.InitResultQueue(ch, resultQueueName)
	if err != nil {
		log.Fatalf("Failed to declare result queue: %v", err)
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	msgs, err := ch.Consume(
		q.Name, // queue
		"",     // consumer
		false,  // auto-ack (we'll ack manually after processing)
		false,  // exclusive
		false,  // no-local
		false,  // no-wait
		nil,    // args
	)
	if err != nil {
		log.Fatalf("Failed to register a consumer: %v", err)
	}

	resultMsgs, err := ch.Consume(
		resultQueueName, // queue
		"",              // consumer
		true,            // auto-ack
		false,           // exclusive
		false,           // no-local
		false,           // no-wait
		nil,             // args
	)
	if err != nil {
		log.Fatalf("Failed to register a consumer for result queue: %v", err)
	}

	statsChan := make(chan RepoStats, workerCount)

	pendingRepos := make(map[string]PendingRepo)
	pendingReposMutex := &sync.Mutex{}

	var wg sync.WaitGroup

	done := make(chan struct{})

	repoSemaphore := make(chan struct{}, maxReposLocal)

	log.Printf("Hoarder started with %d workers. Waiting for messages from queue '%s'...\n", workerCount, queueName)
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

					processMessage(msg, ch, inspectorQueueName, statsChan, pendingRepos, pendingReposMutex, tempDir, time.Duration(timeoutSecs)*time.Second, repoSemaphore)

					msg.Ack(false)
				}
			}
		}(i)
	}

	go func() {
		for stats := range statsChan {
			log.Printf("Processed: %s | Clone time: %v | Size: %.2f MB | Files: %d",
				stats.URL,
				stats.CloneTime.Round(time.Millisecond),
				float64(stats.RepoSize)/(1024*1024),
				stats.FileCount)
		}
	}()

	go func() {
		for msg := range resultMsgs {
			result, err := queue.ParseResultInfo(msg)
			if err != nil {
				log.Printf("Error parsing result: %v", err)
				continue
			}

			pendingReposMutex.Lock()
			pendingRepo, exists := pendingRepos[result.RepoURL]
			if exists {
				delete(pendingRepos, result.RepoURL)
				pendingReposMutex.Unlock()

				log.Printf("Received result for %s, success: %v", result.RepoURL, result.Success)

				cleanupRepo(pendingRepo.LocalDir)
				log.Printf("Cleaned up repo directory: %s", pendingRepo.LocalDir)

				<-repoSemaphore
				log.Printf("Released semaphore slot for %s. Current occupancy: %d/%d", result.RepoURL, len(repoSemaphore), cap(repoSemaphore))
			} else {
				pendingReposMutex.Unlock()
				log.Printf("Received result for unknown repo: %s", result.RepoURL)
			}
		}
	}()

	<-sigChan
	log.Println("Shutting down hoarder...")

	close(done)

	wg.Wait()

	close(statsChan)

	pendingReposMutex.Lock()
	remainingRepos := len(pendingRepos)
	pendingReposMutex.Unlock()

	if remainingRepos > 0 {
		log.Printf("Cleaning up %d remaining repos...", remainingRepos)
		pendingReposMutex.Lock()
		for _, repo := range pendingRepos {
			cleanupRepo(repo.LocalDir)
		}
		pendingReposMutex.Unlock()
	}

	log.Println("Cleaning up temp directory...")
	if err := os.RemoveAll(tempDir); err != nil {
		log.Printf("Warning: failed to remove temp directory: %v", err)
	}

	log.Println("Hoarder shutdown complete")
}

func processMessage(
	msg amqp.Delivery,
	ch *amqp.Channel,
	inspectorQueueName string,
	statsChan chan<- RepoStats,
	pendingRepos map[string]PendingRepo,
	pendingReposMutex *sync.Mutex,
	tempDir string,
	timeout time.Duration,
	repoSemaphore chan struct{},
) {
	log.Printf("Attempting to acquire semaphore slot. Current occupancy: %d/%d", len(repoSemaphore), cap(repoSemaphore))
	repoSemaphore <- struct{}{}
	log.Printf("Acquired semaphore slot. Current occupancy: %d/%d", len(repoSemaphore), cap(repoSemaphore))

	shouldReleaseSemaphore := true
	defer func() {
		if shouldReleaseSemaphore {
			<-repoSemaphore
			log.Printf("Released semaphore slot early due to error. Current occupancy: %d/%d", len(repoSemaphore), cap(repoSemaphore))
		}
	}()

	parts := strings.SplitN(string(msg.Body), "|", 2)
	zipURL := parts[0]
	config := ""
	if len(parts) > 1 {
		config = parts[1]
	}

	repoName := extractRepoName(zipURL)
	if repoName == "" {
		log.Printf("Error: Invalid URL format: %s", zipURL)
		return
	}

	repoDir := filepath.Join(tempDir, repoName)
	if err := os.MkdirAll(repoDir, 0755); err != nil {
		log.Printf("Error creating directory for %s: %v", zipURL, err)
		return
	}

	stats := RepoStats{
		URL: zipURL,
	}

	startTime := time.Now()
	log.Printf("Downloading zip from %s to %s (config: %s)", zipURL, repoDir, config)

	err := downloadAndExtractRepo(zipURL, repoDir, timeout)
	if err != nil {
		log.Printf("Error downloading/extracting %s: %v", zipURL, err)
		cleanupRepo(repoDir)
		return
	}

	stats.CloneTime = time.Since(startTime)

	stats.RepoSize, stats.FileCount = getRepoStats(repoDir)

	statsChan <- stats

	pendingReposMutex.Lock()
	pendingRepos[zipURL] = PendingRepo{
		URL:      zipURL,
		LocalDir: repoDir,
		Config:   config,
	}
	pendingReposMutex.Unlock()
	repoInfo := queue.RepoInfo{
		RepoURL:   zipURL,
		LocalPath: repoDir,
		Config:    config,
	}

	if err := queue.PublishRepoInfo(ch, inspectorQueueName, repoInfo); err != nil {
		log.Printf("Error sending repo to inspector queue: %v", err)

		pendingReposMutex.Lock()
		delete(pendingRepos, zipURL)
		pendingReposMutex.Unlock()

		cleanupRepo(repoDir)
		return
	}

	shouldReleaseSemaphore = false

	log.Printf("Sent %s to inspector queue", zipURL)
}

func downloadAndExtractRepo(zipURL, destDir string, timeout time.Duration) error {
	zipPath := filepath.Join(destDir, "repo.zip")

	cmd := exec.Command("curl", "-L", "-o", zipPath, zipURL)

	downloadDone := make(chan error)

	go func() {
		downloadDone <- cmd.Run()
	}()

	select {
	case err := <-downloadDone:
		if err != nil {
			return fmt.Errorf("download failed: %v", err)
		}
	case <-time.After(timeout):
		if cmd.Process != nil {
			cmd.Process.Kill()
		}
		return fmt.Errorf("download timed out after %v", timeout)
	}

	extractCmd := exec.Command("unzip", "-q", "-o", zipPath, "-d", destDir)

	extractDone := make(chan error)

	go func() {
		extractDone <- extractCmd.Run()
	}()

	select {
	case err := <-extractDone:
		if err != nil {
			return fmt.Errorf("extraction failed: %v", err)
		}
	case <-time.After(timeout):
		if extractCmd.Process != nil {
			extractCmd.Process.Kill()
		}
		return fmt.Errorf("extraction timed out after %v", timeout)
	}

	if err := os.Remove(zipPath); err != nil {
		log.Printf("Warning: failed to remove zip file %s: %v", zipPath, err)
	}

	return nil
}

func extractRepoName(url string) string {
	urlPath := url

	if idx := strings.IndexByte(urlPath, '?'); idx >= 0 {
		urlPath = urlPath[:idx]
	}

	parts := strings.Split(urlPath, "/")
	if len(parts) < 1 {
		return ""
	}

	lastPart := parts[len(parts)-1]

	if strings.HasSuffix(lastPart, ".zip") {
		lastPart = strings.TrimSuffix(lastPart, ".zip")
	}

	if lastPart != "" {
		return lastPart
	}

	return fmt.Sprintf("repo-%d", time.Now().Unix())
}

func getRepoStats(repoDir string) (int64, int) {
	var totalSize int64
	var fileCount int

	filepath.Walk(repoDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if !info.IsDir() {
			totalSize += info.Size()
			fileCount++
		}
		return nil
	})

	return totalSize, fileCount
}

func cleanupRepo(repoDir string) {
	if err := os.RemoveAll(repoDir); err != nil {
		log.Printf("Warning: failed to remove repo directory %s: %v", repoDir, err)
	}
}
