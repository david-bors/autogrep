package configs

import (
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io/ioutil"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/crypto/ed25519"
	"gopkg.in/yaml.v3"
)

// Command represents a command to run on a repository
type Command struct {
	Name        string   `yaml:"name"`
	Description string   `yaml:"description"`
	Args        []string `yaml:"args"`
}

// Config represents the structure of configs.yml
type Config struct {
	Commands   map[string]Command `yaml:"commands"`
	RawContent []byte             `yaml:"-"` // Store raw content for signature verification
	Signature  string             `yaml:"signature"`
}

var (
	ErrConfigNotFound    = errors.New("configuration file not found")
	ErrInvalidSignature  = errors.New("invalid configuration signature")
	ErrCommandNotFound   = errors.New("command not found in configuration")
	ErrOutputDirNotFound = errors.New("output directory not found")
)

func LoadConfig(configPath string, pubKeyPath string) (*Config, error) {
	if _, err := os.Stat(configPath); os.IsNotExist(err) {
		return nil, ErrConfigNotFound
	}

	data, err := ioutil.ReadFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var config Config
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	configWithoutSignature := removeSignatureLine(string(data))
	config.RawContent = []byte(configWithoutSignature)

	if pubKeyPath != "" {
		if err := verifySignature(config.RawContent, config.Signature, pubKeyPath); err != nil {
			return nil, err
		}
	}

	return &config, nil
}

func (c *Config) GetCommand(configName string) (*Command, error) {
	cmd, exists := c.Commands[configName]
	if !exists {
		return nil, ErrCommandNotFound
	}
	return &cmd, nil
}

func RunCommand(cmd *Command, repoPath string, outputDir string) (string, error) {
	if err := os.MkdirAll(outputDir, 0755); err != nil {
		return "", fmt.Errorf("failed to create output directory: %w", err)
	}

	args := make([]string, len(cmd.Args))
	copy(args, cmd.Args)

	args = append(args, repoPath)

	command := exec.Command(cmd.Name, args...)

	output, err := command.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("command execution failed: %w: %s", err, string(output))
	}

	return string(output), nil
}

func SaveOutput(output string, repoURL string, configName string, outputDir string) (string, error) {
	repoHash := sha256.Sum256([]byte(repoURL))
	repoHashStr := base64.URLEncoding.EncodeToString(repoHash[:])[:8] // Use only first 8 chars

	repoName := extractRepoName(repoURL)

	timestamp := time.Now().Format("20060102_150405")

	filename := filepath.Join(outputDir, fmt.Sprintf("%s_%s_%s_%s.json", repoName, configName, timestamp, repoHashStr))

	if err := ioutil.WriteFile(filename, []byte(output), 0644); err != nil {
		return "", fmt.Errorf("failed to write output file: %w", err)
	}

	return filename, nil
}

func removeSignatureLine(content string) string {
	lines := strings.Split(content, "\n")
	var result []string

	for _, line := range lines {
		if !strings.Contains(line, "signature:") {
			result = append(result, line)
		}
	}

	return strings.Join(result, "\n")
}

func verifySignature(content []byte, signature string, pubKeyPath string) error {
	pubKeyData, err := ioutil.ReadFile(pubKeyPath)
	if err != nil {
		return fmt.Errorf("failed to read public key: %w", err)
	}

	sig, err := base64.StdEncoding.DecodeString(signature)
	if err != nil {
		return fmt.Errorf("invalid signature format: %w", err)
	}

	pubKeyPEM := strings.TrimSpace(string(pubKeyData))
	pubKeyPEM = strings.TrimPrefix(pubKeyPEM, "-----BEGIN PUBLIC KEY-----")
	pubKeyPEM = strings.TrimSuffix(pubKeyPEM, "-----END PUBLIC KEY-----")
	pubKeyPEM = strings.ReplaceAll(pubKeyPEM, "\n", "")

	pubKeyBytes, err := base64.StdEncoding.DecodeString(pubKeyPEM)
	if err != nil {
		return fmt.Errorf("invalid public key format: %w", err)
	}

	if len(pubKeyBytes) != ed25519.PublicKeySize {
		return fmt.Errorf("invalid public key size")
	}

	publicKey := ed25519.PublicKey(pubKeyBytes)
	if !ed25519.Verify(publicKey, content, sig) {
		return ErrInvalidSignature
	}

	return nil
}

func extractRepoName(url string) string {
	url = strings.TrimSuffix(url, ".git")
	url = strings.TrimSuffix(url, "/")

	parts := strings.Split(url, "/")
	if len(parts) < 3 {
		return "repo"
	}

	if strings.Contains(url, "github.com") {
		if len(parts) < 5 {
			return parts[len(parts)-1]
		}
		return fmt.Sprintf("%s_%s", parts[len(parts)-2], parts[len(parts)-1])
	}

	return parts[len(parts)-1]
}
