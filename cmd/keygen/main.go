package main

import (
	"crypto/rand"
	"encoding/base64"
	"flag"
	"fmt"
	"io/ioutil"
	"log"
	"strings"

	"golang.org/x/crypto/ed25519"
	"gopkg.in/yaml.v3"
)

func main() {
	var (
		genKeys      bool
		configPath   string
		pubKeyPath   string
		privKeyPath  string
		outputConfig string
	)

	flag.BoolVar(&genKeys, "gen-keys", false, "Generate a new key pair")
	flag.StringVar(&configPath, "config", "", "Path to config file to sign")
	flag.StringVar(&pubKeyPath, "pub-key", "public.key", "Path to public key")
	flag.StringVar(&privKeyPath, "priv-key", "private.key", "Path to private key")
	flag.StringVar(&outputConfig, "output", "", "Path to signed output config (defaults to overwriting input)")
	flag.Parse()

	if genKeys {
		if err := generateKeyPair(pubKeyPath, privKeyPath); err != nil {
			log.Fatalf("Failed to generate key pair: %v", err)
		}
		fmt.Printf("Key pair generated successfully:\n  Public key: %s\n  Private key: %s\n", pubKeyPath, privKeyPath)
		return
	}

	if configPath != "" {
		if outputConfig == "" {
			outputConfig = configPath
		}

		if err := signConfig(configPath, privKeyPath, outputConfig); err != nil {
			log.Fatalf("Failed to sign config: %v", err)
		}
		fmt.Printf("Config file signed successfully: %s\n", outputConfig)
	}

	if !genKeys && configPath == "" {
		flag.Usage()
	}
}

func generateKeyPair(pubKeyPath, privKeyPath string) error {
	pubKey, privKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return fmt.Errorf("failed to generate key pair: %w", err)
	}

	pubKeyEncoded := base64.StdEncoding.EncodeToString(pubKey)
	privKeyEncoded := base64.StdEncoding.EncodeToString(privKey)

	pubKeyPEM := fmt.Sprintf("-----BEGIN PUBLIC KEY-----\n%s\n-----END PUBLIC KEY-----\n", pubKeyEncoded)
	if err := ioutil.WriteFile(pubKeyPath, []byte(pubKeyPEM), 0644); err != nil {
		return fmt.Errorf("failed to write public key: %w", err)
	}

	privKeyPEM := fmt.Sprintf("-----BEGIN PRIVATE KEY-----\n%s\n-----END PRIVATE KEY-----\n", privKeyEncoded)
	if err := ioutil.WriteFile(privKeyPath, []byte(privKeyPEM), 0600); err != nil {
		return fmt.Errorf("failed to write private key: %w", err)
	}

	return nil
}

func signConfig(configPath, privKeyPath, outputPath string) error {
	configData, err := ioutil.ReadFile(configPath)
	if err != nil {
		return fmt.Errorf("failed to read config file: %w", err)
	}

	var configMap map[string]interface{}
	if err := yaml.Unmarshal(configData, &configMap); err != nil {
		return fmt.Errorf("failed to parse config file: %w", err)
	}

	configWithoutSignature := removeSignatureLine(string(configData))

	privKeyData, err := ioutil.ReadFile(privKeyPath)
	if err != nil {
		return fmt.Errorf("failed to read private key: %w", err)
	}

	privKeyPEM := strings.TrimSpace(string(privKeyData))
	privKeyPEM = strings.TrimPrefix(privKeyPEM, "-----BEGIN PRIVATE KEY-----")
	privKeyPEM = strings.TrimSuffix(privKeyPEM, "-----END PRIVATE KEY-----")
	privKeyPEM = strings.ReplaceAll(privKeyPEM, "\n", "")

	privKeyBytes, err := base64.StdEncoding.DecodeString(privKeyPEM)
	if err != nil {
		return fmt.Errorf("invalid private key format: %w", err)
	}

	signature := ed25519.Sign(ed25519.PrivateKey(privKeyBytes), []byte(configWithoutSignature))
	signatureEncoded := base64.StdEncoding.EncodeToString(signature)

	configMap["signature"] = signatureEncoded

	signedConfig, err := yaml.Marshal(configMap)
	if err != nil {
		return fmt.Errorf("failed to marshal signed config: %w", err)
	}

	if err := ioutil.WriteFile(outputPath, signedConfig, 0644); err != nil {
		return fmt.Errorf("failed to write signed config: %w", err)
	}

	return nil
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
