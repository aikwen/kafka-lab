package main

import (
	"context"
	"log"
	"os"
	"strings"
	"time"

	"github.com/joho/godotenv"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

func main() {
	// Load configuration
	if err := godotenv.Load(); err != nil {
		log.Fatal(err)
	}

	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	username := os.Getenv("KAFKA_USERNAME")
	password := os.Getenv("KAFKA_PASSWORD")

	// Configure authentication
	auth := scram.Auth{
		User: username,
		Pass: password,
	}

	// Initialize Kafka client
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.SASL(auth.AsSha256Mechanism()),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	// Verify connection
	ctx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	if err := client.Ping(ctx); err != nil {
		log.Println("Connection failed:", err)
		return
	}

	log.Println("Connected to Kafka successfully")
}