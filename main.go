package main

import (
	"log"
	"os"

	"food-delivery/notification-consumer/kafka"
)

func main() {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092"
	}

	kafka.StartConsumers(brokers)

	log.Println("Notification consumer started, listening on 3 topics")

	select {}
}
