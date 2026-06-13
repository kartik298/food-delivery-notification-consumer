package kafka

import (
	"context"
	"encoding/json"
	"log"

	kafkago "github.com/segmentio/kafka-go"
)

// Event represents a generic Kafka event payload.
type Event struct {
	EventType string  `json:"event_type"`
	OrderID   uint    `json:"order_id"`
	UserID    uint    `json:"user_id"`
	Amount    float64 `json:"amount"`
}

// consumeTopic creates a Kafka reader for the given topic and continuously reads
// messages, unmarshalling each into an Event and invoking the provided handler.
func consumeTopic(brokers, topic, groupID string, handler func(Event)) {
	r := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers: []string{brokers},
		Topic:   topic,
		GroupID: groupID,
	})
	defer r.Close()

	log.Printf("Consumer started for topic: %s (group: %s)", topic, groupID)

	for {
		msg, err := r.ReadMessage(context.Background())
		if err != nil {
			log.Printf("Error reading from topic %s: %v", topic, err)
			continue
		}

		var event Event
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("Error unmarshalling message from topic %s: %v", topic, err)
			continue
		}

		handler(event)
	}
}

// StartConsumers spawns goroutines for each of the three topics with appropriate
// notification handlers.
func StartConsumers(brokers string) {
	go consumeTopic(brokers, "order.confirmed", "notification-consumer-group", func(e Event) {
		log.Printf("[NOTIFY] Order #%d confirmed for user #%d - preparing your food!", e.OrderID, e.UserID)
	})

	go consumeTopic(brokers, "payment.done", "notification-consumer-group", func(e Event) {
		log.Printf("[NOTIFY] Payment of %.2f received for order #%d", e.Amount, e.OrderID)
	})

	go consumeTopic(brokers, "payment.refunded", "notification-consumer-group", func(e Event) {
		log.Printf("[NOTIFY] Refund of %.2f processed for order #%d", e.Amount, e.OrderID)
	})
}
