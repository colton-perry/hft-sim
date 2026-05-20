package main

import (
  "context"
  "fmt"
  "log"
  "time"

  amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
  conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
  if err != nil {
    log.Fatalf("Failed to connect to RabbitMQ: %v", err)
  }
  defer conn.Close()

  ch, err := conn.Channel()
  if err != nil {
    log.Fatalf("Failed to open a channel: %v", err)
  }
  defer ch.Close()

  q, err := ch.QueueDeclare("market_ticks", true, false, false, false, nil)
  if err != nil {
    log.Fatalf("Failed to declare a queue: %v", err)
  }

  fmt.Println("Ingestor started, sending ticks...")

  price := 150.0
  for {
    price += 0.25
    message := fmt.Sprintf(`{"ticker": "AAPL", "price": %.2f}`, price)

    err = ch.PublishWithContext(context.Background(), "", q.Name, false, false, amqp.Publishing{
      ContentType: "application/json",
      Body: []byte(message),
    })
    if err != nil {
      log.Printf("Failed to publish message: %v", err)
    }

    time.Sleep(1 * time.Second)
  }
}
