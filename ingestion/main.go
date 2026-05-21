package main

import (
  "context"
  "fmt"
  "log"
  "time"

  //amqp "github.com/rabbitmq/amqp091-go"

  "hft/ingestion/pb"

  "google.golang.org/grpc"
  "google.golang.org/grpc/credentials/insecure"
)

func main() {
  conn, err := grpc.Dial("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
  if err != nil {
    log.Fatalf("Failed to connect: %v", err)
  }
  defer conn.Close()

  client := pb.NewTradeEngineClient(conn)

  ctx := context.Background()
  stream, err := client.StreamTicks(ctx)
  if err != nil {
    log.Fatalf("Failed to open stream: %v", err)
  }

  fmt.Println("gRPC connection established.")

  price := 150.0

  for i:=0; i < 100; i++ {
    price += 0.15

    req := &pb.MarketTick{
      Ticker: "AAPL",
      Price: price,
    }

    if err := stream.Send(req); err != nil {
      log.Fatalf("Failed to send a tick over stream: %v", err)
    }

    time.Sleep(100 * time.Millisecond)
  }

  fmt.Println("Closing stream...")
  reply, err := stream.CloseAndRecv()
  if err != nil {
    log.Fatalf("Error closing stream: %v", err)
  }

  fmt.Printf("Server Report:\n> Success: %v\n> Total Ticks: %d\n", reply.Success, reply.TicksProcessed)
}
