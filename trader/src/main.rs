use lapin::{options::*, types::FieldTable, BasicProperties, Connection, ConnectionProperties};
use tonic::{Request, Response, Status, transport::Server};
use trading::trade_engine_server::{TradeEngine, TradeEngineServer};
use trading::{MarketTick, TickResponse};

pub mod trading {
    tonic::include_proto!("trading");
}

#[derive(Debug, Clone)]
pub struct Engine {
    amqp_channel: lapin::Channel,
}

#[tonic::async_trait]
impl TradeEngine for Engine {
    async fn stream_ticks(
        &self,
        request: Request<tonic::Streaming<MarketTick>>,
    ) -> Result<Response<TickResponse>, Status> {
        let mut stream = request.into_inner();
        let mut counter: u64 = 0;

        println!("Stream open, processing tick data...");

        while let Some(tick) = stream.message().await? {
            counter += 1;
            // trading strategy
            if tick.price > 155.0 {
                println!(
                    "[Tick #{}] SELL signal for {} @ {:.2}",
                    counter, tick.ticker, tick.price
                );

                let payload = format!("{{\"ticker\":\"{}\",\"price\":{},\"action\":\"SELL\"}}",
                    tick.ticker, tick.price
                );

                self.amqp_channel
                    .basic_publish(
                        "".into(),
                        "trade_signals".into(),
                        BasicPublishOptions::default(),
                        payload.as_bytes(),
                        BasicProperties::default(),
                    )
                    .await
                    .map_err(|e| Status::internal(e.to_string()))?;
            } else {
                if counter % 10 == 0 {
                    println!("Processed {} ticks.", counter);
                }
            }
        }

        println!("Client closed the stream. Sending report...");

        Ok(Response::new(TickResponse {
            success: true,
            ticks_processed: counter,
        }))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = "amqp://guest:guest@localhost:5672".to_string();
    let conn = Connection::connect(&addr, ConnectionProperties::default()).await?;
    let amqp_channel = conn.create_channel().await?;

    amqp_channel
        .queue_declare(
            "trade_signals".into(), QueueDeclareOptions { durable: true, ..Default::default() },
            FieldTable::default(),
        )
        .await?;

    let grpc_addr = "[::1]:50051".parse()?;
    let engine = Engine { amqp_channel };

    println!("Linked to RabbitMQ, streaming gRPC server on {}", grpc_addr);
    Server::builder()
        .add_service(TradeEngineServer::new(engine))
        .serve(grpc_addr)
        .await?;

    Ok(())
}
