import com.rabbitmq.client.ConnectionFactory
import com.rabbitmq.client.DeliverCallback
import java.math.RoundingMode
import java.nio.charset.StandardCharsets
import java.sql.DriverManager

const val QUEUE_NAME = "trade_signals"

fun main() {
    println("Connecting to PostgreSQL...")
    val dbURL = "jdbc:postgresql://localhost:5432/ledger_db"
    val dbConn = DriverManager.getConnection(dbURL, "hft_user", "hft_password")

    dbConn.createStatement().execute("""
        CREATE TABLE IF NOT EXISTS trades (
            id SERIAL PRIMARY KEY,
            ticker VARCHAR(10),
            price NUMERIC(10, 2),
            action VARCHAR(5),
            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """.trimIndent())
    println("Database connected.")

    val factory = ConnectionFactory().apply {
        host = "localhost"
        port = 5672
        username = "guest"
        password = "guest"
    }

    println("Connecting to $QUEUE_NAME...")

    val connection = factory.newConnection()
    val channel = connection.createChannel()

    channel.queueDeclare(QUEUE_NAME, true, false, false, null)

    val deliverCallback = DeliverCallback { _, delivery ->
        val message = String(delivery.body, StandardCharsets.UTF_8)
        println("Ledger received: $message")

        val ticker = "AAPL"
        val price = message.substringAfter("\"price\":").substringBefore(",").toDoubleOrNull() ?: 0.0
        val action = message.substringAfter("\"action\":\"").substringBefore("\"")

        val stmt = dbConn.prepareStatement("INSERT INTO trades (ticker, price, action) VALUES (?,?,?)")
        stmt.setString(1, ticker)
        stmt.setDouble(2, price)
        stmt.setString(3, action)
        stmt.executeUpdate()
        println("Trade executed in database")
    }

    channel.basicConsume(QUEUE_NAME, true, deliverCallback) { _ -> }
}