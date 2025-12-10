package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"
	"context"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Struktur data pesan yang akan dikirim
type EmailRequest struct {
	To      string `json:"to"`
	Subject string `json:"subject"`
	Body    string `json:"body"`
}

func main() {
	// 1. Koneksi ke RabbitMQ
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	failOnError(err, "Gagal connect ke RabbitMQ")
	defer conn.Close()

	ch, err := conn.Channel()
	failOnError(err, "Gagal membuka channel")
	defer ch.Close()

	// 2. Deklarasi Queue (Pastikan queue ada)
	q, err := ch.QueueDeclare(
		"email_tasks", // nama queue
		true,          // durable (pesan disimpan meski rabbitmq restart)
		false,         // delete when unused
		false,         // exclusive
		false,         // no-wait
		nil,           // arguments
	)
	failOnError(err, "Gagal deklarasi queue")

	// 3. Setup HTTP Handler
	http.HandleFunc("/send-email", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		// Parse body request
		var req EmailRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		// Convert struct to JSON bytes
		body, _ := json.Marshal(req)

		// 4. Publish ke RabbitMQ
		ctx, cancel := contextWithTimeout(5 * time.Second)
		defer cancel()

		err = ch.PublishWithContext(ctx,
			"",     // exchange default
			q.Name, // routing key
			false,  // mandatory
			false,
			amqp.Publishing{
				DeliveryMode: amqp.Persistent, // Pesan disimpan ke disk
				ContentType:  "application/json",
				Body:         body,
			})

		if err != nil {
			http.Error(w, "Gagal mengirim ke antrian", http.StatusInternalServerError)
			return
		}

		log.Printf(" [Producer] Task dikirim: %s", req.To)
		w.Write([]byte("Email sedang diproses di background!"))
	})

	fmt.Println("Server running on port 8080...")
	log.Fatal(http.ListenAndServe(":8080", nil))
}

func failOnError(err error, msg string) {
	if err != nil {
		log.Panicf("%s: %s", msg, err)
	}
}

// Helper context sederhana
func contextWithTimeout(t time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), t)
}
// Note: Perlu import "context" di atas, saya gabungkan di bawah agar rapi
// import "context"
