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

type EmailRequest struct {
	To	string	`json:"to"`
	Subject	string	`json:"subject"`
	Body	string	`json:"body"`
}

func main() {
	conn, err := amqp.Dial("amqp://guest:guest@localhost:5672/")
	failOnError(err, "Gagal connect to RabbitMQ")
	defer conn.Close()

	ch, err := conn.Channel()
	failOnError(err, "Gagal membuka channel")
	defer ch.Close()

	q, err := ch.QueueDeclare(
		"email_task",
		true,
		false,
		false,
		false,
		nil,
	)
	failOnError(err, "Gagal deklarasi Queue")
	
	http.HandleFunc("/send-email", func(w http.ResponseWriter, r *http.Request){
		if r.Method != "POST" {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}

		var req EmailRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		
		body, _ := json.Marshal(req)
		ctx, cancel := contextWithTimeout(5 * time.Second)
		defer cancel()

		err = ch.PublishWithContext(ctx,
			"",
			q.Name,
			false,
			false,
			amqp.Publishing{
				DeliveryMode: amqp.Persistent,
				ContentType: "application/json",
				Body: body,
			})
		if err != nil {
			http.Error(w, "Gagal mengirim ke antrian", http.StatusInternalServerError)
			return
		}

		log.Printf("[Producer] Task dikirim: %s", req.To)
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

func contextWithTimeout(t time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), t)
}
