package main

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"

	"github.com/streadway/amqp" // Cliente de RabbitMQ
)

// connectToRabbitMQ establece la conexión con RabbitMQ
func connectToRabbitMQ() (*amqp.Connection, *amqp.Channel) {
	conn, err := amqp.Dial("")
	if err != nil {
		log.Fatalf("Error al conectar con RabbitMQ: %s", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("Error al abrir un canal: %s", err)
	}

	return conn, ch
}

// uploadHandler maneja la subida de archivos de video
func uploadHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		http.Error(w, "Método no permitido", http.StatusMethodNotAllowed)
		return
	}

	// 1. Parsear el formulario multipart, con un límite de tamaño (ej: 1GB)
	r.ParseMultipartForm(1024 << 20) // 1 GB

	// 2. Obtener el archivo del formulario
	file, handler, err := r.FormFile("video")
	if err != nil {
		log.Println("Error al obtener el archivo:", err)
		http.Error(w, "Error al obtener el archivo", http.StatusBadRequest)
		return
	}
	defer file.Close()

	// 3. Crear una carpeta temporal para guardar  el video crudo
	tempDir := "uploads"
	os.MkdirAll(tempDir, os.ModePerm)
	tempFilePath := filepath.Join(tempDir, handler.Filename)

	dst, err := os.Create(tempFilePath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer dst.Close()

	// 4. Copiar el contenido del archivo subido al archivo temporal
	if _, err := io.Copy(dst, file); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	log.Printf("Video '%s' subido exitosamente a '%s'\n", handler.Filename, tempFilePath)

	// 5. Publicar un mensaje en RabbitMQ para que el worker procese el video
	conn, ch := connectToRabbitMQ()
	defer conn.Close()
	defer ch.Close()

	q, err := ch.QueueDeclare(
		"video_processing_queue", // nombre de la cola
		true,                     // durable
		false,                    // delete when unused
		false,                    // exclusive
		false,                    // no-wait
		nil,                      // arguments
	)
	if err != nil {
		log.Fatalf("Error al declarar la cola: %s", err)
	}
	absPath, err := filepath.Abs(filepath.Join("uploads", handler.Filename))
	if err != nil {
		log.Printf("Error al obtener ruta absoluta: %v", err)
		return
	}
	// El mensaje será la ruta al archivo que el worker debe procesar
	body := tempFilePath
	err = ch.Publish(
		"",     // exchange
		q.Name, // routing key (nombre de la cola)
		false,  // mandatory
		false,  // immediate
		amqp.Publishing{
			ContentType: "text/plain",
			Body:        []byte(absPath),
		},
	)
	if err != nil {
		log.Fatalf("Error al publicar el mensaje: %s", err)
	}

	log.Printf("Mensaje enviado a la cola para procesar: %s", body)

	// 6. Responder al cliente
	fmt.Fprintf(w, "¡Video '%s' recibido! Está siendo procesado.", handler.Filename)
}

func main() {
	http.HandleFunc("/upload", uploadHandler)
	log.Println("🚀 Servidor de subida iniciado en http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
