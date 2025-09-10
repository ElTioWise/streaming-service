package main

import (
	"context"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/streadway/amqp" // Cliente de RabbitMQ
)

// failOnError es una función de ayuda para manejar errores
func failOnError(err error, msg string) {
	if err != nil {
		log.Fatalf("%s: %s", msg, err)
	}
}

// createMinioClient crea y devuelve un cliente para conectarse a MinIO
func createMinioClient() *minio.Client {
	endpoint := "localhost:9000"
	accessKeyID := "minioadmin"
	secretAccessKey := "minioadmin"
	useSSL := false // Usamos http para desarrollo local

	minioClient, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(accessKeyID, secretAccessKey, ""),
		Secure: useSSL,
	})
	failOnError(err, "Error al crear el cliente de MinIO")

	return minioClient
}

func main() {
	// 1. Conectarse a RabbitMQ
	conn, err := amqp.Dial("")
	failOnError(err, "Error al conectar con RabbitMQ")
	defer conn.Close()

	ch, err := conn.Channel()
	failOnError(err, "Error al abrir un canal")
	defer ch.Close()

	// 2. Asegurarse de que la cola existe
	q, err := ch.QueueDeclare(
		"video_processing_queue", // nombre de la cola
		true,                     // durable
		false,                    // delete when unused
		false,                    // exclusive
		false,                    // no-wait
		nil,                      // arguments
	)
	failOnError(err, "Error al declarar la cola")

	// 3. Consumir mensajes de la cola
	msgs, err := ch.Consume(
		q.Name, // queue
		"",     // consumer
		true,   // auto-ack (los mensajes se marcan como recibidos automáticamente)
		false,  // exclusive
		false,  // no-local
		false,  // no-wait
		nil,    // args
	)
	failOnError(err, "Error al registrar un consumidor")

	// 4. Crear el cliente de MinIO
	minioClient := createMinioClient()
	bucketName := "videos"
	ctx := context.Background()

	// Verificamos si el bucket existe, si no, lo creamos
	err = minioClient.MakeBucket(ctx, bucketName, minio.MakeBucketOptions{})
	if err != nil {
		exists, errBucketExists := minioClient.BucketExists(ctx, bucketName)
		if errBucketExists == nil && exists {
			log.Printf("El bucket '%s' ya existe.\n", bucketName)
		} else {
			failOnError(err, "Error al crear el bucket")
		}
	} else {
		log.Printf("Bucket '%s' creado exitosamente.\n", bucketName)
	}

	var forever chan struct{}

	go func() {
		// 5. Procesar cada mensaje recibido
		for d := range msgs {
			inputFilePath := string(d.Body)
			log.Printf("▶️  Recibido video para procesar: %s", inputFilePath)

			// 6. Preparar los directorios y nombres de archivo
			fileName := filepath.Base(inputFilePath)
			outputDirName := strings.TrimSuffix(fileName, filepath.Ext(fileName))
			outputDirPath := filepath.Join("processed", outputDirName)

			// Crear directorio de salida si no existe
			err := os.MkdirAll(outputDirPath, os.ModePerm)
			failOnError(err, "No se pudo crear el directorio de salida")

			log.Printf("⚙️  Iniciando transcodificación a DASH...")

			cmd := exec.Command("c:/ffmpeg/bin/ffmpeg.exe",
				"-y", // Sobrescribir sin preguntar
				"-i", inputFilePath,
				"-g", "60",
				"-keyint_min", "48",
				"-map", "0:v", "-map", "0:a?",
				"-c:v", "libx264", "-c:a", "aac",
				"-b:v", "800k", "-b:a", "128k",
				"-seg_duration", "4",
				"-use_template", "1", "-use_timeline", "0",
				"-f", "dash",
				"manifest.mpd",
				//filepath.Join(outputDirPath, "manifest.mpd"),
			)
			cmd.Dir = outputDirPath
			//cmd.Stdout = os.Stdout
			cmd.Stderr = os.Stderr
			err = cmd.Run()
			if err != nil {
				log.Printf("❌ Error al ejecutar FFmpeg: %s", err)
				continue
			}
			log.Printf("✅ FFmpeg completado exitosamente")
			log.Printf("📋 Archivos generados:")
			files, err := os.ReadDir(outputDirPath)
			if err != nil {
				log.Printf("❌ Error al leer directorio: %v", err)
				continue
			}
			for _, file := range files {
				fileInfo, _ := os.Stat(filepath.Join(outputDirPath, file.Name()))
				log.Printf("   📄 %s (%.2f MB)", file.Name(), float64(fileInfo.Size())/(1024*1024))
				filePath := filepath.Join(outputDirPath, file.Name())
				//objectName := filepath.Join(outputDirName, file.Name()) // Ruta dentro del bucket
				objectName := outputDirName + "/" + file.Name()
				opts := minio.PutObjectOptions{}

				// Si el archivo es el manifiesto, forzamos el Content-Type correcto
				if strings.HasSuffix(file.Name(), ".mpd") {
					opts.ContentType = "application/dash+xml"
					log.Printf("   -> Forzando Content-Type a 'application/dash+xml' para el manifiesto")
				}

				_, err = minioClient.FPutObject(ctx, bucketName, objectName, filePath, opts)
				if err != nil {
					log.Printf("❌ Error al subir %s: %v", objectName, err)
				} else {
					log.Printf("   -> Subido %s", objectName)
				}
				//failOnError(err, "Error al subir "+file.Name())
				//log.Printf("   -> Subido %s", objectName)
			}

			log.Println("🎉 Proceso completado exitosamente.")

			// (Opcional) Limpiar los archivos locales después de subirlos
			os.Remove(inputFilePath)
			os.RemoveAll(outputDirPath)
			log.Println("🗑️  Archivos locales limpiados.")
		}
	}()

	log.Printf(" [*] Esperando por videos. Para salir presiona CTRL+C")
	<-forever
}
