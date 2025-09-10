package main

import (
	"context"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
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

// streamHandler genera una URL pre-firmada y redirige al cliente
func streamHandler(w http.ResponseWriter, r *http.Request) {
	// 1. Extraer el nombre del video de la URL
	// La URL será algo como /stream/nombre_del_video/manifest.mpd
	parts := strings.Split(r.URL.Path, "/")
	if len(parts) < 4 {
		http.Error(w, "URL inválida. Formato esperado: /stream/{videoName}/manifest.mpd", http.StatusBadRequest)
		return
	}
	videoName := parts[2]
	manifestName := parts[3]

	// 2. Construir el nombre del objeto en MinIO
	// El worker lo guardó en "nombre_del_video/manifest.mpd"
	objectName := videoName + "/" + manifestName

	// 3. Crear el cliente de MinIO
	minioClient := createMinioClient()
	bucketName := "videos"
	ctx := context.Background()

	// 4. Generar la URL pre-firmada para el objeto (manifest)
	// La URL será válida por 1 hora.
	expiry := time.Hour * 1

	presignedURL, err := minioClient.PresignedGetObject(ctx, bucketName, objectName, expiry, url.Values{})
	if err != nil {
		log.Println("Error al generar la URL pre-firmada:", err)
		http.Error(w, "Video no encontrado", http.StatusNotFound)
		return
	}

	log.Printf("Redirigiendo a la URL pre-firmada para %s", objectName)

	// 5. Redirigir el cliente a la URL generada
	// El código 302 indica una redirección temporal.
	http.Redirect(w, r, presignedURL.String(), http.StatusFound)
}
func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")

		if r.Method == "OPTIONS" {
			w.WriteHeader(http.StatusOK)
			return
		}

		next.ServeHTTP(w, r)
	})
}

func main() {
	streamHandlerFunc := http.HandlerFunc(streamHandler)
	http.Handle("/stream/", corsMiddleware(streamHandlerFunc))
	//http.HandleFunc("/stream/", streamHandler)
	log.Println("🚀 Servidor de Streaming iniciado en http://localhost:8081")
	log.Fatal(http.ListenAndServe(":8081", nil))
}
