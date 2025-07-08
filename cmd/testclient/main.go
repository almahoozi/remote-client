package main

import (
	"context"
	"fmt"
	"net/http"

	remoteclient "github.com/almahoozi/remote-client"
)

func main() {
	http.HandleFunc("/test", func(w http.ResponseWriter, r *http.Request) {
		n, err := w.Write([]byte(`{"message": "Hello, World!"}`))
		if err != nil {
			fmt.Println("Error writing response:", err, n)
			return
		}
		fmt.Println("Response written successfully:", n)
	})

	if err := remoteclient.Connect(context.Background(), &http.Server{Addr: "http://localhost:8082/ws?code=secret"}); err != nil {
		panic(err)
	}
}
