package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"time"
)

func handler(w http.ResponseWriter, r *http.Request){
	ctx := r.Context()
	fmt.Println("handler started")
	
	select {
		case <-ctx.Done():
			fmt.Println("handler cancelled: ",ctx.Err())
		case <-time.After(10 * time.Second):
			fmt.Println("processing request ...")		
	}
	
	
	
}

func loggingMiddleware(next http.Handler) http.Handler {
    return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
        fmt.Println("incoming request:", r.URL.Path)
        next.ServeHTTP(w, r)
        fmt.Println("request completed:", r.URL.Path)
    })
}


func main() {
	mux := http.NewServeMux()
	
	mux.HandleFunc("/say",handler)
	
	srv := &http.Server{
		Addr: ":8080",
		Handler: loggingMiddleware(mux),
	}
	

	
	fmt.Println("Starting server at port 8080")
	
	go srv.ListenAndServe()
	// go func(){
	// 	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
	// 				fmt.Println("server error:", err)
	// 			}
	// }()
	
	ctx,stop := signal.NotifyContext(context.Background(),os.Interrupt)
	defer stop()
	fmt.Println("waiting for shutdown signal...")
	<-ctx.Done()
	fmt.Println("shutdown signal received")
	shutdownCtx, cancel := context.WithTimeout(context.Background(),20 * time.Second)
	
	defer cancel()
	fmt.Println("shutdown starting")
	err := srv.Shutdown(shutdownCtx)
	if err != nil {
		fmt.Println("shutdown finished:", err)
		return
	}
	fmt.Println("shutdown completed gracefully")
}