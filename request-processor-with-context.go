package main

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

func producer(ctx context.Context, jobs chan Request, requests []Request) {
	defer close(jobs)
	for _, req := range requests {
		select {
			case <- ctx.Done():
				return
			case jobs <- req:
		}
	}
}

func worker(ctx context.Context, jobs <-chan Request, results chan<- int, wg *sync.WaitGroup) {
	defer wg.Done()
	
	for job := range jobs {
		
		select {
			case <-ctx.Done():
				return
			default:
				time.Sleep(time.Duration(rand.Intn(250)) * time.Millisecond)
		}
		
		select {
			case <-ctx.Done():
				return
			case results <- len(job.Payload):
		}
		
	}
	
	
}

func requestProcessor(ctx context.Context, requests []Request, workerCnt int)  ([]int, error){
	
	childctx, cancel := context.WithTimeout(ctx,500 * time.Millisecond)
	defer cancel()
	
	var wg sync.WaitGroup
	
	jobs := make(chan Request)
	results := make(chan int)
	
	go producer(childctx,jobs,requests)
	
	for i := 0; i < workerCnt; i++ {
		wg.Add(1)
		go worker(childctx,jobs,results,&wg)
	}
	
	go func(){
		wg.Wait()
		close(results)
	}()
	
	res := make([]int, 0)
	
	collectloop :
		for {
			select {
				case <-childctx.Done():
					break collectloop
				case r, ok := <-results:
					if !ok {
						break collectloop
					}
					res = append(res, r)	
			}
		}
		
	return res, childctx.Err()
}

func main() {
	ctx := context.Background()
	workerCnt := 3
	requests := []Request{
		Request{ID : 1, Payload : "POST /users  {name : abc}"},
		Request{ID : 2, Payload: "GET /user/abc"},
		Request{ID : 3, Payload: "PATCH /users/abc {name : def}"},
		Request{ID : 4, Payload: "DELETE /users/abc"},
		Request{ID : 5, Payload : "POST /users  {name : def}"},
		Request{ID : 6, Payload: "GET /user/def"},
		Request{ID : 7, Payload: "PATCH /users/def {name : xyz}"},
		Request{ID : 8, Payload: "DELETE /users/def"},
	}
	start := time.Now()
	output, err := requestProcessor(ctx,requests,workerCnt)
	
	elapsed := time.Since(start)
	fmt.Println("elapsed : ",elapsed)
	fmt.Println("output : ", output)
	fmt.Println("Context Error : ",err)
}