package main

import (
	"sync"
	"time"
)

type Request struct {
	ID 		int
	Payload string
}

func requestProcessor(reqs []Request) []int {
	workerCount := 3
	jobBuffer := 5
	
	jobs := make(chan Request, jobBuffer)
	results := make(chan int, jobBuffer)
	var wg sync.WaitGroup
	
	for i:= 0; i < workerCount; i++ {
		wg.Add(1)
		go worker(i,jobs,results,&wg)
	}
	
	for i := 0; i < len(reqs); i++ {
		jobs <-reqs[i]
	}
	close(jobs)
	
	go func(){
		wg.Wait()
		close(results)
	}()
	
	result := make([]int,0)
	for r := range results {
		result = append(result,r)
	}
	return result
}

func worker(i int, jobs chan Request, results chan int, wg *sync.WaitGroup) {
	defer wg.Done()
	for job := range jobs {
		//processsing time
		time.Sleep(100 * time.Microsecond)
		
		output := len(job.payload)
		results <- output
	}
}

func main() {
	
	reqs := []Request {
		Request{ID : 1, payload : "POST /users  {name : abc}"},
		Request{ID : 2, payload: "GET /user/abc"},
		Request{ID : 3, payload: "PATCH /users/abc {name : def}"},
		Request{ID : 4, payload: "DELETE /users/abc"},
		Request{ID : 5, payload : "POST /users  {name : def}"},
		Request{ID : 6, payload: "GET /user/def"},
		Request{ID : 7, payload: "PATCH /users/def {name : xyz}"},
		Request{ID : 8, payload: "DELETE /users/def"},
	}
	
	output := requestProcessor(reqs)
	
	for i:= 0; i < len(output); i++ {
		fmt.Printf("{Result : %v}\n",output[i])
	}
}