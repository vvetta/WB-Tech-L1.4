package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var workersCount int

	fmt.Print("Введите количество воркеров: ")

	_, err := fmt.Scan(&workersCount)	
	if err != nil || workersCount <= 0 {
		log.Println("Полученно неверное количество воркеров.")
	}

	jobsCh := make(chan int)
	var waitGroup sync.WaitGroup

	for i := 0; i < workersCount; i++ {
		waitGroup.Add(1)
		go worker(ctx, jobsCh, i, &waitGroup)
	}

	log.Printf("Запущено %d воркеров.", workersCount)

	go producer(ctx, jobsCh)

	<-ctx.Done()
	log.Println("Получен сигнал на завершение работы.")

	waitGroup.Wait()

	log.Println("Все воркеры завершили свою работу.")
}

func worker(ctx context.Context, jobs <-chan int, workerId int, waitGroup *sync.WaitGroup) {
	defer waitGroup.Done()

	for {
		select {
		case <-ctx.Done():
			return
		case data := <- jobs:
			log.Printf("workerId: %d, data: %d", workerId, data)
		}
	}
}

func producer(ctx context.Context, jobs chan<- int) {
	// Генерируем задания для воркеров.

	var data int
	for {
		select {
		case <-ctx.Done():
			return
		case jobs <- data:
			data++
		}
	}
}

