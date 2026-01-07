package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"gitlab.com/mohsenemne/sms-gateway/internal/store"
)

func main() {
	var (
		id             = flag.String("id", "", "Client ID")
		normalBalance  = flag.Int("normal", 0, "Normal SMS balance")
		expressBalance = flag.Int("express", 0, "Express SMS balance")
	)

	flag.Parse()

	if *id == "" {
		log.Fatal("client name is required")
	}

	postgresDSN := os.Getenv("POSTGRES_DSN")
	if postgresDSN == "" {
		log.Fatal("set POSTGRES_DSN env var")
	}

	db, err := store.NewPostgres(postgresDSN)
	if err != nil {
		log.Fatal(err)
	}

	_, err = db.DB.Exec(`
		INSERT INTO clients (id, created_at,balance_normal, balance_express)
		VALUES ($1,$2,$3,$4)
	`, id, time.Now(), *normalBalance, *expressBalance)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println("Client created:")
	fmt.Println("ID:", id)
	fmt.Println("Normal Balance:", *normalBalance)
	fmt.Println("EXPRESS Balance:", *expressBalance)
}
