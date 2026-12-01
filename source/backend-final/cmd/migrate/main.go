package main

import (
	"context"
	"log"
	"time"

	mysqlstorage "github.com/Mowenhao13/crypto-exchange/source/backend-final/internal/storage/mysql"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	db, err := mysqlstorage.OpenMigrationFromEnv(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := mysqlstorage.Migrate(ctx, db); err != nil {
		log.Fatal(err)
	}
	log.Print("mysql migrations applied")
}
