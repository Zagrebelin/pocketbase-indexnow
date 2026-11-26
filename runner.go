package indexnow

import (
	"log"

	"github.com/pocketbase/pocketbase"
)

func main() {
	app := pocketbase.New()
	Init(app, "your-indexnow-api-key")
	err := app.Start()
	log.Println(err)
}
