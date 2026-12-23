package postgres

import "testing"

func TestBootingWindowOpensAndCloses(t *testing.T) {
	db := remoteDB(kindStore, "x")
	d := db.Driver().(remoteDriver)
	if !d.IsPostgres() {
		t.Fatal("remoteDriver must report IsPostgres() == true for orm.AdaptSQL")
	}
	if d.boot.Load() {
		t.Fatal("a new handle starts inside an open window")
	}
	end := Booting(db)
	if !d.boot.Load() {
		t.Fatal("Booting did not open the window")
	}
	end()
	if d.boot.Load() {
		t.Fatal("the window stayed open after it ended")
	}
}
