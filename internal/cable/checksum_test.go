package cable

import (
	"encoding/binary"
	"os"
	"testing"
)

func TestChecksumPageMatchesPostgres(t *testing.T) {
	// testdata/block1.page is block 1 of a heap relation from PostgreSQL 19.0; pageinspect gives its checksum as 27264.
	page, err := os.ReadFile("testdata/block1.page")
	if err != nil {
		t.Fatal(err)
	}
	if stored := binary.LittleEndian.Uint16(page[8:]); stored != 27264 {
		t.Fatalf("the golden page says %d, not 27264", stored)
	}
	if got := checksumPage(page, 1); got != 27264 {
		t.Fatalf("checksum %d, Postgres wrote 27264", got)
	}
	if got := checksumPage(page, 2); got == 27264 {
		t.Fatal("the checksum does not depend on the block number")
	}
}
