// Command iqsynth writes a deterministic synthetic IQ capture for golden
// tests. The "mixed" scenario contains one packet of every supported protocol
// plus a repeated SCM transmission, with light noise. See testdata/README.md.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/allangood/rtlamr2ha/internal/decode/rtlamr/r900"
	"github.com/allangood/rtlamr2ha/internal/iqsynth"
)

func main() {
	chipLength := flag.Int("chiplength", 72, "samples per chip (rtlamr -symbollength)")
	out := flag.String("o", "", "output file")
	flag.Parse()

	if *out == "" {
		fmt.Fprintln(os.Stderr, "iqsynth: -o is required")
		os.Exit(2)
	}
	if err := os.WriteFile(*out, mixed(*chipLength), 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "iqsynth:", err)
		os.Exit(1)
	}
}

func mixed(chipLength int) []byte {
	c := iqsynth.NewCapture(chipLength, 42, 6)
	gap := func() { c.Silence(3 * 32768 * chipLength / 100) } // 30 ms

	scm := iqsynth.SCM{ID: 17569243, Type: 8, TamperPhy: 1, TamperEnc: 3, Consumption: 101714}
	packets := [][]byte{
		scm.Chips(),
		iqsynth.SCMPlus{EndpointType: 0xAB, EndpointID: 70123456, Consumption: 987654, Tamper: 0x0102}.Chips(),
		iqsynth.IDM{ERTType: 7, ERTSerialNumber: 33333333, LastConsumptionCount: 4242424}.Chips(),
		iqsynth.NetIDM{ERTType: 8, ERTSerialNumber: 44444444, LastConsumption: 123456, LastGeneration: 654321, LastConsumptionNet: 99999}.Chips(),
		iqsynth.R900Chips(r900.R900{ID: 1550123456, Unkn1: 0xA5, NoUse: 3, BackFlow: 1, Consumption: 0x123456, Unkn3: 2, Leak: 9, LeakNow: 1}),
		scm.Chips(), // same meter, same reading: exercises the unique filter
		iqsynth.SCM{ID: 17569243, Type: 8, TamperPhy: 1, TamperEnc: 3, Consumption: 101715}.Chips(),
	}
	for _, p := range packets {
		gap()
		c.Chips(p)
	}
	gap()
	return c.Bytes()
}
