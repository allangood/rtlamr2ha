package ha

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/allangood/rtlamr2ha/internal/config"
	"github.com/allangood/rtlamr2ha/internal/meter"
)

func ptr[T any](v T) *T { return &v }

// golden is testdata/rtlamr2mqtt_discovery.json: the output of rtlamr2mqtt's
// own meter_discover_payload for two meters.
type golden struct {
	BaseTopic string         `json:"base_topic"`
	Payload   map[string]any `json:"payload"`
}

func loadGolden(t *testing.T) map[string]golden {
	t.Helper()
	b, err := os.ReadFile("testdata/rtlamr2mqtt_discovery.json")
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil {
		t.Fatal(err)
	}
	out := map[string]golden{}
	for _, k := range []string{"full", "minimal"} {
		var g golden
		if err := json.Unmarshal(raw[k], &g); err != nil {
			t.Fatal(err)
		}
		out[k] = g
	}
	return out
}

// The only fields allowed to differ from rtlamr2mqtt: the origin block
// (which identifies the software) and the software versions.
func normalize(p map[string]any) {
	p["origin"] = map[string]any{"name": Origin, "sw_version": "V", "support_url": SupportURL}
	p["device"].(map[string]any)["sw_version"] = "V"
}

func TestDiscoveryMatchesRtlamr2mqtt(t *testing.T) {
	g := loadGolden(t)
	cases := map[string]config.Meter{
		"full": {
			ID: "33333333", Protocol: "scm+", Name: "my_water_meter", Format: "######.###",
			UnitOfMeasurement: "m³", Icon: "mdi:gauge", DeviceClass: "water", StateClass: "total_increasing",
			ExpireAfter: ptr(900 * time.Second), ForceUpdate: ptr(true),
			Manufacturer: "Badger Meter", Model: "ORION SE",
		},
		// config.Load defaults: name "Unknown Meter", state_class total_increasing.
		"minimal": {ID: "22222222", Protocol: "r900", Name: "Unknown Meter", StateClass: "total_increasing"},
	}
	for name, m := range cases {
		t.Run(name, func(t *testing.T) {
			b, err := DiscoveryPayload(g[name].BaseTopic, m, "V")
			if err != nil {
				t.Fatal(err)
			}
			var got map[string]any
			if err := json.Unmarshal(b, &got); err != nil {
				t.Fatal(err)
			}
			want := g[name].Payload
			normalize(want)
			if !reflect.DeepEqual(got, want) {
				gb, _ := json.MarshalIndent(got, "", "  ")
				wb, _ := json.MarshalIndent(want, "", "  ")
				t.Fatalf("discovery differs from rtlamr2mqtt\n got: %s\nwant: %s", gb, wb)
			}
		})
	}
}

func TestDiscoveryKeepsExpireAfterZero(t *testing.T) {
	// rtlamr2mqtt included expire_after whenever it was configured, even 0.
	b, err := DiscoveryPayload("rtlamr", config.Meter{ID: "1", Name: "x", StateClass: "total", ExpireAfter: ptr(time.Duration(0))}, "V")
	if err != nil {
		t.Fatal(err)
	}
	var p struct {
		Components map[string]map[string]any `json:"components"`
	}
	if err := json.Unmarshal(b, &p); err != nil {
		t.Fatal(err)
	}
	if v, ok := p.Components["1_reading"]["expire_after"]; !ok || v != 0.0 {
		t.Fatalf("expire_after = %v (present %v), want 0", v, ok)
	}
}

func TestTopics(t *testing.T) {
	if got := DiscoveryTopic("homeassistant", "123"); got != "homeassistant/device/123/config" {
		t.Error(got)
	}
	if got := StatusTopic("rtlamr"); got != "rtlamr/status" {
		t.Error(got)
	}
	if got := StateTopic("rtlamr", "123"); got != "rtlamr/123/state" {
		t.Error(got)
	}
	if got := AttributesTopic("rtlamr", "123"); got != "rtlamr/123/attributes" {
		t.Error(got)
	}
}

func TestStatePayload(t *testing.T) {
	zone := time.FixedZone("EST", -5*3600)
	at := time.Date(2026, 12, 19, 10, 0, 0, 123456789, zone)

	// With a format: a string, like rtlamr2mqtt's format_number.
	b, err := StatePayload(meter.Reading{Consumption: 1978226, Time: at}, "######.###")
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"reading":"001978.226","lastseen":"2026-12-19T10:00:00-05:00"}`; string(b) != want {
		t.Errorf("formatted: %s, want %s", b, want)
	}

	// Without a format: the raw number (rtlamr2mqtt published the int).
	b, err = StatePayload(meter.Reading{Consumption: 101714, Time: at.UTC()}, "")
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"reading":101714,"lastseen":"2026-12-19T15:00:00+00:00"}`; string(b) != want {
		t.Errorf("raw: %s, want %s", b, want)
	}
}

func TestAttributesPayload(t *testing.T) {
	r := meter.Reading{
		Protocol:   "scm",
		Attributes: map[string]any{"Type": json.Number("8"), "TamperPhy": json.Number("1")},
	}
	b, err := AttributesPayload(r)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"TamperPhy":1,"Type":8,"protocol":"scm"}`; string(b) != want {
		t.Errorf("attributes: %s, want %s", b, want)
	}
	if _, ok := r.Attributes["protocol"]; ok {
		t.Error("AttributesPayload modified the reading's attributes")
	}
}
