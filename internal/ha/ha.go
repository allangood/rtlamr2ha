// Package ha builds the MQTT topics and payloads Home Assistant consumes.
// Everything here is pure: no I/O.
//
// Compatibility: topics, discovery payloads and unique_ids are identical to
// rtlamr2mqtt's, so existing Home Assistant entities and their history carry
// over. Only the discovery "origin" block (which names the software) and the
// software versions differ. testdata/rtlamr2mqtt_discovery.json holds
// rtlamr2mqtt's own output, and the tests compare against it.
package ha

import (
	"bytes"
	"encoding/json"
	"maps"
	"time"

	"github.com/allangood/rtlamr2ha/internal/config"
	"github.com/allangood/rtlamr2ha/internal/meter"
)

// Origin identifies this software in discovery payloads.
const (
	Origin     = "rtlamr2ha"
	SupportURL = "https://github.com/allangood/rtlamr2ha"
)

// Defaults rtlamr2mqtt used for the device info.
const (
	defaultManufacturer = "RTLAMR2MQTT"
	defaultModel        = "Smart Meter"
)

// Status payloads for StatusTopic.
const (
	Online  = "online"
	Offline = "offline"
)

// DiscoveryTopic is where a meter's device discovery payload is published.
func DiscoveryTopic(prefix, meterID string) string { return prefix + "/device/" + meterID + "/config" }

// StatusTopic carries the availability of all meters ("online"/"offline").
func StatusTopic(base string) string { return base + "/status" }

// StateTopic carries a meter's reading and last-seen time.
func StateTopic(base, meterID string) string { return base + "/" + meterID + "/state" }

// AttributesTopic carries a meter's protocol-specific fields.
func AttributesTopic(base, meterID string) string { return base + "/" + meterID + "/attributes" }

type discovery struct {
	Device            device               `json:"device"`
	Origin            origin               `json:"origin"`
	Components        map[string]component `json:"components"`
	StateTopic        string               `json:"state_topic"`
	AvailabilityTopic string               `json:"availability_topic"`
	QoS               int                  `json:"qos"`
}

type device struct {
	Identifiers  []string    `json:"identifiers"`
	Name         string      `json:"name"`
	Manufacturer string      `json:"manufacturer"`
	Model        string      `json:"model"`
	SWVersion    string      `json:"sw_version"`
	SerialNumber json.Number `json:"serial_number"` // a number in rtlamr2mqtt
	HWVersion    string      `json:"hw_version"`
}

type origin struct {
	Name       string `json:"name"`
	SWVersion  string `json:"sw_version"`
	SupportURL string `json:"support_url"`
}

type component struct {
	Platform            string `json:"platform"`
	Name                string `json:"name"`
	DeviceClass         string `json:"device_class,omitempty"`
	ValueTemplate       string `json:"value_template"`
	JSONAttributesTopic string `json:"json_attributes_topic,omitempty"`
	UniqueID            string `json:"unique_id"`
	UnitOfMeasurement   string `json:"unit_of_measurement,omitempty"`
	Icon                string `json:"icon,omitempty"`
	StateClass          string `json:"state_class,omitempty"`
	ExpireAfter         *int64 `json:"expire_after,omitempty"`
	ForceUpdate         *bool  `json:"force_update,omitempty"`
}

// DiscoveryPayload returns the Home Assistant device discovery payload for a
// meter: one device with a "Reading" and a "Last Seen" sensor.
func DiscoveryPayload(base string, m config.Meter, version string) ([]byte, error) {
	manufacturer, model := m.Manufacturer, m.Model
	if manufacturer == "" {
		manufacturer = defaultManufacturer
	}
	if model == "" {
		model = defaultModel
	}

	reading := component{
		Platform:            "sensor",
		Name:                "Reading",
		ValueTemplate:       "{{ value_json.reading|float }}",
		JSONAttributesTopic: AttributesTopic(base, m.ID),
		UniqueID:            m.ID + "_reading",
		UnitOfMeasurement:   m.UnitOfMeasurement,
		Icon:                m.Icon,
		DeviceClass:         m.DeviceClass,
		StateClass:          m.StateClass,
		ForceUpdate:         m.ForceUpdate,
	}
	if m.ExpireAfter != nil {
		s := int64(*m.ExpireAfter / time.Second)
		reading.ExpireAfter = &s
	}

	d := discovery{
		Device: device{
			Identifiers:  []string{"meter_" + m.ID},
			Name:         m.Name,
			Manufacturer: manufacturer,
			Model:        model,
			SWVersion:    version,
			SerialNumber: json.Number(m.ID),
			HWVersion:    "1.0",
		},
		Origin: origin{Name: Origin, SWVersion: version, SupportURL: SupportURL},
		Components: map[string]component{
			m.ID + "_reading": reading,
			m.ID + "_lastseen": {
				Platform:      "sensor",
				Name:          "Last Seen",
				DeviceClass:   "timestamp",
				ValueTemplate: "{{ value_json.lastseen }}",
				UniqueID:      m.ID + "_lastseen",
			},
		},
		StateTopic:        StateTopic(base, m.ID),
		AvailabilityTopic: StatusTopic(base),
		QoS:               1,
	}
	return marshal(d)
}

// lastSeenLayout matches Python's isoformat() on a local time without
// microseconds: "+00:00" rather than "Z" for UTC.
const lastSeenLayout = "2006-01-02T15:04:05-07:00"

// StatePayload returns {"reading": ..., "lastseen": ...}. The reading is the
// formatted string when format is set, else the raw number (as rtlamr2mqtt).
func StatePayload(r meter.Reading, format string) ([]byte, error) {
	var reading any = r.Consumption
	if format != "" {
		reading = meter.Format(r.Consumption, format)
	}
	return marshal(struct {
		Reading  any    `json:"reading"`
		LastSeen string `json:"lastseen"`
	}{reading, r.Time.Truncate(time.Second).Format(lastSeenLayout)})
}

// AttributesPayload returns the reading's protocol-specific fields plus
// "protocol".
func AttributesPayload(r meter.Reading) ([]byte, error) {
	attrs := maps.Clone(r.Attributes)
	if attrs == nil {
		attrs = map[string]any{}
	}
	attrs["protocol"] = r.Protocol
	return marshal(attrs)
}

// marshal encodes like Python's json.dumps: no HTML escaping, no trailing
// newline.
func marshal(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}
