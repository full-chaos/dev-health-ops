package apiservice

import (
	"encoding/json"
	"testing"
)

// transportAxesProblem is "" when the pin's matrix is exactly the one written in this file.
func transportAxesProblem(golden transportPin) string { return "" }

func TestTransportPinAxesAreTheLiterals(t *testing.T) {
	if problem := transportAxesProblem(loadTransportPin(t)); problem != "" {
		t.Fatalf("the real pin: %s", problem)
	}
	trim := map[string]func(*transportPin){
		"config":         func(p *transportPin) { p.Axes.Config = p.Axes.Config[:len(p.Axes.Config)-1] },
		"method":         func(p *transportPin) { p.Axes.Method = p.Axes.Method[:len(p.Axes.Method)-1] },
		"origin":         func(p *transportPin) { p.Axes.Origin = p.Axes.Origin[:len(p.Axes.Origin)-1] },
		"request method": func(p *transportPin) { p.Axes.RequestMethod = p.Axes.RequestMethod[:len(p.Axes.RequestMethod)-1] },
		"request headers": func(p *transportPin) {
			p.Axes.RequestHeaders = p.Axes.RequestHeaders[:len(p.Axes.RequestHeaders)-1]
		},
		"private network": func(p *transportPin) { p.Axes.PrivateNetwork = p.Axes.PrivateNetwork[:len(p.Axes.PrivateNetwork)-1] },
		"config origins":  func(p *transportPin) { p.Configs["list"] = nil },
	}
	for name, cut := range trim {
		raw, err := json.Marshal(loadTransportPin(t))
		if err != nil {
			t.Fatal(err)
		}
		var copied transportPin
		if err := json.Unmarshal(raw, &copied); err != nil {
			t.Fatal(err)
		}
		cut(&copied)
		if transportAxesProblem(copied) == "" {
			t.Errorf("a pin with a changed %s axis passes", name)
		}
	}
}
