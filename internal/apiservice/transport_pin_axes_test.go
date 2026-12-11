package apiservice

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
)

func text(value string) *string { return &value }

var wantConfigNames = []string{"default", "list", "star", "empty", "blank"}

var wantConfigs = map[string]*string{
	"default": nil,
	"list":    text("https://a.example, https://b.example,,"),
	"star":    text("*"),
	"empty":   text(""),
	"blank":   text("   "),
}

var wantMethods = []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"}

var wantOrigins = []*string{nil, text(""), text("https://a.example"), text("http://localhost:3000"), text("https://evil.example")}

var wantRequestMethods = []*string{nil, text(""), text("POST"), text("post"), text("TRACE")}

var wantRequestHeaders = []*string{nil, text(""), text("authorization"), text("Authorization, X-Org-Id"), text("x-custom"), text("authorization,"), text("content-type ,accept")}

var wantPrivateNetwork = []*string{nil, text("true")}

// transportAxesProblem is "" when the pin's matrix is exactly the one written in this file: the axes, the
// origin setting of each config, and every case index inside its axis. A pin that describes a smaller
// or another matrix cannot pass on the strength of its own axes.
func transportAxesProblem(golden transportPin) string {
	axes := golden.Axes
	switch {
	case !reflect.DeepEqual(axes.Config, wantConfigNames):
		return fmt.Sprintf("config axis %q", axes.Config)
	case !reflect.DeepEqual(axes.Method, wantMethods):
		return fmt.Sprintf("method axis %q", axes.Method)
	case !reflect.DeepEqual(axes.Origin, wantOrigins):
		return "origin axis differs"
	case !reflect.DeepEqual(axes.RequestMethod, wantRequestMethods):
		return "access-control-request-method axis differs"
	case !reflect.DeepEqual(axes.RequestHeaders, wantRequestHeaders):
		return "access-control-request-headers axis differs"
	case !reflect.DeepEqual(axes.PrivateNetwork, wantPrivateNetwork):
		return "private-network axis differs"
	case !reflect.DeepEqual(golden.Configs, wantConfigs):
		return "config origin settings differ"
	}
	sizes := [6]int{len(axes.Config), len(axes.Method), len(axes.Origin), len(axes.RequestMethod), len(axes.RequestHeaders), len(axes.PrivateNetwork)}
	for _, row := range golden.Cases {
		for i, size := range sizes {
			if row[i] < 0 || row[i] >= size {
				return fmt.Sprintf("case %v indexes outside axis %d", row, i)
			}
		}
		if row[6] < 0 || row[6] >= len(golden.Responses) {
			return fmt.Sprintf("case %v indexes outside the responses", row)
		}
	}
	return ""
}

func TestTransportPinAxesAreTheLiterals(t *testing.T) {
	if problem := transportAxesProblem(loadTransportPin(t)); problem != "" {
		t.Fatalf("the real pin: %s", problem)
	}
	trim := []struct {
		name string
		cut  func(*transportPin)
	}{
		{"config", func(p *transportPin) { p.Axes.Config = p.Axes.Config[:len(p.Axes.Config)-1] }},
		{"method", func(p *transportPin) { p.Axes.Method = p.Axes.Method[:len(p.Axes.Method)-1] }},
		{"origin", func(p *transportPin) { p.Axes.Origin = p.Axes.Origin[:len(p.Axes.Origin)-1] }},
		{"request method", func(p *transportPin) { p.Axes.RequestMethod = p.Axes.RequestMethod[:len(p.Axes.RequestMethod)-1] }},
		{"request headers", func(p *transportPin) { p.Axes.RequestHeaders = p.Axes.RequestHeaders[:len(p.Axes.RequestHeaders)-1] }},
		{"private network", func(p *transportPin) { p.Axes.PrivateNetwork = p.Axes.PrivateNetwork[:len(p.Axes.PrivateNetwork)-1] }},
		{"config origins", func(p *transportPin) { p.Configs["list"] = nil }},
	}
	for _, c := range trim {
		raw, err := json.Marshal(loadTransportPin(t))
		if err != nil {
			t.Fatal(err)
		}
		var copied transportPin
		if err := json.Unmarshal(raw, &copied); err != nil {
			t.Fatal(err)
		}
		c.cut(&copied)
		if transportAxesProblem(copied) == "" {
			t.Errorf("a pin with a changed %s axis passes", c.name)
		}
	}
}
