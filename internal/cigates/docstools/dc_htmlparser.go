package docstools

import (
	"io"
	"strings"

	"golang.org/x/net/html"
)

type dcHTMLAttr struct {
	name  string
	value string
}

type dcHTMLHandler interface {
	starttag(tag string, attrs []dcHTMLAttr)
	endtag(tag string)
	data(text string)
}

// dcParseHTML feeds text to the three handlers of the accessibility audit, from the HTML tokenizer of x/net/html: lower-case
// names, character references decoded in text and in attribute values, a self-closing tag as a start and an end, comments
// and doctypes skipped. A tag cut off by the end of the text is dropped.
func dcParseHTML(text string, h dcHTMLHandler) error {
	z := html.NewTokenizer(strings.NewReader(text))
	for {
		switch z.Next() {
		case html.ErrorToken:
			if err := z.Err(); err != io.EOF {
				return err
			}
			return nil
		case html.TextToken:
			h.data(string(z.Text()))
		case html.StartTagToken, html.SelfClosingTagToken:
			tok := z.Token()
			attrs := make([]dcHTMLAttr, len(tok.Attr))
			for i, a := range tok.Attr {
				attrs[i] = dcHTMLAttr{name: a.Key, value: a.Val}
			}
			h.starttag(tok.Data, attrs)
			if tok.Type == html.SelfClosingTagToken {
				h.endtag(tok.Data)
			}
		case html.EndTagToken:
			h.endtag(z.Token().Data)
		}
	}
}
