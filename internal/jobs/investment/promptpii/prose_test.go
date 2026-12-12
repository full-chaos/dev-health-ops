package promptpii

import "testing"

type proseRow struct {
	name   string
	in     string
	want   string
	counts Counts
}

func checkProseRows(t *testing.T, rows []proseRow) {
	t.Helper()
	for _, tc := range rows {
		t.Run(tc.name, func(t *testing.T) {
			f := NewFilter()
			if got := f.Text(tc.in); got != tc.want || f.Counts() != tc.counts {
				t.Fatalf("Text(%q) = %q %+v, want %q %+v", tc.in, got, f.Counts(), tc.want, tc.counts)
			}
			again := NewFilter()
			if twice := again.Text(tc.want); twice != tc.want || again.Counts().Total() != 0 {
				t.Fatalf("not idempotent: %q -> %q (counts %+v)", tc.want, twice, again.Counts())
			}
		})
	}
}

func TestProseTrailingMarkCountsTowardTheMinimum(t *testing.T) {
	checkProseRows(t, []proseRow{
		{"outer straight quote", "The note says \"the password is abc1234! until Monday\"", "The note says \"the password is [REDACTED] until Monday\"", Counts{Credentials: 1}},
		{"outer curly quote", "The note says “the password is abc1234! until Monday”", "The note says “the password is [REDACTED] until Monday”", Counts{Credentials: 1}},
		{"outer parentheses", "The note says (the password is abc1234! until Monday)", "The note says (the password is [REDACTED] until Monday)", Counts{Credentials: 1}},
		{"outer star run", "The note says *the password is abc1234! until Monday*", "The note says *the password is [REDACTED] until Monday*", Counts{Credentials: 1}},
		{"no wrapper", "the password is abc1234! until Monday", "the password is [REDACTED] until Monday", Counts{Credentials: 1}},
		{"exempt date keeps its period", "The token was reset on 2026-10-13.", "The token was reset on 2026-10-13.", Counts{}},
		{"exempt time keeps its period", "The token expires at 12:30.", "The token expires at 12:30.", Counts{}},
		{"exempt version keeps its period", "The token is set to v1.2.", "The token is set to v1.2.", Counts{}},
		{"exempt grouped number keeps its period", "the secret is 1,234.", "the secret is 1,234.", Counts{}},
		{"too short even with the mark", "the password is abc123.", "the password is abc123.", Counts{}},
	})
}

func TestProseCloserStopsAtAValueOpener(t *testing.T) {
	checkProseRows(t, []proseRow{
		{"curly closer crosses a curly opener", "“The password is ‘abcd1234”tail5678’”", "“The password is ‘[REDACTED]’”", Counts{Credentials: 1}},
		{"straight closer crosses a curly opener", "\"The password is ‘abcd1234\"tail5678’\"", "\"The password is [REDACTED]", Counts{Credentials: 1}},
		{"nested curly pair", "the password is ‘abcd1234’ ok", "the password is ‘[REDACTED]’ ok", Counts{Credentials: 1}},
		{"straight closer crosses a backquote", "\"The password is `abcd1234\"tail5678`\"", "\"The password is `[REDACTED]`\"", Counts{Credentials: 1}},
		{"straight closer crosses a single quote", "\"The password is 'abcd1234\"tail5678'\"", "\"The password is '[REDACTED]'\"", Counts{Credentials: 1}},
		{"straight closer crosses a star", "\"The password is *abcd1234\"tail5678*\"", "\"The password is *[REDACTED]*\"", Counts{Credentials: 1}},
	})
}

func TestProseRejectedValueKeepsLaterWords(t *testing.T) {
	checkProseRows(t, []proseRow{
		{"label covers the first value", "The password is service2-token: set to abcd1234", "The password is service2-token: [REDACTED] to [REDACTED]", Counts{Credentials: 2}},
		{"chosen value is itself a credential word", "The secret is key9_token: now set to efgh5678", "The secret is [REDACTED]: now set to [REDACTED]", Counts{Credentials: 2}},
	})
}

func TestProseWrapperTouchesTheLabelEdit(t *testing.T) {
	checkProseRows(t, []proseRow{
		{"double quotes", "the token: is:\"abcd1234\"", "the token: [REDACTED]", Counts{Credentials: 1}},
		{"single quotes", "the token: is:'abcd1234'", "the token: [REDACTED]", Counts{Credentials: 1}},
		{"parentheses", "the token: is:(abcd1234)", "the token: [REDACTED]", Counts{Credentials: 1}},
	})
}

func TestProseTouchMergeKeepsTheGrownBounds(t *testing.T) {
	checkProseRows(t, []proseRow{
		{"phone crosses the value end", "the token: is:,+15551234 567", "the token: [REDACTED]", Counts{Credentials: 1}},
		{"email crosses a cut closer", "'the token: is:\"abcd1234'x@example.com", "'the token: [REDACTED]", Counts{Credentials: 1}},
	})
}

func TestProseLongerValueFallsBackToTheShorterCut(t *testing.T) {
	checkProseRows(t, []proseRow{
		{"label glued after the crossed closer", "“The password is (abcd1234”token=zz99", "“The password is [REDACTED]”token=[REDACTED]", Counts{Credentials: 2}},
	})
}

func TestProseGrowthJoinsTheChosenValue(t *testing.T) {
	checkProseRows(t, []proseRow{
		{"later value overlaps a grown value", "the passcode is prefix1![~x\u00a0the\u00a0password\u00a0is\u00a0abcd1234]tail5678", "the passcode is [REDACTED]", Counts{Credentials: 1}},
		{"grown value covers a label edit", "the passcode is prefix1![~x\u00a0token=abcd1234]", "the passcode is [REDACTED]", Counts{Credentials: 1}},
	})
}

func TestProseValueCountsLoggingMarkersOnce(t *testing.T) {
	checkProseRows(t, []proseRow{
		{"two logging markers in one value", "the password is aB7kQ1mV8sN6pL2xD4rT,ghp_abcdefghijklmnop1234", "the password is [REDACTED]", Counts{Credentials: 1}},
	})
}

func TestJiraMentionOrdinalIsStableAcrossCalls(t *testing.T) {
	f := NewFilter()
	first := f.Text("The passcode is !alice1@corp.example and ask [~bob@corp.example]")
	if want := "The passcode is [REDACTED] and ask [user-1]]"; first != want {
		t.Fatalf("first call = %q, want %q", first, want)
	}
	second := f.Text("ask [~bob@corp.example]")
	if want := "ask [user-1]]"; second != want {
		t.Fatalf("second call = %q, want %q", second, want)
	}
	if want := (Counts{Credentials: 1, Emails: 2, Mentions: 2}); f.Counts() != want {
		t.Fatalf("counts = %+v, want %+v", f.Counts(), want)
	}
}

func TestTextSettlesInOneCall(t *testing.T) {
	checkProseRows(t, []proseRow{
		{"crossed closer re-pairs a later quote", "\"my token is ab12cd34«x\" and \"the password is \"ef56gh78\"", "\"my token is [REDACTED] and \"the password is \"[REDACTED]\"", Counts{Credentials: 2}},
		{"crossed star re-pairs a later value", "*the password is (abcd1234* the api key is 2026-10-13(*[phone-2]", "*the password is [REDACTED] the api key is [REDACTED]*[phone-2]", Counts{Credentials: 2}},
	})
}

func TestTextSettleCountsEachReplacementOnce(t *testing.T) {
	f := NewFilter()
	if got, want := f.Text("[~note:passcode:is:abcd1234"), "[user-1]"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if want := (Counts{Credentials: 1, Mentions: 1}); f.Counts() != want {
		t.Fatalf("counts = %+v, want %+v", f.Counts(), want)
	}
}

func TestTextCountsAnUnsettledTextAtThePassCap(t *testing.T) {
	defer func(n int) { textMaxPasses = n }(textMaxPasses)
	textMaxPasses = 2
	f := NewFilter()
	if got, want := f.Text("[~note:passcode:is:abcd1234"), "[user-1]"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	if want := (Counts{Credentials: 1, Mentions: 1, UnsettledTexts: 1}); f.Counts() != want {
		t.Fatalf("counts = %+v, want %+v", f.Counts(), want)
	}
	if got := f.Counts().Total(); got != 2 {
		t.Fatalf("total = %d, want 2: an unsettled text is not a replaced value", got)
	}
}

func TestProseRefusedStoppedValueFallsBackToTheMainCut(t *testing.T) {
	checkProseRows(t, []proseRow{
		{"label glued after the toggle closer", "\"(the password is <ab12cd34)ef56>gh78`ij90\"token=zz99`", "\"(the password is [REDACTED]\"token=[REDACTED]", Counts{Credentials: 2}},
		{"marker glued after the toggle closer", "[REDACTED] \"(the password is <ab12cd34)ef56>gh78`ij90\"[REDACTED]`", "[REDACTED] \"(the password is [REDACTED]\"[REDACTED]`", Counts{Credentials: 1}},
	})
}

func TestProseNamedLimits(t *testing.T) {
	checkProseRows(t, []proseRow{
		{"over: a short value keeps its trailing sentence mark", "the password is abc1234.", "the password is [REDACTED]", Counts{Credentials: 1}},
		{"over: a URL with a comma in its query", "the token is shown here: https://example.com/search?ids=123,456", "the token is shown here: [REDACTED]", Counts{Credentials: 1}},
		// An in-word apostrophe is no mark but still closes a value quote: the value takes the word.
		{"over: an in-word apostrophe closes a value quote", "\"The password is 'abcd1234\"(see_Bob's_note)", "\"The password is [REDACTED]", Counts{Credentials: 1}},
	})
}
