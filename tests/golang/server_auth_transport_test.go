package golang

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
)

type authCaptureTransport struct {
	authorization string
}

func (t *authCaptureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t.authorization = req.Header.Get("Authorization")
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader("")),
		Request:    req,
	}, nil
}

func TestServerAuthTransportOnlyAddsMissingAuthForHarnessServer(t *testing.T) {
	capture := &authCaptureTransport{}
	transport := testServerAuthTransport{base: capture, key: "test-server-key"}

	cases := []struct {
		name          string
		url           string
		authorization string
		want          string
	}{
		{
			name: "harness server receives configured bearer",
			url:  "http://127.0.0.1:8288/v0/gql",
			want: "Bearer test-server-key",
		},
		{
			name:          "explicit credential is preserved",
			url:           "http://127.0.0.1:8288/v0/gql",
			authorization: "Bearer deliberately-invalid",
			want:          "Bearer deliberately-invalid",
		},
		{
			name: "other hosts are untouched",
			url:  "http://127.0.0.1:3000/api/inngest",
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			target, err := url.Parse(test.url)
			if err != nil {
				t.Fatal(err)
			}
			req := &http.Request{Method: http.MethodGet, URL: target, Header: make(http.Header)}
			if test.authorization != "" {
				req.Header.Set("Authorization", test.authorization)
			}
			resp, err := transport.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if capture.authorization != test.want {
				t.Fatalf("Authorization = %q, want %q", capture.authorization, test.want)
			}
		})
	}
}
