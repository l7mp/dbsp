// Command delayproxy is a reverse proxy in front of a Kubernetes API server
// that delivers every watch event after a fixed delay and passes every
// other request through untouched. A controller that reaches the API
// server through it observes the cluster late by exactly the delay while
// its writes land at once: a pure dead time in the control loop, with
// nothing queued, dropped or reordered.
//
// The proxy listens on plain HTTP and authenticates upstream with the
// credentials of the given kubeconfig, so the controller needs none.
package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"flag"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"regexp"
	"time"
)

// chunk is a piece of a watch stream and the time it is due at the client.
type chunk struct {
	data []byte
	due  time.Time
}

// delayedBody releases the bytes of a response body delay after they
// arrived from upstream. The queue is unbounded for practical purposes, so
// a pending release never holds back the upstream reader.
type delayedBody struct {
	upstream io.ReadCloser
	queue    chan chunk
	rest     []byte
}

func newDelayedBody(upstream io.ReadCloser, delay time.Duration) *delayedBody {
	b := &delayedBody{upstream: upstream, queue: make(chan chunk, 1<<16)}
	go func() {
		defer close(b.queue)
		for {
			buf := make([]byte, 32*1024)
			n, err := upstream.Read(buf)
			if n > 0 {
				b.queue <- chunk{data: buf[:n], due: time.Now().Add(delay)}
			}
			if err != nil {
				return
			}
		}
	}()
	return b
}

func (b *delayedBody) Read(p []byte) (int, error) {
	if len(b.rest) == 0 {
		c, ok := <-b.queue
		if !ok {
			return 0, io.EOF
		}
		time.Sleep(time.Until(c.due))
		b.rest = c.data
	}
	n := copy(p, b.rest)
	b.rest = b.rest[n:]
	return n, nil
}

func (b *delayedBody) Close() error { return b.upstream.Close() }

// field extracts one scalar field of the kubeconfig. The plant writes a
// single-cluster, single-user file, so the first match is the only one.
func field(conf []byte, name string) string {
	m := regexp.MustCompile(`(?m)^\s*` + name + `:\s*(\S+)\s*$`).FindSubmatch(conf)
	if m == nil {
		log.Fatalf("kubeconfig has no %s", name)
	}
	return string(m[1])
}

func decoded(conf []byte, name string) []byte {
	data, err := base64.StdEncoding.DecodeString(field(conf, name))
	if err != nil {
		log.Fatalf("kubeconfig %s: %v", name, err)
	}
	return data
}

func main() {
	listen := flag.String("listen", "127.0.0.1:0", "Address to listen on.")
	kubeconfig := flag.String("kubeconfig", "", "Kubeconfig of the upstream API server.")
	delay := flag.Duration("delay", 0, "Delay of every watch event.")
	flag.Parse()

	conf, err := os.ReadFile(*kubeconfig)
	if err != nil {
		log.Fatal(err)
	}
	target, err := url.Parse(field(conf, "server"))
	if err != nil {
		log.Fatal(err)
	}
	cert, err := tls.X509KeyPair(decoded(conf, "client-certificate-data"), decoded(conf, "client-key-data"))
	if err != nil {
		log.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(decoded(conf, "certificate-authority-data"))

	proxy := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
		},
		Transport: &http.Transport{
			TLSClientConfig:     &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: roots},
			ForceAttemptHTTP2:   true,
			MaxIdleConnsPerHost: 256,
		},
		// Watch streams are flushed event by event.
		FlushInterval: -1,
		ModifyResponse: func(resp *http.Response) error {
			if w := resp.Request.URL.Query().Get("watch"); w == "true" || w == "1" {
				resp.Body = newDelayedBody(resp.Body, *delay)
			}
			return nil
		},
	}
	log.Printf("proxying %s -> %s, watch events delayed by %s", *listen, target, *delay)
	log.Fatal(http.ListenAndServe(*listen, proxy))
}
