package gateway

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"vyshmarket/internal/httpapi"
)

func New(orders, payments string) (http.Handler, error) {
	mux := http.NewServeMux()
	for path, address := range map[string]string{"/orders": orders, "/accounts": payments} {
		upstream, err := url.Parse(address)
		if err != nil || upstream.Host == "" || upstream.Scheme != "http" || upstream.User != nil {
			return nil, fmt.Errorf("invalid upstream for %s", path)
		}
		proxy := &httputil.ReverseProxy{
			Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(upstream) },
			Transport: &http.Transport{
				DialContext:           (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
				ResponseHeaderTimeout: 7 * time.Second,
				IdleConnTimeout:       30 * time.Second,
			},
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
				httpapi.Fail(w, http.StatusBadGateway, "service_unavailable", "Сервис недоступен или не ответил вовремя.")
			},
		}
		mux.Handle(path, proxy)
		mux.Handle(path+"/", proxy)
	}
	mux.HandleFunc("GET /healthz", httpapi.Health)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		httpapi.Fail(w, http.StatusNotFound, "route_not_found", "Маршрут не найден.")
	})
	return mux, nil
}
