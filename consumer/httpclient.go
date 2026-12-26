package consumer

import (
	"net/http"
	"net/url"
	"shikhar03stark/ratelimiter/ratelimiter"
)

type RLClient struct {
	Url     url.URL
	Limiter ratelimiter.RateLimiter
	client  http.Client
}

func NewRLClient(url url.URL, rateLimiter ratelimiter.RateLimiter) *RLClient {
	return &RLClient{
		Url:     url,
		Limiter: rateLimiter,
		client:  *http.DefaultClient,
	}
}

func (r *RLClient) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		key := req.RemoteAddr
		if err := r.Limiter.Wait(req.Context(), key); err != nil {
			http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		next.ServeHTTP(w, req)
	})
}
