package web

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed index.html stats.html manifest.json icon.svg
var assets embed.FS

func Handler() http.Handler {
	sub, err := fs.Sub(assets, ".")
	if err != nil {
		panic(err)
	}
	fileServer := http.FileServer(http.FS(sub))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/manifest.json":
			w.Header().Set("Content-Type", "application/manifest+json; charset=utf-8")
		case "/icon.svg":
			w.Header().Set("Content-Type", "image/svg+xml")
		case "/", "/index.html":
			w.Header().Set("Cache-Control", "no-cache")
		case "/stats", "/stats/":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache")
			data, err := assets.ReadFile("stats.html")
			if err != nil {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(data)
			return
		}
		fileServer.ServeHTTP(w, r)
	})
}
