package main

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"rotr/option-b/internal/config"
	"rotr/option-b/internal/game"
	"rotr/option-b/internal/graph"
	"rotr/option-b/internal/pipeline"
	"rotr/option-b/internal/service"
)

// Canonical ring-bearer path IDs (Term Project §2.3).
var canonicalRingRoutes = [][]string{
	{
		"shire-to-bree", "bree-to-weathertop", "weathertop-to-rivendell", "rivendell-to-moria",
		"moria-to-lothlorien", "lothlorien-to-emyn-muil", "emyn-muil-to-ithilien",
		"ithilien-to-cirith-ungol", "cirith-ungol-to-mount-doom",
	},
	{
		"shire-to-bree", "bree-to-rivendell", "rivendell-to-lothlorien", "lothlorien-to-emyn-muil",
		"emyn-muil-to-dead-marshes", "dead-marshes-to-ithilien", "ithilien-to-cirith-ungol",
		"cirith-ungol-to-mount-doom",
	},
	{
		"shire-to-bree", "bree-to-rivendell", "rivendell-to-lothlorien", "lothlorien-to-emyn-muil",
		"emyn-muil-to-dead-marshes", "dead-marshes-to-mordor", "mordor-to-mount-doom",
	},
	{
		"shire-to-tharbad", "tharbad-to-fords-of-isen", "fords-of-isen-to-edoras", "edoras-to-minas-tirith",
		"minas-tirith-to-osgiliath", "osgiliath-to-minas-morgul", "minas-morgul-to-cirith-ungol",
		"cirith-ungol-to-mount-doom",
	},
}

func main() {
	if addr := os.Getenv("ROTR_PPROF"); addr != "" {
		go func() {
			log.Printf("pprof listening on %s", addr)
			log.Print(http.ListenAndServe(addr, nil))
		}()
	}

	mapPath := env("MAP_CONFIG", "../config/map.conf")
	unitPath := env("UNITS_CONFIG", "../config/units.conf")
	mf, err := config.LoadMap(mapPath)
	if err != nil {
		log.Fatal(err)
	}
	uc, err := config.LoadUnits(unitPath)
	if err != nil {
		log.Fatal(err)
	}
	kafka := env("KAFKA_BOOTSTRAP", "")
	svc, err := service.New(mf, uc, kafka)
	if err != nil {
		log.Fatal(err)
	}
	if err := svc.StartGame("light", "dark"); err != nil {
		log.Fatal(err)
	}
	hctx, hcancel := context.WithTimeout(context.Background(), 20*time.Second)
	if err := svc.TryHydrateFromKafka(hctx); err != nil {
		log.Printf("kafka hydrate: %v", err)
	}
	hcancel()
	g := graph.New(mf)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go svc.RunCoordinator(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		code, msg := svc.Health()
		w.WriteHeader(code)
		_, _ = w.Write([]byte(msg))
	})
	mux.HandleFunc("/game/start", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST", http.StatusMethodNotAllowed)
			return
		}
		var body struct {
			Mode          string `json:"mode"`
			LightPlayerID string `json:"lightPlayerId"`
			DarkPlayerID  string `json:"darkPlayerId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if strings.EqualFold(strings.TrimSpace(body.Mode), "HVH") {
			if body.LightPlayerID == "" {
				body.LightPlayerID = "light"
			}
			if body.DarkPlayerID == "" {
				body.DarkPlayerID = "dark"
			}
		}
		if body.LightPlayerID == "" {
			body.LightPlayerID = "light"
		}
		if body.DarkPlayerID == "" {
			body.DarkPlayerID = "dark"
		}
		if err := svc.StartGame(body.LightPlayerID, body.DarkPlayerID); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "started"})
	})
	mux.HandleFunc("/game/state", func(w http.ResponseWriter, r *http.Request) {
		forDark := r.URL.Query().Get("side") == "dark"
		b, err := svc.G.MarshalPublicJSON(forDark)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})
	mux.HandleFunc("/game/end-turn", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST", http.StatusMethodNotAllowed)
			return
		}
		if err := svc.EndTurn(r.Context()); err != nil {
			if ve, ok := game.IsValidationError(err); ok {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]string{"errorCode": ve.Code})
				return
			}
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/order", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST", http.StatusMethodNotAllowed)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		if err := svc.SubmitOrder(r.Context(), raw); err != nil {
			if ve, ok := game.IsValidationError(err); ok {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnprocessableEntity)
				_ = json.NewEncoder(w).Encode(map[string]string{"errorCode": ve.Code})
				return
			}
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"status":"accepted"}`))
	})
	mux.HandleFunc("/orders/available", func(w http.ResponseWriter, r *http.Request) {
		uid := r.URL.Query().Get("unitId")
		pid := r.URL.Query().Get("playerId")
		list := svc.AvailableOrders(uid, pid)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"orders": list})
	})
	mux.HandleFunc("/analysis/routes", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("side") == "dark" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		svc.NotifyAnalysisRequest()
		actx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		rr := buildRouteAnalysis(actx, g, mf, svc)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(rr)
	})
	mux.HandleFunc("/analysis/intercept", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("side") != "dark" {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		svc.NotifyAnalysisRequest()
		plan := buildInterceptPlan(actx, g, mf, svc)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(plan)
	})
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		side := r.URL.Query().Get("side")
		if side != "dark" {
			side = "light"
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		fl, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flush", http.StatusInternalServerError)
			return
		}
		cl := svc.RegisterSSE(side)
		defer svc.UnregisterSSE(cl)
		for {
			select {
			case <-r.Context().Done():
				return
			case msg, ok := <-cl.Ch:
				if !ok {
					return
				}
				_, _ = w.Write(msg)
				fl.Flush()
			}
		}
	})

	addr := env("HTTP_ADDR", ":8080")
	srv := &http.Server{Addr: addr, Handler: mux}
	go func() {
		log.Printf("listening %s kafka=%q", addr, kafka)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	sh, c2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer c2()
	_ = srv.Shutdown(sh)
	svc.Close()
}

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func buildRouteAnalysis(ctx context.Context, gr *graph.Graph, mf *config.MapFile, svc *service.Service) pipeline.RankedRouteList {
	regions := map[string]config.RegionDef{}
	for _, r := range mf.Regions {
		regions[r.ID] = r
	}
	paths := svc.G.CopyPathRiskView()
	naz := svc.G.NazgulPositions()
	cands := canonicalRingRoutes
	worker := func(cctx context.Context, route []string) (pipeline.RankedRoute, error) {
		_ = cctx
		in := pipeline.PathRiskInput{
			G: gr, Regions: regions, Paths: paths, RoutePathIDs: route,
			StartRegion: "the-shire", NazgulUnits: naz,
		}
		sc, err := pipeline.RouteRiskScore(in)
		if err != nil {
			return pipeline.RankedRoute{}, err
		}
		return pipeline.RankedRoute{PathIDs: append([]string(nil), route...), Score: sc}, nil
	}
	rr, _ := pipeline.RunRoutePipeline(ctx, cands, worker)
	return rr
}

func buildInterceptPlan(ctx context.Context, gr *graph.Graph, mf *config.MapFile, svc *service.Service) pipeline.InterceptPlan {
	_ = mf
	target := "mount-doom"
	var jobs []pipeline.InterceptFlatJob
	for _, row := range svc.G.NazgulInterceptRows() {
		for _, pathIDs := range canonicalRingRoutes {
			jobs = append(jobs, pipeline.InterceptFlatJob{
				UnitID: row.UnitID, FromRegion: row.Region,
				PathIDs: append([]string(nil), pathIDs...), TargetRegion: target,
			})
		}
	}
	by, _ := pipeline.RunInterceptPipeline(ctx, gr, jobs)
	return pipeline.InterceptPlan{ByUnit: by}
}
